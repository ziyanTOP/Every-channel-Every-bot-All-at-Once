# 飞书机器人接入 Claude Code 会话 — 实施指南

> 方案：`lark-cli event consume` 长连接接收飞书消息 → 桥接脚本调用 `claude` CLI（非交互 + `--resume`）→ `lark-cli im +messages-send` 回复。
> 效果：每个飞书会话（单聊/群聊）对应一个独立的 Claude Code 会话，上下文自动延续。

---

## 1. 架构

```
飞书用户发消息
      │
      ▼
im.message.receive_v1 事件（长连接，无需公网 IP）
      │  lark-cli event consume → stdout NDJSON
      ▼
桥接脚本 bridge.js（Node.js）
      │  1) 按 message_id 去重，过滤 bot 自身消息
      │  2) 查 chat_id → claude session_id 映射
      │  3) claude -p "<消息>" --output-format json [--resume <id>]
      │  4) 保存返回的新 session_id
      ▼
lark-cli im +messages-send --chat-id oc_xxx --text "<回复>" --as bot
```

---

## 2. 前置条件

### 2.1 飞书应用

1. 在 [飞书开放平台](https://open.feishu.cn) 创建**企业自建应用**，启用「机器人」能力。
2. 开通权限（应用权限 & 事件订阅）：
   - `im:message`（发消息）
   - `im:message.p2p_msg:readonly`（接收单聊消息事件，`im.message.receive_v1` 所需 scope）
   - 群聊场景另需 `im:message.group_msg` 或「读取群消息」相关权限
3. 事件订阅方式选择**长连接**（本方案通过 lark-cli 建立，不需要配置回调 URL / 公网 IP）。
4. 发布应用版本，并把机器人拉进目标群聊或让用户发起单聊。

### 2.2 本机环境

| 依赖 | 用途 | 检查命令 |
|---|---|---|
| `lark-cli` | 飞书长连接事件订阅 + 消息发送 | `lark-cli --version` |
| `claude` CLI | Claude Code 非交互调用 | `claude --version` |
| Node.js ≥ 18 | 运行桥接脚本 | `node --version` |

lark-cli 的认证按你所在环境的渠道配置（本沙箱为外部注入凭据；本地环境一般用 `lark-cli auth login`）。验证：

```bash
lark-cli event list --domain im --json   # 能列出事件即认证正常
```

### 2.3 抓取一条样本事件（强烈建议先做）

```bash
lark-cli event consume im.message.receive_v1 --max-events 1 --timeout 60s --as bot
```

给机器人发一条消息，确认能收到 NDJSON。注意 stderr 出现 `[event] ready event_key=im.message.receive_v1` 才算订阅就绪。

---

## 3. 事件字段说明（已验证）

`lark-cli event consume im.message.receive_v1` 输出的每条 NDJSON，**字段在顶层**（`jq_root_path: "."`），且内容已预渲染：

| 字段 | 说明 |
|---|---|
| `chat_id` | 会话 ID（`oc_` 前缀），回复目标 |
| `chat_type` | `p2p` / `group` |
| `message_id` | 消息 ID（`om_` 前缀），**去重键** |
| `content` | 消息内容，**已是人类可读纯文本**（不要再 `JSON.parse`） |
| `message_type` | 消息类型（`text` / `post` / `image` …） |
| `sender_id` | 发送者 open_id（`ou_` 前缀） |
| `sender_type` | `user` / `bot` — 过滤 `bot` 防止自问自答死循环 |
| `mentions` | @ 提及列表，群聊判断是否 @ 了机器人 |

---

## 4. 桥接脚本

保存为 `bridge.js`：

```js
// bridge.js — 飞书 ↔ Claude Code 桥接
// 运行: node bridge.js
import { spawn, execFileSync } from 'node:child_process';
import { createInterface } from 'node:readline';
import { readFileSync, writeFileSync, existsSync } from 'node:fs';

const SESSION_FILE = new URL('./sessions.json', import.meta.url).pathname; // chat_id -> session_id
const sessions = existsSync(SESSION_FILE) ? JSON.parse(readFileSync(SESSION_FILE, 'utf8')) : {};
const saveSessions = () => writeFileSync(SESSION_FILE, JSON.stringify(sessions, null, 2));

const seen = new Set(); // message_id 去重（进程内）

// ---------- 1. 启动 lark-cli 事件订阅 ----------
// 注意: consume 对 stdin EOF 敏感（无界运行时 stdin 关闭 = 退出），
// 所以 stdio[0] 用 'pipe' 并保持不 end。
const consumer = spawn(
  'lark-cli',
  ['event', 'consume', 'im.message.receive_v1', '--as', 'bot'],
  { stdio: ['pipe', 'pipe', 'inherit'] }
);
consumer.on('exit', (code) => {
  console.error(`[bridge] consumer exited code=${code}, restarting in 3s...`);
  setTimeout(start, 3000);
});

function start() {
  const rl = createInterface({ input: consumer.stdout, crlfDelay: Infinity });
  let ready = false;
  rl.on('line', (line) => {
    // 阻塞等待 ready 标记后再处理 stdout（lark-cli 子进程契约）
    if (!ready) {
      if (line.includes('[event] ready')) { ready = true; console.error('[bridge] ready'); }
      return;
    }
    if (!line.trim()) return;
    let evt; try { evt = JSON.parse(line); } catch { return; }
    handleEvent(evt).catch((e) => console.error('[bridge] handle error:', e.message));
  });
}
start();

// ---------- 2. 处理事件 ----------
async function handleEvent(evt) {
  const { chat_id, message_id, message_type, content, sender_type, chat_type, mentions } = evt;

  if (sender_type === 'bot') return;                 // 不回机器人自己
  if (!message_id || seen.has(message_id)) return;   // 去重
  seen.add(message_id);
  if (message_type !== 'text') {
    reply(chat_id, '目前只支持文本消息。');
    return;
  }

  // 群聊里只响应 @ 了机器人的消息（按需去掉）
  if (chat_type === 'group' && !(mentions ?? []).some((m) => m.name === '机器人占位')) {
    // 若希望所有群消息都处理，删除本 if 块
  }

  const text = (content ?? '').trim();
  if (!text) return;

  // 控制命令：/reset 清除该会话的 Claude session
  if (text === '/reset') {
    delete sessions[chat_id];
    saveSessions();
    reply(chat_id, '✅ 会话已重置，下一条消息将开启新对话。');
    return;
  }

  reply(chat_id, '🤔 思考中…');
  const answer = await callClaude(chat_id, text);
  reply(chat_id, answer || '（Claude 没有返回内容）');
}

// ---------- 3. 调用 Claude Code ----------
function callClaude(chatId, userText) {
  const args = ['-p', userText, '--output-format', 'json'];
  if (sessions[chatId]) args.push('--resume', sessions[chatId]);

  try {
    const out = execFileSync('claude', args, {
      encoding: 'utf8',
      maxBuffer: 20 * 1024 * 1024,
      timeout: 300_000, // 5 分钟上限
      cwd: process.cwd(), // Claude Code 的工作目录 = 你的项目目录
    });
    const res = JSON.parse(out);
    if (res.session_id) { sessions[chatId] = res.session_id; saveSessions(); }
    return res.result ?? '';
  } catch (e) {
    return `⚠️ Claude 调用失败: ${e.message.slice(0, 300)}`;
  }
}

// ---------- 4. 回复飞书 ----------
function reply(chatId, text) {
  try {
    execFileSync('lark-cli', [
      'im', '+messages-send',
      '--chat-id', chatId,
      '--text', text,
      '--as', 'bot',
    ]);
  } catch (e) {
    console.error('[bridge] send failed:', e.message);
  }
}
```

启动：

```bash
node bridge.js
```

---

## 5. Claude Code 会话机制说明

| 命令 | 行为 |
|---|---|
| `claude -p "问题" --output-format json` | 新开一个会话，返回 JSON 含 `session_id` 和 `result` |
| `claude -p "追问" --resume <session_id>` | 延续指定会话的完整上下文 |
| `claude -p "追问" --continue` | 延续**最近一次**会话（不适合多会话映射，故本方案不用） |

`sessions.json` 结构（自动生成）：

```json
{
  "oc_xxx群聊id": "7c1e...claude-session-id",
  "oc_yyy单聊id": "a3f9...claude-session-id"
}
```

- 删除某个键 = 重置该飞书会话的上下文（脚本内置了 `/reset` 命令）。
- `cwd` 决定 Claude Code 操作哪个项目目录，按需修改。

---

## 6. 部署为常驻服务

### systemd（Linux）

```ini
# /etc/systemd/system/feishu-claude-bridge.service
[Unit]
Description=Feishu <-> Claude Code bridge
After=network-online.target

[Service]
WorkingDirectory=/opt/feishu-claude-bridge
ExecStart=/usr/bin/node bridge.js
Restart=always
RestartSec=5
# 关键：不要让 systemd 关闭 stdin（会导致 consume 退出）
StandardInput=tty

[Install]
WantedBy=multi-user.target
```

### 后台运行（简单场景）

```bash
nohup node bridge.js > bridge.log 2>&1 &
```

> ⚠️ 注意：`nohup` 会重定向 stdin。脚本内 `spawn` 的 stdin 是 `pipe` 且从不 `end()`，因此不受影响；但如果改用 shell 直接启动 `lark-cli event consume`，需要 `< <(tail -f /dev/null)` 喂一个永不 EOF 的 stdin。
> 停止桥接用 `SIGTERM`（`kill <pid>`），**不要 `kill -9`**——会跳过服务端退订，导致重启后报 "subscription already exists" 或事件重复投递。

---

## 7. 故障排查

| 症状 | 原因 | 处理 |
|---|---|---|
| consume 启动即退出，`reason: signal` | stdin 被关闭 | 保持 stdin 为打开的 pipe（脚本已处理） |
| 收到消息但脚本无输出 | jq/解析异常静默丢事件 | 先跑 `--max-events 1` 抓样本核对字段路径 |
| stderr 报 `missing_scope` | 应用未开通对应权限 | 按错误 JSON 里的 `missing_scopes` 列表去开放平台补权限 |
| 回复报权限错误 | 机器人不在群里 / 未发布版本 | 拉机器人进群、发布应用 |
| 机器人互相刷屏 | 未过滤 `sender_type === 'bot'` | 保留脚本中的过滤逻辑 |
| 同一消息处理两次 | 事件重投递 | 用 `message_id` 去重（脚本已处理） |
| `claude` 报未登录 | CLI 未完成认证 | 先手动跑一次 `claude` 完成登录 |
| 长回复被截断 | 飞书单条文本长度限制 | 超长按段落切分多条发送，或改用 `--markdown` |

---

## 8. 安全注意事项

1. **白名单**：`claude -p` 有文件/shell 执行能力，务必限制可触发的 `chat_id` 或 `sender_id` 白名单，否则任何能给机器人发消息的人都能在你的机器上执行命令。
2. **危险操作确认**：考虑加 `--allowedTools` / `--permission-mode` 限制 Claude 的工具范围，或在脚本层拦截含 `rm`、`deploy` 等关键词的指令。
3. **凭据**：`sessions.json` 不含敏感信息，但 lark-cli 凭据和 Anthropic key 注意文件权限（`chmod 600`）。
4. **审计**：把每条 `chat_id / sender / 输入 / 输出` 记入日志，便于追溯。

---

## 9. 可选增强

- **流式回复**：`claude -p --output-format stream-json` 逐块输出，配合 `lark-cli im messages patch` 实时更新消息卡片。
- **富文本**：回复用 `--markdown` 参数（自动包装为 post 格式），支持代码块高亮。
- **附件**：收到图片/文件时用 `lark-cli im +messages-resources-download` 下载到本地，再把路径交给 Claude 处理。
- **多项目路由**：按 `chat_id` 配置不同的 `cwd`，一个机器人服务多个代码仓库。
