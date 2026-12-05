# 用 ACP 把 Claude Code 会话接入飞书 — 完整实施指南（v2）

> **v2 变更**：路径 B 从"lark-cli 子进程"升级为**官方 `@larksuiteoapi/node-sdk` WSClient**（与 OpenClaw/Hermes 同款），并落地为可直接运行的项目 [`feishu-claude-bridge/`](file:///workspace/feishu-claude-bridge/bridge.js)。代码借鉴了 openclaw-chat-cn/bridge.mjs 与两家插件的成熟模式，已通过 42 项自测 + 真实适配器 ACP 握手冒烟测试。支持：群聊不 @ 不回复、被 @ 自动拉齐群上下文、👀/✅ 表情回应、回复自动 @ 提问人、`/attach` 接管本地已有会话、卡片按钮审批。

---

## 1. 什么是 ACP（Agent Client Protocol）

Zed 发起的标准协议（JSON-RPC 2.0 over stdio），让任意客户端驱动任意编码 agent。Claude Code 有官方适配器 `claude-code-acp`（基于 Claude Agent SDK，支持工具调用、权限请求、plan、slash commands、`session/load` 恢复）。

协议消息流（v1，已验证 `PROTOCOL_VERSION = 1`）：

```
Client → Agent:  initialize / session/new / session/load(恢复)
Client → Agent:  session/prompt          发送用户消息
Agent  → Client: session/update          流式通知（agent_message_chunk / tool_call / plan）
Agent  → Client: session/request_permission  ⭐ 危险操作审批 → 转发到飞书
Client → Agent:  session/cancel          中断
```

---

## 2. 项目结构

```
feishu-claude-bridge/
├── bridge.js        # 完整桥接实现（~540 行，含自测）
├── .env.example     # 配置模板
├── package.json     # type: module，start / selftest 脚本
├── node_modules/    # 已安装依赖
└── state/sessions.json   # 运行时生成：chat_id → ACP sessionId
```

依赖（均已安装并验证）：

| 包 | 版本 | 作用 |
|---|---|---|
| `@larksuiteoapi/node-sdk` | ^1.77.0 | 飞书 WSClient 长连接 + 消息 API |
| `@agentclientprotocol/sdk` | ^2.12.0 | ACP 客户端（`client()` / `methods` / `ndJsonStream`） |
| `@zed-industries/claude-code-acp` | ^0.16.1 | Claude Code 的 ACP 适配器（bin: `claude-code-acp`） |

## 3. 从成熟实现借鉴了什么

| 模式 | 来源 | 落地位置 |
|---|---|---|
| `WSClient` + `EventDispatcher` 长连接（自动重连，无公网） | openclaw-chat-cn / OpenClaw / Hermes 一致选择 | [bridge.js boot()](file:///workspace/feishu-claude-bridge/bridge.js) |
| `message_id` TTL Map 去重（10 分钟窗口） | bridge.mjs `isDuplicate` | 同名移植 |
| 占位消息"思考中" + `message.update` 回填 + 失败降级新发 | bridge.mjs handler | `runTurn()` |
| 群聊 `@_user_N` 占位符清理 + mention 门控 | bridge.mjs / OpenClaw requireMention | `stripMentions()` + dispatcher |
| 出站 4000 字符按行分块 | OpenClaw `textChunkLimit` | `chunkText()` |
| 本地文件外发白名单（防外泄） | bridge.mjs `isAllowedOutboundPath` | 同名移植 |
| p2p 按发送者 / group 按 chat 隔离会话 | bridge.mjs sessionKey | 每 chat 一个 worker |
| 权限审批转人工（Allow/Deny 选项） | Hermes 审批卡片 | `askPermission()` Card 2.0 按钮 + 编号文本降级 |
| 表情回应做 typing indicator | OpenClaw `typingIndicator` | `addReaction()` 👀→✅ |
| @后拉取群历史做上下文 | OpenClaw/Hermes 群聊会话隔离思路 | `fetchGroupContext()` + `formatGroupContext()` |
| 崩溃恢复 `session/load` | ACP v1 + 适配器能力（实测 `loadSession: true`） | `run()` 恢复分支 |
| 自测模式 | bridge.mjs `runSelfTest` | `node bridge.js --selftest` |

## 4. 部署步骤（可操作）

### 4.1 飞书应用

1. [开放平台](https://open.feishu.cn) 创建企业自建应用，启用**机器人**能力。
2. 权限：`im:message`、`im:message:send_as_bot`、`im:message.p2p_msg:readonly`、`im:message.group_at_msg:readonly`（接收群内 @消息）。
   - **流式回复 / 审批卡片**（LarkChannel 走 CardKit 卡片实体）：需开通 `cardkit:card:write`（创建并更新卡片实体）
   - **群聊上下文功能**（@后自动读群历史）：需开通 `im:message.group_msg`（读取群组所有消息，敏感权限，需管理员审批）
   - **表情回应**（👀/✅）：开通消息表情回复相关权限（开放平台搜"reaction"/"表情"，以实际列表为准）
   - **入站图片**（发图给机器人识读）：开通 `im:resource`（获取消息中的资源文件）。缺权限时图片降级为"下载失败"文字提示，不影响文本链路
3. 事件订阅选**长连接**，订阅 `im.message.receive_v1`。
   - **卡片按钮回调**：还需在 **应用 → 事件与回调 → 回调配置** 里开启（同样走长连接，无需回调 URL）。注意：不配置时消费端启动无报错，但收不到任何 `card.action.trigger` 事件。
4. 发布版本；单聊直接发消息，或把机器人拉进群。

### 4.2 服务器准备

```bash
# Claude Code 已安装并登录（适配器复用其登录态；或 export ANTHROPIC_API_KEY）
claude --version

cd feishu-claude-bridge
npm install                # 若 node_modules 不在
cp .env.example .env
vim .env                   # 填 FEISHU_APP_ID / SECRET / CLAUDE_PROJECT_DIR / ALLOWED_*
```

### 4.3 验证与启动

```bash
node bridge.js --selftest   # 49 项逻辑自测，无需任何凭据
node bridge.js              # 前台启动，看到 "[OK] Feishu <-> Claude Code ACP bridge started" 即成功

npm run start:bg            # 后台启动（nohup，日志追加到 logs/bridge.log，pid 存 bridge.pid）
npm run logs                # tail -f 日志
npm run stop:bg             # 按 pid 停止
```

### 4.4 使用

| 你在飞书发 | 效果 |
|---|---|
| 任意文本（单聊） | 进入该会话绑定的 Claude Code session，原消息上先加 👀、完成后换 ✅，流式回进度（🔧 工具调用、📋 计划），回合结束回填完整回复 |
| 群聊普通消息（未 @） | **完全忽略**（不回复、不表情） |
| 群聊 @机器人 | 自动拉取群内最近 20 条消息作为背景上下文（排除机器人自己的消息），连同你的问题一起交给 Claude，回复发到群里 |
| 点击 🔐 审批卡片按钮 / 回复数字 | 仅在 `BYPASS_PERMISSIONS=false`（或 root 下 bypass 不可用回退）时才会出现审批；默认 bypass 模式直接执行 |
| `/attach` | 列出 `CLAUDE_PROJECT_DIR` 对应的最近 5 个本地 Claude Code 会话（uuid + 时间 + 首条消息摘要） |
| `/whoami` | 任何人可用（不受机主门控）：回显自己的 open_id 和当前 chat_id，用于填 `OWNER_USERS`/`ALLOWED_USERS` |
| `/attach <序号或uuid>` | 把本飞书会话绑定到指定本地会话——下一条消息走 `session/load`（等价 `claude -r`）resume 其历史 |
| `/cancel` | 中断当前回合（session/cancel） |
| `/reset` | 解绑当前会话；下一条消息按 `AUTO_ATTACH_LATEST` 自动接取最近已有会话或提示 `/attach` |
| `/status` | 查看 worker 状态 / sessionId / 项目目录 |

### 4.5 常驻部署（systemd）

```ini
# /etc/systemd/system/feishu-claude-bridge.service
[Unit]
Description=Feishu <-> Claude Code ACP bridge
After=network-online.target

[Service]
WorkingDirectory=/opt/feishu-claude-bridge
ExecStart=/usr/bin/node bridge.js
Restart=always
RestartSec=5
Environment=HOME=/home/youruser   # 适配器需要能读到 Claude 登录态

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable --now feishu-claude-bridge
journalctl -u feishu-claude-bridge -f
```

## 5. 关键行为说明

- **机主命令隔离**：`OWNER_USERS` 配置后，`/attach` `/reset` `/cancel` `/status` 等斜杠命令只有机主能执行（其他人触发**静默忽略，无任何回复**），但**群内任何白名单成员的 @ 消息照常响应**——共享同一个绑定会话。留空 = 不限制。**注意：`OWNER_USERS` 未配置时拦截不生效**（所有人可执行命令）；获取自己 open_id：给机器人发 `/whoami`，或看日志 `[in]` 行。
- **bypass 权限模式（默认）**：会话建立后自动 `session/set_mode → bypassPermissions`，Claude 执行命令/改文件**不再弹审批**（适配器源码确认：非 root 可用；root 需 `IS_SANDBOX=1`，失败自动回退审批模式，`/status` 会显示当前模式）。⚠️ 这等价于把机器 shell 权限开放给白名单内的飞书用户，`ALLOWED_CHAT_IDS`/`ALLOWED_USERS` 必须收紧。`BYPASS_PERMISSIONS=false` 恢复卡片审批流。
- **静默流式（默认）**：只流式最终回复卡片（🤔 生成中 → ✅ 回复），中间的 🔧 工具调用、📋 计划默认**不发**；`SHOW_TOOL_PROGRESS=true` 恢复展示。
- **流式回复（卡片）**：回复由交互卡片承载——首个输出块（或 3s 无输出的占位）发出"🤔 Claude 生成中…"卡片，之后每 ≥`STREAM_THROTTLE_MS`（默认 1200ms）把累积全文 `im.v1.message.patch` 回同一张卡片，回合完成把头换成"✅ Claude 回复"。飞书**只允许更新卡片消息**（文本消息 patch 必 400），所以流式必须走卡片；卡片通道失败自动降级回合结束发文本。
- **只连已有会话（不新建）**：bridge 从不调用 `session/new`。默认（`AUTO_ATTACH_LATEST=false`）每个飞书 chat **必须先 `/attach` 手动绑定**才能对话；设 true 才允许未绑定时自动接入项目 mtime 最新的已有会话。load 失败/适配器不支持 loadSession 一律拒绝并提示，不静默新建。
- **会话映射**：每个飞书 chat 一个 `claude-code-acp` 子进程 + 一个 ACP session。进程崩溃/空闲回收（默认 30 分钟）后，下一条消息自动 `session/load` 恢复上下文——实测适配器 `loadSession: true`。
- **群聊策略（增量上下文）**：默认"不 @ 不理"（`GROUP_REQUIRE_MENTION=true`，且平台层只推送 @ 消息，省配额）。被 @ 后调 `im.v1.message.list` 拉群历史，**按 chat 记录水位线（`lastCtxTs`，已交付消息的最大 create_time），每次只拉水位线之后的新消息**（API 原生 `start_time` 过滤）——同一批群消息不会跨回合重复投喂，会话本身记得的不会重发。首次或被 `/attach`/`/reset` 换绑后水位线清零，拉完整窗口（默认 20 条）。机器人自己的消息过滤、撤回跳过、非文本降级 `[image]`；缺 `im:message.group_msg` 权限时静默降级为无上下文回复。
- **卡片审批**：`session/request_permission` 渲染为 Card 2.0 交互卡片——每个 ACP option 一个按钮（`allow_once` 主按钮、`reject` 红色 danger），点击走 `card.action.trigger` 回调（同一条 WS 长连接，SDK 原生支持），回调用 `event_id` 去重，处理完 `im.v1.message.patch` 把卡片置灰并标注"提问人/成员 已选择：xxx"。群里任何成员都能点（记录点击人）。卡片发送失败自动降级为编号文本回复；超时（默认 300s）自动拒绝并更新卡片。`CARD_PERMISSIONS=false` 可强制纯文本。
- **接管本地会话（/attach）**：`session/load` 底层就是 Claude Agent SDK 的 `resume`（等价终端 `claude -r <uuid>`），从 `~/.claude/projects/<slug>/<uuid>.jsonl` 读历史。两个硬约束：① `CLAUDE_PROJECT_DIR` 必须与终端跑 `claude` 的目录一致（resume 按项目路径定位 JSONL）；② **不要双开**——TUI 还开着时接入，两边各持一份历史副本会分叉，正确姿势是终端 `Ctrl+C` 退出后再 `/attach`。反向接管同样可行：`/status` 里的 session id 拿去 `claude -r` 即可在终端继续飞书里的对话。
- **@提问人 / @第三人转达**：桥接从群入站事件自动学习"姓名→open_id"花名册（`state/sessions.json` 的 `roster`，无需通讯录权限）。文本降级路径把正文里的 `@张三` 原地替换成真实 `<at>` 标签；流式卡片因 `stream_text` 不支持 at 标签，定稿后补发一条轻文本（提问人 + 正文 @ 到的群成员，仅在有人可 @ 时发）。效果：对机器人说"完成后 @某某"，Claude 正文写 `@某某` 即可真实提醒；`AT_ASKER=false` 全关。局限：只能 @ 到**在该群发过言的人**（花名册未收录的名字保持纯文本）。
- **回合日志**：`[turn] ▶`（开始）/ `[tool]`（每次工具调用）/ `[turn] ✔ stop=… 123.4s out=…字`（正常结束，stopReason 可判断是否被 max_turns 等截断）/ `[turn] ✖ idle-timeout`（长工具静默超 `TURN_TIMEOUT_MIN` 被中断——回复"不完整"多半是这个，调大即可）/ `[queue]`（排队深度）/ `[at]`（补发提醒）。
- **卡片保活**：流式卡片存在期间，超过 `CARD_HEARTBEAT_MS`（默认 60s）没有新回填就重刷一次当前内容，防止长时间跑工具导致卡片实体过期；若定稿仍失败则自动降级为文本消息发送全文。
- **入站图片**：单发图片、富文本内嵌图会被下载并以 ACP `image` 块送入 Claude Code 识读（适配器 `promptCapabilities.image: true`）。限制：单条最多 4 张、单张 ≤4MB、png/jpeg/gif/webp；纯图无文字时以"（用户发送了图片）"为指令；群聊背景上下文仍只取文本。需 `im:resource` 权限。
- **表情回应**：收到消息在原文上加 `GLANCE`，回合完成删掉换 `DONE`；`REACTIONS_ENABLED=false` 可关。emoji key 必须取自开放平台"表情文案说明"列表（`EYE` 不在列表内）。
- **消息串行**：同一会话内消息按队列串行处理（回合进行中发的消息排队，不会打断）；审批等待期间发的非数字消息也会排队。
- **安全阀**：
  - `ALLOWED_CHAT_IDS` / `ALLOWED_USERS` 白名单（强烈建议配置——能发消息=能驱动你机器上的 Claude Code）；
  - 默认 bypass 模式下**没有审批环节**——白名单是唯一防线；若关闭 bypass，审批超时默认拒绝、永不自动批准；
  - `ALLOWED_OUTBOUND_DIRS` 默认空 = 禁止把本地文件发回飞书。

## 6. 故障排查

| 症状 | 原因 / 处理 |
|---|---|
| 启动报 `appId is needed` | `.env` 未填或字段名不对 |
| WS 连上但收不到消息 | 应用未发布版本 / 未订阅 `im.message.receive_v1` / 事件订阅模式没选"长连接" |
| 回复报权限错误 | 机器人不在群里 / 缺 `im:message:send_as_bot` |
| 子进程秒退 | `claude` 未登录或无 `ANTHROPIC_API_KEY`；手动跑 `./node_modules/.bin/claude-code-acp` 看 stderr |
| 占位消息没变成回复 | 飞书 `message.update` 对纯文本支持有限，代码已自动降级为再发一条新消息 |
| 👀/✅ 表情没出现 | **`emoji_type` 必须是开放平台"表情文案说明"里的合法 key**（如 `GLANCE`/`DONE`/`THUMBSUP`；`EYE` 不合法，报 99992402 field validation failed）。缺权限时报错在日志 `[reaction add fail]`，不影响主流程 |
| 占位/回复消息报 400 field validation | 历史版本用 `message.update` 改文本消息——飞书只允许更新**卡片**。现版本流式全走卡片，若仍见 400 看 `[stream fail]` 日志 |
| 启动就 auto-attach 了 | `AUTO_ATTACH_LATEST` 默认已改为 false，需显式 `/attach`；确认 .env 没写 true |
| 群聊不响应 | 默认需要 @机器人（`GROUP_REQUIRE_MENTION=true`） |
| 群聊回复没带上群历史 | 缺 `im:message.group_msg` 敏感权限（看日志 `[group context fail]`）；或 `GROUP_CONTEXT_ENABLED=false` |
| 发图片没反应/提示下载失败 | 缺 `im:resource` 权限（看日志 `[img] 下载失败`）；或格式不在 png/jpeg/gif/webp、大小超 4MB |
| 流式/审批卡片报 400 或降级为文本 | 缺 `cardkit:card:write` 权限（LarkChannel 流式走卡片实体）；看日志 `[stream fail]`/`[channel error]` |
| `.env` 里 REACTION_* 配了不存在的 emoji_type | 首次失败会提示"emoji_type 无效或已停用"，之后不再重试；合法值见开放平台"表情文案说明"（如 GLANCE/DONE/THUMBSUP） |
| 👀/✅ 表情没出现 | 缺表情回复权限，或 emoji key 不对（日志 `[reaction add fail]`）；不影响主流程，可 `REACTIONS_ENABLED=false` 关掉噪音 |
| 卡片按钮点了没反应 | 未在开放平台开启**回调配置**（事件与回调页，和事件订阅是两个开关）；或卡片已被处理（按钮置灰后回调被忽略，属正常） |
| 审批总是发成文本 | 卡片发送失败的降级（看日志 `send card failed`），常见原因：卡片 JSON 校验不过、缺 `interactive` 消息权限 |
| 一直"思考中"不回复，日志有 `[BashTool] Pre-flight check is taking longer than expected` | Claude Code 子进程连不上 Anthropic API——终端有代理但 bridge 进程没有。`ps eww $(cat bridge.pid)` 对比 `env` 里的 `HTTPS_PROXY`/`ANTHROPIC_BASE_URL`，缺的补进 `.env`。`TURN_TIMEOUT_MIN` 是**空闲超时**（默认 10 分钟），持续有输出的长任务不会被误杀 |
| `/attach` 绑定成功但下条消息说"尚未绑定" | 多半是**同时跑着两个 bridge 进程**（事件被分流到另一个实例）。`pgrep -f bridge.js` 检查；新版有 pid 单实例守护，重复启动会直接拒绝 |
| `/attach` 列不出会话 | `CLAUDE_PROJECT_DIR` 与终端目录不一致（slug 目录对不上）；或该项目从没跑过 `claude` |
| `/attach` 后像丢了上下文 | uuid 无效时自动降级为新会话（日志 `session/load failed`）；确认 TUI 已退出、目录一致 |
| 上下文丢了 | 检查 `state/sessions.json` 是否被删；`/reset` 会主动清空 |
| 长回复被拆多条 | 正常，`TEXT_CHUNK_LIMIT=4000` |

## 7. 与路径 A（OpenClaw）的取舍

| | 本桥接（B） | OpenClaw（A） |
|---|---|---|
| 组件 | 3 个 npm 包 + 1 个脚本 | 完整网关框架 |
| 渠道 | 仅飞书 | 飞书/Telegram/钉钉/… |
| 流式 | 文本分条 + 占位回填 | Card Kit 原生流式卡片 |
| 入站持久化 | 无（重启丢排队消息） | 有（重启不丢，按聊天串行） |
| 审批 | 编号文本回复 | 卡片按钮 |
| 维护成本 | 自己维护 ~540 行 | 跟随上游升级 |

单渠道自用选 B 足够；要多渠道或不想碰代码就上 A。

## 8. 可选增强（按性价比排序）

1. **流式卡片**：`im.v1.message.create` 发 interactive 卡片 + Card Kit `streaming_mode`，替代分条文本。
2. **图片输入**：`im.message.receive_v1` 的 image 消息 → `client.im.v1.messageResource.get` 下载 → ACP prompt 的 `ContentBlock::Image`（适配器已声明 image 能力）。
3. **审批卡片**：订阅 `card.action.trigger` 回调，把 🔐 编号回复换成按钮。
4. **入站持久队列**：消息先落盘再处理，重启后重放（OpenClaw 模式）。

---

## 参考

- ACP 协议: https://agentclientprotocol.com/protocol/v1/overview
- TS SDK: https://www.npmjs.com/package/@agentclientprotocol/sdk
- Claude 适配器: https://github.com/zed-industries/claude-code-acp
- 参考实现: https://cdn.jsdelivr.net/npm/openclaw-chat-cn@1.0.2/bridge.mjs
- OpenClaw Feishu: https://docs.openclaw.ai/zh-CN/channels/feishu
- Hermes Feishu: https://github.com/NousResearch/hermes-official-plugins/tree/main/feishu
