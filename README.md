# Feishu ↔ Claude Code Bridge

在飞书里远程驱动你**本机已运行过**的 Claude Code：单聊/群聊发消息，流式卡片看回复，手机上批准工具权限，图片报错截图直接丢给 Claude 分析。

一个零公网暴露的常驻 Node 进程：飞书侧走官方 SDK **长连接**（无需服务器/回调地址/Webhook），本机侧以 ACP 协议挂载 `claude-code-acp` 适配器，桥接两边消息、卡片与审批。

```
飞书 App ──WS长连接──> bridge.js ──stdio──> claude-code-acp ──> Claude Code
                        │ (ACP session/load，只连已有会话)
                        └── state/sessions.json（chat_id → sessionId 绑定 + 群上下文水位线 + 群成员花名册）
```

## 特性

- **只连已有会话，永不新建**：先在终端跑一次 `claude`，飞书里 `/attach` 选择接入；重启 bridge 后绑定自动恢复，对话上下文存在 `~/.claude/projects/` 里，与终端双向接力
- **流式打字机卡片**：官方 LarkChannel 流式组件 + 心跳保活，定稿失败自动降级文本，长任务不被误杀（空闲超时制）
- **群聊模式**：不 @ 不理；被 @ 时自动携带群增量上下文（水位线去重，不重复烧 token）；回复自动 @ 提问人，正文里写 `@张三` 会转成真实提醒（花名册自动学习，无需通讯录权限）
- **权限审批**：Claude 请求执行命令时弹卡片按钮（允许/拒绝），bypass 模式下自动放行且不会被 plan 流程静默解除
- **图片输入**：报错截图直接发，转 base64 送入多模态会话
- **安全默认**：会话/用户白名单、机主专属斜杠命令、入站去重、本地文件外发目录限制

## 快速开始

```bash
cd feishu-claude-bridge
npm install
cp .env.example .env        # 填 APP_ID / APP_SECRET / CLAUDE_PROJECT_DIR，务必配白名单
node bridge.js --selftest   # 54 项离线自测
cd /path/to/your/project && claude   # 终端跑一次产生会话，Ctrl+C 退出
npm run start:bg            # 后台启动，日志在 logs/bridge.log
```

飞书里发 `/attach` → 从列表选一个本机会话 → 开始对话。

### 飞书开放平台配置

1. 自建应用 → 添加**机器人**能力；
2. 权限：`im:message`（收发消息）、`im:resource`（图片）、`cardkit:card:write`（流式卡片）、群上下文需 `im:message.group_msg`（敏感权限，需管理员审批）；
3. 事件订阅选**长连接**；**回调配置也要切到长连接**（卡片按钮回调用，容易漏，漏了卡片能发但点了没反应）；
4. 创建版本并发布。

## 命令

| 命令 | 说明 |
|---|---|
| `/attach` | 列出项目最近会话；`/attach <序号或uuid>` 绑定接入 |
| `/status` | 当前绑定、会话 id、运行状态 |
| `/reset` | 解绑会话（清空绑定，需重新 attach） |
| `/cancel` | 中断当前回合 |
| `/whoami` | 查自己的 open_id（配白名单/机主用） |

群聊中命令同样需要 @机器人。斜杠命令默认仅 `OWNER_USERS` 机主可执行。

## 配置

全部开关见 [.env.example](feishu-claude-bridge/.env.example)，关键项：

| 变量 | 默认 | 说明 |
|---|---|---|
| `ALLOWED_CHAT_IDS` / `ALLOWED_USERS` | 空=不限 | **强烈建议配置**，能发消息=能驱动你的机器 |
| `OWNER_USERS` | 空 | 可执行斜杠命令的机主 open_id |
| `BYPASS_PERMISSIONS` | true | 免审批直接执行；root 下需 `IS_SANDBOX=1` |
| `SHOW_TOOL_PROGRESS` | false | 只流式最终消息；true 时同步推送 🔧 工具过程 |
| `GROUP_CONTEXT_ENABLED` | true | 群聊被 @ 时携带增量背景 |
| `TURN_TIMEOUT_MIN` | 10 | 连续静默 N 分钟才中断（等审批不计入） |
| `HTTPS_PROXY` 等 | — | 终端 claude 正常而桥接卡住时，把终端代理变量复制过来 |

## 排障速查

| 症状 | 处理 |
|---|---|
| 一直 thinking 后超时中断 | bridge 进程缺 API 代理，补 `HTTPS_PROXY` |
| `Session not found` | 会话记录被清理或换了目录，重新 `/attach` |
| 群里回复不带上下文 | 查 `im:message.group_msg` 是否已开通**并发布版本**；日志 `[group context fail] code=` |
| 卡片按钮点了没反应 | 回调配置没切长连接 |
| 回复停在旧内容 | 看 `[turn]` 日志：`idle-timeout` 调大超时；`定稿回填失败` 已自动降级文本 |
| 两个实例抢消息 | 启动已内置单实例守护（`bridge.pid`），`npm run stop:bg` 后再启 |

完整部署文档（含 systemd 单元、事件模型、故障排查全表）：[docs/deployment.md](feishu-claude-bridge/docs/deployment.md)

## 开发

```bash
npm run selftest   # 离线单测（纯函数 + 状态机，无需飞书凭证）
npm run logs       # tail -f 日志
```

## License

ISC
