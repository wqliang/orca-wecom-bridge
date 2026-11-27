# WeCom Bridge

[English](README.md) | [简体中文](README.zh-CN.md)

企业微信智能机器人（API 长连接模式）与 [Stably Orca](https://www.onorca.dev/) worktree 会话之间的双向桥接插件：Orca 的运行结果自动推送到企微，企微消息按绑定精确注入对应 worktree 的终端。

## 功能

- **结果上行**：agent 状态变化（完成 / 失败 / 中断等）自动推送为企微 markdown 消息，附带该 worktree 终端的输出摘要。
- **指令下行**：企微单聊或群聊消息注入指定终端并执行，返回 stream 回执。
- **多 worktree 路由隔离**：同一会话可绑定多个 worktree（支持同项目不同分支、跨项目），通过短号、worktree 名前缀、引用回复或活跃指针精确寻址，互不串线。
- **终端管理**：可为未打开终端的 worktree 在后台创建终端；绑定终端被关闭时自动改绑到同 worktree 的剩余终端。
- **凭证安全**：Bot Secret 存入 Orca 的 OS 密钥库，不落明文；密钥库不可用时会明确报错，不做明文降级。
- **失败可见**：跨 worktree 注入会先切换前台焦点；关闭该行为或处于无头模式时会明确回执拒绝原因，而非静默失败。

## 安装

要求：Orca ≥ 1.4.248；企业微信智能机器人（API 长连接模式）的 BotID 与 Secret。

目录收录后，在 Orca 中执行：

```bash
orca plugin install wqliang/orca-wecom-bridge
```

也可以从源码安装：克隆本仓库，在 Orca 设置 → Plugins 中以**本地文件夹**方式添加仓库根目录。

首次加载会请求审批并列出所需权限，请确认来源可信后再同意——`terminal:send` 允许插件在你的终端里执行命令。

## 配置

1. 打开 Orca 的 **WeCom Bridge** 面板，填入 BotID 与 Secret 并保存，插件随即建立长连接。
2. 在企微里给机器人发任意一条消息，机器人会回复你的会话标识（单聊为 `single:<userid>`，群聊为 `group:<chatid>`）。
3. 在面板「添加绑定」中填入该会话标识，选择目标 worktree 与终端并保存。
4. 绑定成功后机器人会推送一张短号表，之后即可直接从企微发指令。

> 一个 worktree 可以绑定多个终端：选择哪个终端，指令就注入哪个 shell，完成摘要也取自它。面板可为尚无终端的 worktree 后台创建终端。

## 使用

| 企微中的输入 | 行为 |
|---|---|
| 未绑定会话的任意消息 | 提示先在面板添加绑定 |
| `#2 查日志` | 短号定向到该会话的第 2 个绑定 |
| `[fix-login] 重跑测试` | 按 worktree 名前缀定向 |
| 引用某条结果推送后回复 | 回到产生该结果的 worktree（按推送正文指纹匹配） |
| 无前缀直接发（多绑定） | 落到会话活跃指针（最近一次成功投递的 worktree）；无指针时返回编号选择卡片，5 分钟有效 |
| `2` | 仅在编号选择状态生效；其他时候按普通指令注入 |

命令面板提供 `WeCom Bridge: Show Status` / `Connect` / `Disconnect` / `Dispatch Text To Terminal`。

## 实现要点

| 主题 | 说明 |
|---|---|
| 运行环境 | `trusted-worker` 插件，独立 Node 进程；长连接由内置零依赖 RFC6455 客户端建立——该网关与 undici 的全局 WebSocket 不兼容。 |
| 协议回执 | 订阅、心跳、发送回执不带 `cmd`，按 `req_id` 前缀区分；回复消息使用 `stream` 类型；推送统一使用 `chatid` + `markdown`。 |
| 引用路由 | 发送回执不含 msgid，因此按推送正文的规范化指纹匹配引用；指纹表持久化，worker 重载后依然有效。 |
| 焦点注入 | Orca 的 `terminal.sendText` 只接受当前聚焦 worktree 的终端；跨 worktree 时先 `terminal.focus` 并等待目标成为前台，再注入。 |
| 面板通信 | 面板是注入 Orca frame 的 HTML 片段，通过 `orca.plugin.request` / `orca.plugin.on` 与 worker 通信；面板无网络权限，所有联网都在 worker 完成。 |
| 长度与排重 | 注入文本截断至 4000 字符（`sendText` 上限 4096）；消息与事件按 msgid 排重；同一 worktree 同一状态 5 秒内只推一次。 |

## 权限

安装时会请求以下 9 项能力：

| capability | 用途 |
|---|---|
| `workspace:read` | 列出 workspace 与终端、判定当前聚焦项、接收 `workspace.created` 事件 |
| `agent:read` | 接收 `agent.status.changed` 事件（宿主要求成对申请） |
| `terminal:read` | 读取终端尾部输出，作为完成摘要 |
| `terminal:send` | 向 agent 终端注入企微指令；`terminal.create` 也依赖此项 |
| `workspace:write` | `terminal.focus`：Orca 的 `sendText` 只对聚焦 worktree 生效，跨 worktree 注入必须先切换前台 |
| `storage:own` | 保存绑定表、会话活跃指针与推送指纹索引 |
| `secrets:own` | Bot Secret 存入 OS 密钥库，避免明文落盘 |
| `settings:own` | 预留给后续配置项，当前版本未使用 |
| `notifications:show` | 凭证校验失败时桌面提醒 |

## 验证状态

已在 Orca 1.4.269 与企业微信真实机器人上完成端到端验证：

- 长连接鉴权成功，30 秒心跳连续多轮无重连；
- 入站消息、面板绑定、焦点切换注入、stream 回执、状态推送、引用回复全链路打通；
- 同一 bot、同一会话绑定 4 个 worktree（含同项目两个分支与跨项目），短号 / 活跃指针 / 引用三路路由均精确命中，逐终端回读零串线；
- 自测：`node tools/router.selftest.mjs` 31/31，`node tools/worker.smoke.mjs` 44/44。

## 已知限制

- 跨 worktree 下行需要切换 Orca 前台焦点，这是宿主 API 的语义；关闭「自动切焦点」后，非前台 worktree 的指令会被拒绝并回执原因。
- 无头 `orca serve` 没有窗口可聚焦，仅前台 worktree 能收到指令（面板会显示警告）。
- 完成摘要取自终端末尾 N 行纯文本，可能包含 TUI 边框字符。
- 原生 chat UI 会话没有可注入的 terminalId；本插件通过代管一个 terminal-surface 的 agent 会话提供等价能力，与已打开的 chat pane 不共享上下文。

## 项目结构

```
orca-plugin.json            插件清单
main.mjs                    worker：宿主适配、绑定与路由、长连接、TerminalSender、事件推送
lib/ws-client.mjs           零依赖 RFC6455 WebSocket 客户端
panel/index.html            Orca 面板（HTML 片段）
tools/router.selftest.mjs   路由逻辑自测（31 项）
tools/worker.smoke.mjs      端到端冒烟（44 项）
tools/ws-live.mjs           网关连通性探测（开发用）
```

## 开发自测

```bash
orca plugin validate .
orca plugin check .
node tools/router.selftest.mjs
node tools/worker.smoke.mjs
```

## License

Apache-2.0，详见 [LICENSE](LICENSE)。
