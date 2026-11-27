# WeCom Bridge

[English](README.md) | [简体中文](README.zh-CN.md)

企业微信智能机器人（API 长连接模式）与 [Stably Orca](https://www.onorca.dev/) worktree 会话之间的双向桥接插件：支持配置多个 bot，各自独立连接；Orca 运行结果自动推送到企微，企微消息按绑定精确注入对应 worktree 的终端或代管 agent 会话。

## 功能

- **多机器人**：每个 bot 独立长连接、独立 Secret（存 OS 密钥库），并行运行互不踢线；绑定按 `(机器人, 会话)` 作用域隔离——同一个人在两个 bot 的单聊互不串线。
- **两种落点**：**终端**型把指令敲进指定 shell；**Agent** 型代管一个后台 terminal-surface agent 会话，企微消息成为它的对话输入（原生 chat UI pane 无法被宿主 API 注入）。
- **结果上行**：agent 状态变化（完成 / 失败 / 中断等）自动推送为企微 markdown 消息，附带终端输出摘要。
- **指令下行**：企微单聊或群聊消息注入选定落点，返回 stream 回执。
- **多 worktree 路由隔离**：同一会话可绑定多个 worktree（同项目不同分支、跨项目均可），短号、名字前缀、引用回复、活跃指针四级路由精确寻址、零串线；短号按 `(机器人, 会话)` 作用域分配。
- **凭证安全**：每个 bot 的 Secret 存在独立密钥键下，不落明文；密钥库不可用时明确报错，不降级明文。
- **失败可见**：跨 worktree 注入会先切换前台焦点；关闭该行为或处于无头模式时会明确回执拒绝原因。

## 安装

要求：Orca ≥ 1.4.248；企业微信智能机器人（API 长连接模式）的 BotID 与 Secret。

目录收录后，在 Orca 中执行：

```bash
orca plugin install wqliang/orca-wecom-bridge
```

也可以从源码安装：克隆本仓库，在 Orca 设置 → Plugins 中以**本地文件夹**方式添加仓库根目录。

首次加载会请求审批并列出所需权限，请确认来源可信后再同意——`terminal:send` 允许插件在你的终端里执行命令。

## 配置

1. 打开 **WeCom Bridge** 面板，在机器人表格中添加 bot：填 key（如 `default`/`ci`）、显示名称与 BotID（v1.0 旧配置会自动迁移为名为 `default` 的 bot）。
2. 点该 bot 的「配置」填入 Secret（按 `wecom.botSecret.<key>` 存入系统密钥库），再点「连接」。可继续添加多个 bot，各自并行连接。
3. 在企微给机器人发任意一条消息，机器人会回复会话标识（`single:<userid>` / `group:<chatid>`）。
4. 在「添加绑定」中选择目标机器人、会话标识、worktree 与落点类型：
   - **终端**——注入指定 shell（无终端的 worktree 可后台创建）；
   - **Agent**——选择 agent（`claude` / `codex` / …），可选历史会话恢复。首条消息作为 agent 的首个 prompt 投递，后续复用已验证的 `terminal.sendText` 打进代管终端。
5. 绑定成功后机器人推送短号表（多 bot 时按机器人分组），之后即可从企微发指令。

> Agent 型绑定对话的是插件代管的后台会话（同 worktree、同一 agent 账号），与已打开的 chat UI pane **不共享上下文**——这是 Orca 1.4.269 的宿主 API 边界。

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
| 引用路由 | 发送回执不含 msgid，因此按推送正文的规范化指纹匹配引用；指纹表按 bot 作用域持久化，worker 重载后依然有效。 |
| 多连接隔离 | 每个 bot 一个 `WeComConn`，由 `ConnPool` 管理；回调的来源 bot 由连接层注入，回执与卡片按钮都走回原连接。绑定、活跃指针、短号、排重键全部按 `(机器人, 会话)` 作用域隔离。 |
| Agent 型绑定 | `agent.launch({prompt})` / `agent.resume({sessionId})` 后台拉起 terminal-surface agent，回填返回的 terminalId；后续消息一律走已验证的 `TerminalSender`。 |
| 焦点注入 | Orca 的 `terminal.sendText` 只接受当前聚焦 worktree 的终端；跨 worktree 时先 `terminal.focus` 并等待目标成为前台，再注入。 |
| 面板通信 | 面板是注入 Orca frame 的 HTML 片段，通过 `orca.plugin.request` / `orca.plugin.on` 与 worker 通信；面板无网络权限，所有联网都在 worker 完成。 |
| 长度与排重 | 注入文本截断至 4000 字符（`sendText` 上限 4096）；消息与事件按 msgid 排重；同一 worktree 同一状态 5 秒内只推一次。 |

## 权限

安装时会请求以下 10 项能力：

| capability | 用途 |
|---|---|
| `workspace:read` | 列出 workspace 与终端、判定当前聚焦项、接收 `workspace.created` 事件 |
| `agent:read` | 接收 `agent.status.changed` 事件（宿主要求成对申请） |
| `agent:launch` | 为 agent 型绑定拉起 / 恢复后台 terminal-surface agent 会话 |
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
- 自测：`node tools/router.selftest.mjs` 31/31，`node tools/worker.smoke.mjs` 72/72（含双 bot 并行隔离与 agent 型绑定用例）。
- v1.1.0 新增部分目前仅由自动化用例覆盖（双 bot 隔离、分键 Secret、`(机器人,会话)` 绑定作用域、agent launch/resume）；真机复验需用户批准新增的 `agent:launch` 权限后再做。

## 已知限制

- 跨 worktree 下行需要切换 Orca 前台焦点，这是宿主 API 的语义；关闭「自动切焦点」后，非前台 worktree 的指令会被拒绝并回执原因。
- 无头 `orca serve` 没有窗口可聚焦，仅前台 worktree 能收到指令（面板会显示警告）。
- 完成摘要取自终端末尾 N 行纯文本，可能包含 TUI 边框字符。
- 原生 chat UI 会话没有可注入的 terminalId；本插件通过代管一个 terminal-surface 的 agent 会话提供等价能力，与已打开的 chat pane 不共享上下文。

## 项目结构

```
orca-plugin.json            插件清单
main.mjs                    worker：宿主适配、ConnPool（每 bot 一条 WS）、绑定与
                            (bot,chat) 作用域路由、AgentLauncher、TerminalSender、事件推送
lib/ws-client.mjs           零依赖 RFC6455 WebSocket 客户端
panel/index.html            Orca 面板（HTML 片段）
tools/router.selftest.mjs   路由逻辑自测（31 项）
tools/worker.smoke.mjs      端到端冒烟（72 项：多 bot 隔离 + agent 型绑定）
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
