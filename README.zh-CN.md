# WeCom Bridge

[English](README.md) | [简体中文](README.zh-CN.md)

企业微信智能机器人（API 长连接模式）与 [Stably Orca](https://www.onorca.dev/) worktree 会话之间的双向桥接插件：支持配置多个 bot，各自独立连接；Orca 运行结果自动推送到企微，企微消息按绑定精确注入对应 worktree 的终端。

> **适用范围：仅支持终端（terminal）模式。** 当前版本只支持终端模式——agent 必须在 worktree 的终端里运行，所有绑定的落点都是终端。Orca 原生 chat UI 会话（结构化 agent 会话）无法绑定、也无法接收注入的消息，因为它没有可注入的终端（宿主 API 边界）。注意下文「Chat UI 正文」仅指推送正文取自与 Chat UI 展示相同的 Markdown 文本，**并不代表支持用 chat UI 会话方式运行 agent**。

## 功能

- **多机器人**：每个 bot 独立长连接、独立 Secret（存 OS 密钥库），并行运行互不踢线；绑定按 `(机器人, 会话)` 作用域隔离——同一个人在两个 bot 的单聊互不串线。
- **仅终端落点**：所有绑定都把指令敲进指定 worktree 终端；旧的 agent 型绑定在加载时自动迁移为终端型，保留已回填的 terminalId。原生 chat UI 会话没有可注入终端，不受支持（见上方适用范围说明）。
- **结果上行**：agent 状态变化（完成 / 失败 / 中断等）自动推送为企微 markdown 消息。摘要默认取 **Orca Chat UI 里展示的那段干净 Markdown**——通过 Orca 自带 `orca agent list/read` CLI 读取（Host API 没有 chat 相关能力）；CLI 不可用时自动回退到清洗后的终端输出。在面板把「完成推送正文来源」切到「终端输出」即可切回旧行为。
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
4. 在「添加绑定」中选择目标机器人、会话标识、worktree 与终端（保持「终端（默认第一个）」则自动选取）。
5. 绑定成功后机器人推送短号表（多 bot 时按机器人分组），之后即可从企微发指令。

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
| 仅终端绑定 | 全部走 `TerminalSender`；旧 agent 型绑定在加载时归一化成终端型，保留已回填的 terminalId，不再调用 `agent.launch` / `agent.resume`。 |
| 焦点注入 | Orca 的 `terminal.sendText` 只接受当前聚焦 worktree 的终端；跨 worktree 时先 `terminal.focus` 并等待目标成为前台，再注入。 |
| 面板通信 | 面板是注入 Orca frame 的 HTML 片段，通过 `orca.plugin.request` / `orca.plugin.on` 与 worker 通信；面板无网络权限，所有联网都在 worker 完成。 |
| 长度与排重 | 注入文本截断至 4000 字符（`sendText` 上限 4096）；消息与事件按 msgid 排重；同一 worktree 同一状态 5 秒内只推一次。 |

## 权限

安装时会请求以下 10 项能力：

| capability | 用途 |
|---|---|
| `workspace:read` | 列出 workspace 与终端、判定当前聚焦项、接收 `workspace.created` 事件 |
| `agent:read` | 接收 `agent.status.changed` 事件（宿主要求成对申请） |
| `terminal:read` | 读取终端尾部输出，作为 Chat UI 正文不可用时的回退摘要 |
| `terminal:send` | 向 worktree 终端注入企微指令；`terminal.create` 也依赖此项 |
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
- 自测：`node tools/router.selftest.mjs` 31/31，`node tools/worker.smoke.mjs` 127/127（双 bot 并行、分键 Secret、`(机器人,会话)` 作用域、旧 agent 绑定迁移、全程不调用 `agent.launch`）。
- v1.1.0 多 bot 与 markdown 推送改进已在真机复验；仅终端模式与旧绑定迁移由自动化用例覆盖。完成摘要现会过滤 Claude Code / Orca 的 TUI 状态行、统一列表符号并限制长度后再渲染为 Markdown。Chat UI 正文路径（先按 paneKey、再按 worktree 名/标题匹配；`agent read` 兜底；`working` 状态拒取）由注入假 CLI 的用例覆盖。

## 已知限制

- 跨 worktree 下行需要切换 Orca 前台焦点，这是宿主 API 的语义；关闭「自动切焦点」后，非前台 worktree 的指令会被拒绝并回执原因。
- 无头 `orca serve` 没有窗口可聚焦，仅前台 worktree 能收到指令（面板会显示警告）。
- 回退摘要取自终端末尾 N 行文本；已过滤 ANSI 与常见 TUI 状态行，但高度定制的终端渲染器仍可能残留少量符号。Chat UI 正文来自 `agent list --json` / `agent read --json`，依赖 Orca 托管 hooks 已启用且 CLI 可达（默认探测 `%LOCALAPPDATA%/Programs/orca/resources/bin`，可在面板手动指定）；超长回复截断到 1500 字符。
- 原生 chat UI 会话没有可注入的 terminalId，无法接收企微消息。请在目标 worktree 中用终端（CLI）方式运行 agent，并绑定该终端。

## 项目结构

```
orca-plugin.json            插件清单
main.mjs                    worker：宿主适配、ConnPool（每 bot 一条 WS）、绑定与
                            (bot,chat) 作用域路由、TerminalSender、事件推送
lib/ws-client.mjs           零依赖 RFC6455 WebSocket 客户端
panel/index.html            Orca 面板（HTML 片段）
tools/router.selftest.mjs   路由逻辑自测（31 项）
tools/worker.smoke.mjs      端到端冒烟（127 项：多 bot 隔离 + 迁移 + 摘要格式化 + Chat UI CLI 正文）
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
