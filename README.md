# WeCom Bridge

[English](README.md) | [简体中文](README.zh-CN.md)

A two-way bridge between multiple WeCom AI Bots (long-connection mode) and [Stably Orca](https://www.onorca.dev/) worktree sessions. Orca run results are pushed to WeCom automatically, and messages from WeCom are injected into the correct worktree terminal or managed agent session.

## Features

- **Multiple bots**: each bot has its own long connection and OS-keychain Secret. Connections run in parallel without kicking each other, and bindings are scoped to `(bot, chat)` — the same person chatting with two bots stays fully isolated.
- **Two delivery targets**: **terminal** bindings type commands into a shell; **agent** bindings manage a background terminal-surface agent session and feed WeCom messages into its composer. (Native chat UI panes cannot be injected — a host API boundary.)
- **Results upstream**: agent status changes (done / failure / interruption, etc.) are pushed to WeCom as markdown messages with a summary of the terminal output.
- **Commands downstream**: messages from WeCom single chats or group chats are injected into the selected target, with a stream acknowledgement returned.
- **Multi-worktree routing isolation**: one chat can bind to multiple worktrees (same project's different branches or cross-project ones). Short codes, name prefixes, quoted replies, and an active pointer route precisely with zero cross-talk; short codes are scoped per `(bot, chat)`.
- **Credential safety**: each bot's Secret is stored under its own key in the OS keychain, never in plain text; unavailable keychain fails explicitly, with no plain-text fallback.
- **Visible failures**: cross-worktree delivery switches foreground focus first; if disabled or headless, the command is rejected with an explicit reason.

## Installation

Requirements: Orca ≥ 1.4.248, and the BotID / Secret of a WeCom AI Bot in long-connection mode.

Once listed in the plugin directory:

```bash
orca plugin install wqliang/orca-wecom-bridge
```

You can also install from source: clone this repository and add its root directory as a local folder plugin in Orca Settings → Plugins.

The first load requires approval and lists the requested capabilities. Please confirm the source is trusted before accepting — `terminal:send` allows the plugin to run commands in your terminals.

## Configuration

1. Open the **WeCom Bridge** panel. In the **robots** table, add a bot with a `key`, a display label and its BotID (v1.0 configs are migrated automatically into a `default` bot).
2. Click **配置** on that bot and enter its Secret (stored under `wecom.botSecret.<key>` in the OS keychain), then **连接**. Add more bots as needed — they connect in parallel.
3. Send any message to the bot in WeCom. It replies with your chat key (`single:<userid>` / `group:<chatid>`).
4. In **Add binding**, select the target bot, chat key, worktree, and a target type:
   - **Terminal** — inject into a chosen shell (a background terminal can be created for worktrees without one);
   - **Agent** — choose an agent (`claude` / `codex` / …) and optionally a past session to resume. The first message is delivered as the agent's prompt; subsequent messages are typed into the managed agent terminal via `terminal.sendText`.
5. Once bound, the bot pushes a short-code table (grouped by bot when several are configured), and you can send commands from WeCom directly.

> Agent bindings talk to a plugin-managed background agent session in the same worktree and with the same agent account. It does **not** share context with an already-open chat UI pane — that is a host API boundary in Orca 1.4.269.

## Usage

| Input in WeCom | Behavior |
|---|---|
| Any message from an unbound chat | Prompts you to add a binding in the panel |
| `#2 check logs` | Routes to the second binding of that chat by short code |
| `[fix-login] rerun tests` | Routes by worktree name prefix |
| Reply while quoting a result push | Returns to the worktree that produced it (matched by push-body fingerprint) |
| Message without a prefix (multiple bindings) | Routes to the chat's active pointer (the last successfully delivered worktree); if none, returns a numbered selection card valid for 5 minutes |
| `2` | Only interpreted in the numbered-selection state; otherwise injected as a regular command |

The command palette provides `WeCom Bridge: Show Status` / `Connect` / `Disconnect` / `Dispatch Text To Terminal`.

## Implementation notes

| Topic | Detail |
|---|---|
| Runtime | A `trusted-worker` plugin running in a separate Node process; the long connection uses a built-in zero-dependency RFC6455 client because this gateway is incompatible with undici's global WebSocket. |
| Protocol acknowledgements | Subscribe, heartbeat, and send acknowledgements carry no `cmd` and are distinguished by `req_id` prefixes; replies use the `stream` message type; pushes consistently use `chatid` + `markdown`. |
| Quote routing | Send acknowledgements contain no msgid, so quoted replies are matched against a normalized fingerprint of the push body. The fingerprint index is persisted per bot and survives worker reloads. |
| Multiple connections | One `WeComConn` per bot in a `ConnPool`; the source bot is injected by the connection layer into every callback, so replies and card actions always go back through the correct connection. Bindings, active pointers, short codes and the dedupe key are all scoped to `(bot, chat)`. |
| Agent bindings | `agent.launch({prompt})` / `agent.resume({sessionId})` starts or resumes a terminal-surface agent in the background; the returned terminalId is stored on the binding, and all later messages reuse the same proven `TerminalSender` path. |
| Focus injection | Orca's `terminal.sendText` only accepts terminals in the focused worktree; for cross-worktree delivery the plugin calls `terminal.focus`, waits for the target to become foreground, then injects. |
| Panel bridge | The panel is an HTML fragment injected into Orca's frame shell and talks to the worker through `orca.plugin.request` / `orca.plugin.on`. It has no network access; all networking happens in the worker. |
| Length and dedup | Injected text is truncated to 4000 characters (`sendText` limit is 4096); messages and events are deduplicated by msgid; the same worktree status is pushed at most once every 5 seconds. |

## Capabilities

Ten capabilities are requested on installation:

| Capability | Purpose |
|---|---|
| `workspace:read` | List workspaces and terminals, detect the focused one, and receive `workspace.created` events |
| `agent:read` | Receive `agent.status.changed` events (requested as a pair by the host) |
| `agent:launch` | Start / resume a background terminal-surface agent for agent-type bindings |
| `terminal:read` | Read terminal tail output for completion summaries |
| `terminal:send` | Inject WeCom commands into agent terminals; also required by `terminal.create` |
| `workspace:write` | `terminal.focus`: Orca's `sendText` only affects the focused worktree, so cross-worktree injection must switch foreground first |
| `storage:own` | Persist the binding table, chat active pointers, and push fingerprint index |
| `secrets:own` | Store the bot Secret in the OS keychain instead of plain text |
| `settings:own` | Reserved for future configuration options; unused in this version |
| `notifications:show` | Desktop notification when credential validation fails |

## Verification

End-to-end verified against Orca 1.4.269 and a real WeCom bot:

- Long-connection authentication succeeds; the 30-second heartbeat ran through multiple cycles without reconnects.
- The full chain works: inbound messages, panel binding, focus-switch injection, stream acknowledgements, status pushes, and quoted replies.
- Four worktrees (including two branches of the same project and a cross-project one) were bound to a single chat and bot; short-code, active-pointer, and quote routing all hit the correct target with zero cross-talk on terminal read-back.
- Self-tests: `node tools/router.selftest.mjs` 31/31, `node tools/worker.smoke.mjs` 72/72 (includes two parallel fake bots and agent-type bindings).
- v1.1.0 additions are covered by automated tests only (two-bot isolation, per-bot secrets, `(bot,chat)` binding scope, agent launch/resume); live re-verification on the real host is pending the user's approval of the new `agent:launch` capability.

## Known limitations

- Cross-worktree delivery requires switching Orca's foreground focus, which is a consequence of the host API. With "auto focus" disabled, commands to non-focused worktrees are rejected with an explicit reason.
- Headless `orca serve` has no window to focus, so only the foreground worktree can receive commands (the panel shows a warning).
- Completion summaries come from the last N lines of plain terminal text and may include TUI border characters.
- Native chat UI sessions have no injectable terminalId. The plugin provides an equivalent channel by managing a terminal-surface agent session, which does not share context with an already-open chat pane.

## Project structure

```
orca-plugin.json            plugin manifest
main.mjs                    worker: host adapter, ConnPool (one WS per bot), bindings and
                            (bot,chat)-scoped routing, AgentLauncher, TerminalSender, event pushes
lib/ws-client.mjs           zero-dependency RFC6455 WebSocket client
panel/index.html            Orca panel (HTML fragment)
tools/router.selftest.mjs   routing self-tests (31 cases)
tools/worker.smoke.mjs      end-to-end smoke tests (72 cases: multi-bot isolation + agent bindings)
tools/ws-live.mjs           gateway connectivity probe (development use)
```

## Development checks

```bash
orca plugin validate .
orca plugin check .
node tools/router.selftest.mjs
node tools/worker.smoke.mjs
```

## License

Apache-2.0. See [LICENSE](LICENSE).
