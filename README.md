# WeCom Bridge

[English](README.md) | [简体中文](README.zh-CN.md)

A two-way bridge between multiple WeCom AI Bots (long-connection mode) and [Stably Orca](https://www.onorca.dev/) worktree sessions. Orca run results are pushed to WeCom automatically, and messages from WeCom are injected into the correct worktree terminal.

> **Scope — terminal mode only.** This version supports **terminal mode only**: the agent must run inside a worktree terminal, and every binding targets a terminal. Orca's native chat UI sessions (structured agent sessions) cannot be bound and cannot receive injected messages, because they expose no injectable terminal — a host API boundary. Note that "Chat UI text" below only refers to reading the Markdown *as displayed by the chat UI* for the push body; it does **not** mean chat UI sessions are supported as an agent mode.

## Features

- **Multiple bots**: each bot has its own long connection and OS-keychain Secret. Connections run in parallel without kicking each other, and bindings are scoped to `(bot, chat)` — the same person chatting with two bots stays fully isolated.
- **Terminal-only delivery**: every binding types commands into a selected worktree terminal. Legacy agent-type bindings are migrated to terminal bindings on load, keeping their already-backfilled terminalId. Native chat UI sessions have no injectable terminal and are not supported (see scope note above).
- **Results upstream**: agent status changes (done / failure / interruption, etc.) are pushed to WeCom as markdown messages. By default the summary is the **same clean Markdown shown in Orca's Chat UI**, read via the built-in `orca agent list/read` CLI (Host API exposes no chat API); it automatically falls back to a cleaned terminal tail when the CLI is unavailable. Switch back to terminal-only summaries with `push.source = "terminal"` in the panel.
- **Commands downstream**: messages from WeCom single chats or group chats are injected into the selected terminal, with a stream acknowledgement returned.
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
   - Select a worktree and one of its terminals, or leave it at "first terminal" to auto-pick.
5. Once bound, the bot pushes a short-code table (grouped by bot when several are configured), and you can send commands from WeCom directly.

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
| Terminal-only bindings | All bindings use `TerminalSender`; legacy agent bindings are normalized to terminal type at load time, preserving their backfilled terminalId. No `agent.launch` / `agent.resume` calls. |
| Focus injection | Orca's `terminal.sendText` only accepts terminals in the focused worktree; for cross-worktree delivery the plugin calls `terminal.focus`, waits for the target to become foreground, then injects. |
| Panel bridge | The panel is an HTML fragment injected into Orca's frame shell and talks to the worker through `orca.plugin.request` / `orca.plugin.on`. It has no network access; all networking happens in the worker. |
| Length and dedup | Injected text is truncated to 4000 characters (`sendText` limit is 4096); messages and events are deduplicated by msgid; the same worktree status is pushed at most once every 5 seconds. |

## Capabilities

Nine capabilities are requested on installation:

| Capability | Purpose |
|---|---|
| `workspace:read` | List workspaces and terminals, detect the focused one, and receive `workspace.created` events |
| `agent:read` | Receive `agent.status.changed` events (requested as a pair by the host) |
| `terminal:read` | Read terminal tail output as a fallback summary when the Chat UI reply is unavailable |
| `terminal:send` | Inject WeCom commands into worktree terminals; also required by `terminal.create` |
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
- Self-tests: `node tools/router.selftest.mjs` 31/31, `node tools/worker.smoke.mjs` 127/127 (two parallel fake bots, per-bot secrets, `(bot,chat)` scope, legacy agent binding migration, no `agent.launch` calls).
- v1.1.0 multi-bot and markdown push improvements were verified live on the real host; the terminal-only delivery mode and legacy binding migration are covered by automated tests. Completion summaries now strip Claude Code / Orca TUI chrome, normalize lists, and cap length before rendering as Markdown. The Chat UI reply path (match by `paneKey`, then worktree name/title; `agent read` fallback; `working` guard) is covered by injected-CLI smoke cases.

## Known limitations

- Cross-worktree delivery requires switching Orca's foreground focus, which is a consequence of the host API. With "auto focus" disabled, commands to non-focused worktrees are rejected with an explicit reason.
- Headless `orca serve` has no window to focus, so only the foreground worktree can receive commands (the panel shows a warning).
- Fallback summaries come from the last N lines of terminal text; TUI status lines and ANSI codes are filtered, but a highly custom terminal renderer may still leave some artifacts. Chat UI replies come from `agent list --json` / `agent read --json`; they need Orca's managed agent hooks enabled and the CLI reachable (auto-detected under `%LOCALAPPDATA%/Programs/orca/resources/bin`, overridable in the panel). Overlong replies are truncated to 1500 characters.
- Native chat UI sessions have no injectable terminalId, so they cannot receive WeCom messages. Use a terminal (CLI) agent in the target worktree, and bind that terminal.

## Project structure

```
orca-plugin.json            plugin manifest
main.mjs                    worker: host adapter, ConnPool (one WS per bot), bindings and
                            (bot,chat)-scoped routing, TerminalSender, event pushes
lib/ws-client.mjs           zero-dependency RFC6455 WebSocket client
panel/index.html            Orca panel (HTML fragment)
tools/router.selftest.mjs   routing self-tests (31 cases)
tools/worker.smoke.mjs      end-to-end smoke tests (127 cases: multi-bot isolation + migration + summary formatting + Chat UI CLI reply)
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
