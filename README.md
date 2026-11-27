# WeCom Bridge

[English](README.md) | [简体中文](README.zh-CN.md)

A two-way bridge between WeCom AI Bots (long-connection mode) and [Stably Orca](https://www.onorca.dev/) worktree sessions. Orca run results are pushed to WeCom automatically, and messages from WeCom are injected into the correct worktree terminal.

## Features

- **Results upstream**: agent status changes (done / failure / interruption, etc.) are pushed to WeCom as markdown messages with a summary of the worktree terminal output.
- **Commands downstream**: messages from WeCom single chats or group chats are typed into the selected terminal and executed, with a stream acknowledgement returned.
- **Multi-worktree routing isolation**: one chat can bind to multiple worktrees (including different branches of the same project and cross-project worktrees). Short codes, worktree name prefixes, quoted replies, and an active pointer route each message precisely with zero cross-talk.
- **Terminal management**: create a background terminal for a worktree that has none; if a bound terminal is closed, the binding automatically falls back to another terminal in the same worktree.
- **Credential safety**: the bot Secret is stored in Orca's OS keychain, never in plain text. If the keychain is unavailable, setup fails explicitly instead of falling back to plain-text storage.
- **Visible failures**: cross-worktree delivery switches the foreground focus first; if that behavior is disabled or the host is headless, the command is rejected with an explicit reason instead of failing silently.

## Installation

Requirements: Orca ≥ 1.4.248, and the BotID / Secret of a WeCom AI Bot in long-connection mode.

Once listed in the plugin directory:

```bash
orca plugin install wqliang/orca-wecom-bridge
```

You can also install from source: clone this repository and add its root directory as a local folder plugin in Orca Settings → Plugins.

The first load requires approval and lists the requested capabilities. Please confirm the source is trusted before accepting — `terminal:send` allows the plugin to run commands in your terminals.

## Configuration

1. Open the **WeCom Bridge** panel in Orca, enter the BotID and Secret, and save. The plugin will establish the long connection.
2. Send any message to the bot in WeCom. The bot replies with your chat key (`single:<userid>` for a single chat, `group:<chatid>` for a group chat).
3. In the panel's **Add binding** section, enter that chat key, choose the target worktree and terminal, and save.
4. Once bound, the bot pushes a short-code table. You can now send commands from WeCom directly.

> A worktree can have multiple bindings: the selected terminal determines which shell receives the commands and where the completion summary comes from. The panel can create a background terminal for a worktree that has none.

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
| Quote routing | Send acknowledgements contain no msgid, so quoted replies are matched against a normalized fingerprint of the push body. The fingerprint index is persisted and survives worker reloads. |
| Focus injection | Orca's `terminal.sendText` only accepts terminals in the focused worktree; for cross-worktree delivery the plugin calls `terminal.focus`, waits for the target to become foreground, then injects. |
| Panel bridge | The panel is an HTML fragment injected into Orca's frame shell and talks to the worker through `orca.plugin.request` / `orca.plugin.on`. It has no network access; all networking happens in the worker. |
| Length and dedup | Injected text is truncated to 4000 characters (`sendText` limit is 4096); messages and events are deduplicated by msgid; the same worktree status is pushed at most once every 5 seconds. |

## Capabilities

Nine capabilities are requested on installation:

| Capability | Purpose |
|---|---|
| `workspace:read` | List workspaces and terminals, detect the focused one, and receive `workspace.created` events |
| `agent:read` | Receive `agent.status.changed` events (requested as a pair by the host) |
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
- Self-tests: `node tools/router.selftest.mjs` 31/31, `node tools/worker.smoke.mjs` 44/44.

## Known limitations

- Cross-worktree delivery requires switching Orca's foreground focus, which is a consequence of the host API. With "auto focus" disabled, commands to non-focused worktrees are rejected with an explicit reason.
- Headless `orca serve` has no window to focus, so only the foreground worktree can receive commands (the panel shows a warning).
- Completion summaries come from the last N lines of plain terminal text and may include TUI border characters.
- Native chat UI sessions have no injectable terminalId. The plugin provides an equivalent channel by managing a terminal-surface agent session, which does not share context with an already-open chat pane.

## Project structure

```
orca-plugin.json            plugin manifest
main.mjs                    worker: host adapter, bindings and routing, long connection,
                            TerminalSender, event pushes
lib/ws-client.mjs           zero-dependency RFC6455 WebSocket client
panel/index.html            Orca panel (HTML fragment)
tools/router.selftest.mjs   routing self-tests (31 cases)
tools/worker.smoke.mjs      end-to-end smoke tests (44 cases)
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
