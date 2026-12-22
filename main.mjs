// wecom-bridge — 企业微信智能机器人（API 长连接）× Orca worktree 双向桥
//
// 本文件的所有 Orca 侧调用均已对照 stablyai/orca 源码复核（1.4.214 源码 + 1.4.269 已安装包）。
// 已核实的事实（附来源）：
//   · worker 是 fork 出来的独立 Node 进程（ELECTRON_RUN_AS_NODE），入口为 `export default activate(orca)`，
//     可选 `export function deactivate()`。                                   —— workers/child-runtime
//   · Electron 43 → Node 24.22.1，`WebSocket` / `fetch` 是全局函数，长连接零依赖。 —— 实测 orca.exe
//   · 事件只有 5 个：workspace.created / workspace.removed / workspace.changed /
//     agent.status.changed / editor.typography.changed。                     —— shared/plugins/events
//   · agent.state ∈ working | blocked | waiting | done；mainAgent.outcome ∈
//     success | failure | cancellation | superseded | interruption | unconfirmed。
//   · 事件里的 `workspaceId` 与 `workspace.list` 的 `id` 可能不同，另给一个 `workspaceListId`，
//     但**哪个才是 workspace.list 的 id 随宿主版本不同**：1.4.x 实测 `workspaceId` 是复合 worktree id
//     （= workspace.list 的 id），`workspaceListId` 却是内部 identity 串（`identity:wt2:local:<uuid>`）；
//     更早版本反过来。绑定表一律以 workspace.list 的 id 为准 → 两个都试，谁能对上绑定/工作区列表就用谁。
//   · **terminal.sendText 只接受“当前聚焦 worktree”里的终端**，否则抛
//     `terminal is outside the active worktree`（1.4.269 仍在）。→ 跨 worktree 下行必须
//     `terminal.focus` 先把目标切到前台，再注入。terminal.read 无此限制。
//   · terminal.sendText.text 上限 4096 字符；terminal.read maxLines ≤ 2000。
//   · 面板 frame 的 CSP 为 script-src 'self' 'unsafe-inline'，内联脚本可用；connect-src 'self'
//     → 面板不能联网，长连接只能放 worker。面板 HTML 会被拼进 Orca 的 shell，因此本插件面板
//     交付的是 HTML fragment（不写 doctype/html/head/body）。
//   · 面板 ↔ worker：`orca.plugin.request(name, input)` ↔ `orca.panels.handle(name, handler)`，
//     名字无需在清单声明，仅需匹配 /^[A-Za-z0-9_.:-]{1,128}$/；默认 30s 超时。
//   · secrets.set 在 OS 密钥库不可用时直接失败（secrets.protection = 'unavailable'），
//     因此连接前先探测，不做明文降级。
//
// 企微协议侧已对照官方文档 + @wecom/aibot-node-sdk@1.0.7 源码校正（见 §协议校对）：
//   · 认证/心跳响应与回执**不带 cmd**，只有 {headers:{req_id}, errcode, errmsg}，
//     靠 req_id 前缀区分：`aibot_subscribe*` = 认证结果，`ping*` = 心跳回执，其余按自己发出的 req_id 匹配。
//   · 认证：{cmd:'aibot_subscribe', headers:{req_id}, body:{bot_id, secret}}
//   · 心跳：{cmd:'ping', headers:{req_id}}（官方 SDK 同样带 req_id）
//   · 回复：{cmd:'aibot_respond_msg', headers:{req_id: 回调req_id}, body:{msgtype:'stream', stream:{id, content, finish}}}
//   · 主动推送：{cmd:'aibot_send_msg', headers:{req_id}, body:{chatid, msgtype:'markdown', markdown:{content}}}
//     —— 单聊与群聊**都用 chatid**（单聊填 userid），没有 touser；回执**不返回 msgid**。
//   · 事件回调：body.event.eventtype（enter_chat / template_card_event / feedback_event / disconnected_event），
//     卡片按键在 body.event.event_key。
// 唯一仍未公开的结构：消息回调里的“引用”字段路径（官方文档未发布），故引用路由同时支持 msgid 与内容匹配。

import { MiniWebSocket } from './lib/ws-client.mjs';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { existsSync } from 'node:fs';
import { join as pathJoin } from 'node:path';
import { homedir as osHomedir } from 'node:os';

const execFileAsync = promisify(execFile);

/**
 * 传输层可替换，便于自测注入假实现。
 * 默认用自己的 RFC6455 客户端：Node 内置的全局 WebSocket（undici）连企微网关会直接失败
 * （non-101），而基于 node:https Upgrade 的握手能稳定拿到 101——本机实测，真实网关回帧正常。
 */
let SocketImpl = MiniWebSocket;
export function setSocketImpl(impl) { SocketImpl = impl; }

const SOCKET_OPEN = 1;
const SOCKET_CONNECTING = 0;

const K = {
  CONFIG: 'wecom.config',
  CONFIG_BACKUP: 'wecom.config.v1.bak',
  BINDINGS: 'wecom.bindings',
  CHATSTATE: 'wecom.chatState',
  OUTMSG: 'wecom.outmsg',
  SECRET: 'wecom.botSecret',           // v1.0 单 bot 旧键（迁移后不再写入，仅保留兼容读取）
  SECRET_PREFIX: 'wecom.botSecret.',   // v1.1.0+ 按 botKey 分键
};

const DEFAULT_BOT_KEY = 'default';
const TEXT_MAX = 4000;            // terminal.sendText 上限 4096，留余量
const READ_MAX = 2000;            // terminal.read maxLines 上限

const DEFAULT_CONFIG = {
  gateway: 'wss://openws.work.weixin.qq.com',
  bots: [],                       // [{key,label,botId}]，多 bot 并行；空数组 = 未配置
  activeBot: DEFAULT_BOT_KEY,     // 面板默认选中的 bot
  heartbeatMs: 30000,
  reconnectMaxMs: 60000,
  acl: [],                        // 空 = 引导模式
  push: { workspaceCreated: true, agentDone: true, agentRunning: false, source: 'chat' }, // source: chat(Chat UI 同源正文) | terminal(TUI 文本)
  replySource: 'chat',            // 兼容旧配置：与 push.source 同义，push.source 优先
  template: '🛠 {{workspace}} — {{state}}\n{{summary}}\n回复本条可直接向该会话追加指令', // 旧单模板，仅兼容用
  templates: {},                  // 状态化模板：{done,blocked,waiting,running}，缺省用 STATE_TEMPLATES
  resultLines: 40,
  stealFocus: true,               // 目标不在前台时，是否允许把 Orca 切到该 worktree 再注入
  groupMentionOnly: true,         // 群聊只处理 aibotid 属于本 bot 的消息（多 bot 同群防串线）
  pendingSelectTtlMs: 5 * 60 * 1000,
  dedupeTtlMs: 10 * 60 * 1000,
};

const STATE_LABEL = { working: '执行中', blocked: '需要授权', waiting: '等待输入', done: '已完成' };

/**
 * 状态化推送模板。企微智能机器人 markdown 支持标题/引用/代码块/颜色标签，
 * 但只用稳妥子集：标题 + 引用 + 行内代码。worktree 名必须紧跟标题，
 * 因为 OutMsgIndex.norm 取前 80 字符，引用回复定位依赖它。
 */
const STATE_TEMPLATES = {
  done: '## ✅ {{workspace}} · {{state}}\n\n{{summary}}\n\n`回复本条可继续派活 · {{workspace}}`',
  blocked: '## ⚠️ {{workspace}} · {{state}}\n\n{{summary}}\n\n`回复本条可继续派活 · {{workspace}}`',
  waiting: '## ⏳ {{workspace}} · {{state}}\n\n{{summary}}\n\n`回复本条可继续派活 · {{workspace}}`',
  running: '## 🔄 {{workspace}} · {{state}}\n\n{{summary}}\n\n`回复本条可继续派活 · {{workspace}}`',
};
// ---------------------------------------------------------------------------
// Chat UI 同源正文读取（orca CLI 旁路）
// Host API 1.10 没有任何 chat.* / message.* 能力；agent.status.changed 也无正文。
// 但 Orca 自带 `orca agent list --json` 的 lastAssistantMessage 与
// `orca agent read <orcaSessionId> --json` 的 entries 来自同一份 journal/transcript，
// 正是 Chat UI 展示的那段干净 Markdown。用 CLI 旁路读取，失败回退终端输出。
// ---------------------------------------------------------------------------

/** 可注入的 CLI runner，便于测试；签名为 (args, env) => stdout 字符串。 */
let CliRunnerImpl = null;
export function setCliRunner(fn) { CliRunnerImpl = fn; }

function defaultUserDataPath() {
  // worker env 放行 USERPROFILE / HOME，但 APPDATA 不在 allowlist 里
  const home = process.env.USERPROFILE || process.env.HOME || osHomedir();
  if (process.platform === 'win32') return pathJoin(home, 'AppData', 'Roaming', 'orca');
  if (process.platform === 'darwin') return pathJoin(home, 'Library', 'Application Support', 'orca');
  return pathJoin(process.env.XDG_CONFIG_HOME || pathJoin(home, '.config'), 'orca');
}

function defaultCliPath() {
  const home = process.env.USERPROFILE || process.env.HOME || osHomedir();
  const exe = process.platform === 'win32' ? 'orca.exe' : 'orca';
  if (process.platform === 'win32') {
    // 桌面版安装目录（实测 1.4.269）：<LOCALAPPDATA>/Programs/orca/resources/bin/orca.exe
    const local = process.env.LOCALAPPDATA || pathJoin(home, 'AppData', 'Local');
    return pathJoin(local, 'Programs', 'orca', 'resources', 'bin', exe);
  }
  // Linux/macOS：优先用 Orca 自带的 CLI shim，其次回退到 PATH 上的 orca
  const cfgHome = process.env.XDG_CONFIG_HOME || pathJoin(home, '.config');
  const shim = pathJoin(cfgHome, 'orca', 'linux-orca-cli-shim', exe);
  try { if (existsSync(shim)) return shim; } catch { /* ignore */ }
  return exe;
}

async function invokeCli(args, envOverrides = {}) {
  const cfgPath = configForCli()?.cliPath;
  const cli = cfgPath || defaultCliPath();
  const env = { ...process.env, ...envOverrides };
  if (CliRunnerImpl) return await CliRunnerImpl(args, env, cli);
  const { stdout } = await execFileAsync(cli, args, {
    env,
    timeout: 6000,
    maxBuffer: 2 * 1024 * 1024,
    windowsHide: true,
  });
  return String(stdout ?? '');
}

let _cliConfig = null;
function configForCli() { return _cliConfig; }

/**
 * 读取某 worktree 最后一条 assistant 正文（与 Chat UI 同源）。
 * @returns {{text:string, via:string}|null} 拿不到返回 null，调用方回退终端。
 */
export async function readChatUiReply({ paneKey, workspaceId, name, title, log } = {}) {
  const cfg = configForCli() ?? {};
  const userData = cfg.userDataPath || defaultUserDataPath();
  try {
    const stdout = await invokeCli(['agent', 'list', '--json'], { ORCA_USER_DATA_PATH: userData });
    const doc = JSON.parse(stdout);
    if (!doc?.ok || !Array.isArray(doc?.result?.agents)) return null;
    const agents = doc.result.agents;

    // paneKey 是事件与 CLI 之间最精确的桥（实测格式一致）；再退到 worktree 名 / 标题。
    let hit = paneKey ? agents.find((a) => a?.paneKey === paneKey) : null;
    if (!hit && name) hit = agents.find((a) => a?.workspace === name || a?.title === name);
    if (!hit && title) hit = agents.find((a) => a?.title === title || a?.workspace === title);
    if (!hit && workspaceId) hit = agents.find((a) => String(a?.worktreeId || '').includes(workspaceId));
    if (!hit) return null;

    // working/未完成时的 lastAssistantMessage 可能残缺；done 才可信。
    if (hit.state && hit.state !== 'done') return null;

    let text = typeof hit.lastAssistantMessage === 'string' ? hit.lastAssistantMessage.trim() : '';
    let via = 'list';
    if (!text && hit.orcaSessionId) {
      const raw = await invokeCli(['agent', 'read', hit.orcaSessionId, '--limit', '8', '--json'],
        { ORCA_USER_DATA_PATH: userData });
      const doc2 = JSON.parse(raw);
      if (doc2?.ok && doc2?.result && doc2.result.state !== 'working' && Array.isArray(doc2.result.entries)) {
        const last = [...doc2.result.entries].reverse().find((e) => e?.kind === 'message'
          && e?.role === 'assistant' && typeof e.text === 'string' && e.text.trim());
        if (last) { text = last.text.trim(); via = 'read'; }
      }
    }
    if (!text) return null;
    return { text: text.slice(0, 1500), via, orcaSessionId: hit.orcaSessionId || '' };
  } catch (err) {
    log?.warn?.(`Chat UI 正文读取失败，回退终端：${err?.message ?? err}`);
    return null;
  }
}

/** 把 Chat UI 正文整理成可推送的摘要（正文本身已是干净 Markdown，只做长度与空值保护）。 */
function formatChatReply(text) {
  const s = String(text ?? '').trim();
  if (!s) return '';
  return s.length > 1500 ? s.slice(0, 1500) + '\n…（内容过长已截断）' : s;
}

const groupOf = (state) => (state === 'working' ? 'running'
  : state === 'done' ? 'done'
  : state === 'waiting' ? 'waiting'
  : state === 'blocked' ? 'blocked' : 'other');

// ---------------------------------------------------------------------------
// 日志
// ---------------------------------------------------------------------------

function makeLog(orca) {
  const f = (level) => (msg) => {
    const line = `[wecom-bridge][${level}] ${msg}`;
    try { orca.log(line); } catch { /* 已卸载 */ }
  };
  return { info: f('info'), warn: f('warn'), error: f('error') };
}

// ---------------------------------------------------------------------------
// 宿主适配层
// ---------------------------------------------------------------------------

class Host {
  constructor(orca, log) {
    this.orca = orca;
    this.log = log;
    this.wsCache = { at: 0, rows: [] };
  }

  has(method) { try { return this.orca.host.has(method); } catch { return false; } }

  async call(method, params) {
    try { return await this.orca.host.call(method, params); }
    catch (err) {
      const code = err?.code ?? 'action_failed';
      this.log.error(`host.call(${method}) ${code}: ${err?.message ?? err}`);
      throw err;
    }
  }

  // 存储：worker 直接持 StorageApi
  async get(key, fallback) {
    const v = await this.orca.storage.get(key);
    return v === null || v === undefined ? fallback : v;
  }
  async set(key, value) { await this.orca.storage.set(key, value); }

  /** v1.0 单 bot 旧键；迁移后主路径走 getSecretBy(botKey)。 */
  async getSecret() { try { return await this.orca.secrets.get(K.SECRET); } catch { return null; } }
  async setSecret(v) { await this.orca.secrets.set(K.SECRET, v); }

  /** v1.1.0+：每个 bot 一个 secret 键 wecom.botSecret.<key>。 */
  async getSecretBy(botKey) {
    if (!botKey) return null;
    try { return await this.orca.secrets.get(K.SECRET_PREFIX + botKey); } catch { return null; }
  }
  async setSecretBy(botKey, v) {
    if (!botKey) return;
    await this.orca.secrets.set(K.SECRET_PREFIX + botKey, v);
  }

  /** 'os-keyring' | 'unavailable' | 'unknown'（宿主太旧没有该方法） */
  async secretsProtection() {
    if (!this.has('secrets.protection')) return 'unknown';
    try { return (await this.call('secrets.protection', {}))?.status ?? 'unknown'; }
    catch { return 'unknown'; }
  }

  async notify(title, body) {
    if (!this.has('notifications.show')) return;
    try { await this.call('notifications.show', { title, body }); } catch { /* 非致命 */ }
  }

  /**
   * 轻量列表（不带 includeStatus，避免每次刷新所有终端宿主）。
   * 缓存 8 秒，事件里查名字用。
   */
  async listWorkspaces({ status = false, fresh = false } = {}) {
    const now = Date.now();
    if (!status && !fresh && now - this.wsCache.at < 8000) return this.wsCache.rows;
    if (!this.has('workspace.list')) return [];
    const r = await this.call('workspace.list', status ? { includeStatus: true } : {});
    const rows = Array.isArray(r?.workspaces) ? r.workspaces : [];
    if (!status) this.wsCache = { at: now, rows };
    return rows;
  }

  async nameOf(workspaceId) {
    if (!workspaceId) return '';
    try {
      const rows = await this.listWorkspaces();
      return rows.find((w) => w.id === workspaceId)?.name ?? '';
    } catch { return ''; }
  }

  async readContext() {
    try { return await this.call('workspace.readContext', {}); } catch { return null; }
  }

  async activeWorkspaceId() {
    return (await this.readContext())?.workspaceId ?? null;
  }

  async listTerminals(workspaceId) {
    if (!workspaceId) return [];
    if (!this.has('terminal.list')) {
      const ctx = await this.readContext();
      return ctx?.workspaceId === workspaceId ? (ctx.terminals ?? []) : [];
    }
    try {
      const r = await this.call('terminal.list', { workspaceId });
      return r?.terminals ?? [];
    } catch (err) {
      this.log.warn(`terminal.list(${workspaceId}) 失败：${err?.code ?? err}`);
      return [];
    }
  }

  /** terminal.read 没有“必须聚焦”的限制，任何 worktree 都能读。 */
  async readTerminal(terminalId, maxLines = 40) {
    if (!terminalId || !this.has('terminal.read')) return null;
    const n = Math.max(1, Math.min(Number(maxLines) || 40, READ_MAX));
    try {
      const r = await this.call('terminal.read', { terminalId, maxLines: n });
      const lines = Array.isArray(r?.lines) ? r.lines : [];
      return { text: lines.join('\n'), truncated: !!r?.truncated };
    } catch (err) {
      this.log.warn(`terminal.read(${terminalId}) 失败：${err?.code ?? err}`);
      return null;
    }
  }

  async sendText(terminalId, text, enter = true) {
    return this.call('terminal.sendText', { terminalId, text, enter });
  }

  async focusTerminal(terminalId) {
    if (!this.has('terminal.focus')) return { focused: false };
    try { return await this.call('terminal.focus', { terminalId }) ?? { focused: false }; }
    catch (err) { this.log.warn(`terminal.focus 失败：${err?.code ?? err}`); return { focused: false }; }
  }

  /** 焦点切换是渲染进程异步完成的：轮询到 readContext 认领目标 worktree 为止。 */
  async waitForActive(workspaceId, timeoutMs = 2500) {
    if (!workspaceId) return false;
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const active = await this.activeWorkspaceId();
      if (active === workspaceId) return true;
      if (Date.now() >= deadline) return false;
      await new Promise((r) => setTimeout(r, 200));
    }
  }

  canFocus() { return this.has('terminal.focus'); }
}

// ---------------------------------------------------------------------------
// 数据表
// ---------------------------------------------------------------------------

class BindingTable {
  constructor(host) { this.host = host; this.rows = null; }
  async all() {
    if (!this.rows) {
      const v = await this.host.get(K.BINDINGS, []);
      let dirty = false;
      // 迁移：v1.0 旧绑定补 botKey=default
      this.rows = (Array.isArray(v) ? v : [])
        .filter((b) => b && b.chatKey && b.workspaceId)
        .map((b) => {
          const row = { ...b, botKey: b.botKey || DEFAULT_BOT_KEY };
          // 迁移：agent 型绑定降级为 terminal 型，保留已回填的 terminalId（不再拉起 agent 会话）
          if (row.target?.kind === 'agent') {
            row.target = { kind: 'terminal', terminalId: row.terminalId || '' };
            dirty = true;
          }
          return row;
        });
      if (dirty) await this.save();
    }
    return this.rows;
  }
  async save() { await this.host.set(K.BINDINGS, this.rows); }
  /** 短号作用域 = (botKey, chatKey) —— 不同 bot 的同名会话互不串。 */
  async byBotChat(botKey, chatKey) {
    return (await this.all()).filter((b) => b.botKey === botKey && b.chatKey === chatKey);
  }
  /** 兼容旧调用：默认 bot 的该会话（面板里仍可按 chatKey 单独查）。 */
  async byChat(chatKey, botKey = DEFAULT_BOT_KEY) { return this.byBotChat(botKey, chatKey); }
  async byWorkspace(workspaceId) { return (await this.all()).filter((b) => b.workspaceId === workspaceId); }

  async add({ botKey = DEFAULT_BOT_KEY, chatKey, workspaceId, workspaceName, terminalId, createdBy, target }) {
    const list = await this.all();
    if (list.some((b) => b.botKey === botKey && b.chatKey === chatKey && b.workspaceId === workspaceId)) return false;
    list.push({
      botKey,
      chatKey,
      workspaceId,
      workspaceName: workspaceName || workspaceId,
      shortCode: nextShortCode(list, botKey, chatKey),
      // target 统一描述落点：terminal 型
      target: target || { kind: 'terminal', terminalId: terminalId || '' },
      terminalId: terminalId || '',   // 冗余字段，向后兼容
      createdAt: Date.now(),
      createdBy: createdBy || '',
    });
    await this.save();
    return true;
  }

  async remove(botKey, chatKey, workspaceId) {
    const list = await this.all();
    const kept = list.filter((b) => !(b.botKey === botKey && b.chatKey === chatKey && b.workspaceId === workspaceId));
    if (kept.length === list.length) return false;
    renumber(kept, botKey, chatKey);
    this.rows = kept;
    await this.save();
    return true;
  }

  async setTerminal(botKey, chatKey, workspaceId, terminalId) {
    const list = await this.all();
    const b = list.find((x) => x.botKey === botKey && x.chatKey === chatKey && x.workspaceId === workspaceId);
    if (!b) return false;
    b.terminalId = terminalId;
    if (b.target?.kind === 'terminal') b.target.terminalId = terminalId;
    await this.save();
    return true;
  }

  /** 终端被关掉/改名后，把失效的 terminalId 换成现有第一个。 */
  async syncTerminals(workspaceId, terminals) {
    const list = await this.all();
    let dirty = false;
    const ids = terminals.map((t) => t.id);
    for (const b of list) {
      if (b.workspaceId !== workspaceId) continue;
      if (b.terminalId && !ids.includes(b.terminalId)) { b.terminalId = ids[0] ?? ''; dirty = true; }
      else if (!b.terminalId && ids[0]) { b.terminalId = ids[0]; dirty = true; }
      if (dirty && b.target?.kind === 'terminal') b.target.terminalId = b.terminalId;
    }
    if (dirty) await this.save();
  }

  /** 事件里只给了 worktree 名字时（极少见）按名字兜底。 */
  async view() { return (await this.all()).slice(); }
}

const nextShortCode = (list, botKey, chatKey) => {
  const used = new Set(list.filter((b) => b.botKey === botKey && b.chatKey === chatKey).map((b) => b.shortCode));
  let n = 1;
  while (used.has(n)) n++;
  return n;
};
const renumber = (list, botKey, chatKey) => {
  let n = 1;
  for (const b of list.filter((x) => x.botKey === botKey && x.chatKey === chatKey)) b.shortCode = n++;
};

class ChatState {
  constructor(host) { this.host = host; this.map = null; }
  async all() { if (!this.map) this.map = await this.host.get(K.CHATSTATE, {}) ?? {}; return this.map; }
  async save() { await this.host.set(K.CHATSTATE, this.map); }
  /** 键为 botKey|chatKey，跨 bot 的同名会话状态互不干扰。 */
  static keyOf(botKey, chatKey) { return `${botKey || DEFAULT_BOT_KEY}|${chatKey}`; }
  async get(chatKey, botKey = DEFAULT_BOT_KEY) { return (await this.all())[ChatState.keyOf(botKey, chatKey)] ?? {}; }
  async set(chatKey, patch, botKey = DEFAULT_BOT_KEY) {
    const map = await this.all();
    const k = ChatState.keyOf(botKey, chatKey);
    map[k] = { ...(map[k] ?? {}), ...patch };
    await this.save();
  }
  async setActive(chatKey, workspaceId, botKey = DEFAULT_BOT_KEY) {
    await this.set(chatKey, { activeWorkspaceId: workspaceId, activeAt: Date.now() }, botKey);
  }
}

/**
 * 上行消息索引，供“引用回复”反查 worktree。
 *
 * 重要修正：官方协议里 `aibot_send_msg` 的回执只有 errcode/errmsg，**没有 msgid**，
 * 所以无法像设计稿那样靠 msgid 反查。改为双路：
 *   ① 若回调的引用结构体真的带了 msgid（历史版本/未来支持），仍按 msgid 反查；
 *   ② 否则按**内容匹配**：每次推送记下正文指纹，用户引用时拿被引用内容去比对。
 */
class OutMsgIndex {
  constructor(host) { this.host = host; this.recent = []; this.disk = null; }

  static norm(s) {
    return String(s ?? '').replace(/\s+/g, ' ').trim().slice(0, 80);
  }

  record({ text, workspaceId, botKey = DEFAULT_BOT_KEY, chatKey = '' }) {
    if (!text || !workspaceId) return;
    const norm = OutMsgIndex.norm(text);
    if (!norm) return;
    const scope = botKey || DEFAULT_BOT_KEY;
    this.recent.unshift({ norm, workspaceId, botKey: scope, chatKey, ts: Date.now() });
    while (this.recent.length > 100) this.recent.pop();
    // 指纹持久化：真机实测发现 worker 重载会清空内存表，导致紧随其后的引用回复跌回活跃指针
    this.load().then((disk) => {
      const norms = disk.filter((e) => e.norm).concat([{ norm, workspaceId, botKey: scope, chatKey, ts: Date.now() }]).slice(-100);
      const next = disk.filter((e) => !e.norm).concat(norms);
      this.host.set(K.OUTMSG, next).catch(() => {});
    }).catch(() => {});
  }

  async load() {
    if (!this.disk) {
      const v = await this.host.get(K.OUTMSG, []);
      this.disk = Array.isArray(v) ? v : [];
    }
    return this.disk;
  }

  /** 某些部署若在回执/回调里给出 msgid，仍登记一份。 */
  async put(msgid, workspaceId, botKey = DEFAULT_BOT_KEY) {
    if (!msgid || !workspaceId) return;
    const disk = await this.load();
    disk.push({ msgid, workspaceId, botKey, ts: Date.now() });
    while (disk.length > 50) disk.shift();
    await this.host.set(K.OUTMSG, disk);
  }

  /** 引用解析：按 botKey 作用域过滤，避免跨 bot 指纹串线。 */
  async resolve({ msgid, text, botKey = DEFAULT_BOT_KEY } = {}) {
    const scope = botKey || DEFAULT_BOT_KEY;
    const inScope = (e) => !e.botKey || e.botKey === scope;   // 旧记录无 botKey 视为 default
    if (msgid) {
      const disk = await this.load();
      for (let i = disk.length - 1; i >= 0; i--) if (inScope(disk[i]) && disk[i].msgid === msgid) return disk[i].workspaceId;
    }
    const q = OutMsgIndex.norm(text);
    if (q.length >= 6) {
      const disk = await this.load();
      const persisted = disk.filter((e) => e.norm && inScope(e)).reverse(); // 旧的在前面，倒转成最新优先
      for (const r of [...this.recent.filter(inScope), ...persisted]) {
        if (r.norm === q || r.norm.includes(q) || q.includes(r.norm)) return r.workspaceId;
      }
    }
    return null;
  }
}

class Deduper {
  constructor(ttlMs) { this.ttl = ttlMs; this.map = new Map(); }
  /** 加 botKey 前缀：两个 bot 收到同一 msgid 不会被互相吞掉。 */
  seenOnce(msgid, botKey = DEFAULT_BOT_KEY) {
    if (!msgid) return true;
    const key = `${botKey || DEFAULT_BOT_KEY}|${msgid}`;
    const now = Date.now();
    for (const [k, t] of this.map) if (now - t > this.ttl) this.map.delete(k);
    if (this.map.has(key)) return false;
    this.map.set(key, now);
    return true;
  }
}

// ---------------------------------------------------------------------------
// 文本解析与路由（design.md §5.2.1）
// ---------------------------------------------------------------------------

/** 去掉群聊里 @机器人 的前缀（名字不可预知，按“@非空白”整体剥离）。 */
export function stripMentions(text) {
  let s = String(text ?? '');
  for (let i = 0; i < 3; i++) {
    const next = s.replace(/^\s*@[^\s@]{1,64}\s*/, '');
    if (next === s) break;
    s = next;
  }
  return s;
}

export function parseTarget(text) {
  const s = stripMentions(text);
  const m = /^\s*(?:\[(.+?)\]|#(\d+))\s*([\s\S]*)$/.exec(s);
  if (!m) return { text: s };
  return { name: m[1], shortCode: m[2] ? Number(m[2]) : undefined, text: m[3] };
}

export function resolveRoute({ bindings, chatState, parsed, quotedWorkspaceId }) {
  if (!bindings || bindings.length === 0) return { none: true };
  if (bindings.length === 1) return { binding: bindings[0], text: parsed.text, via: 'single' };

  const { name, shortCode, text } = parsed;
  if (shortCode !== undefined) {
    const hit = bindings.find((b) => b.shortCode === shortCode);
    return hit ? { binding: hit, text, via: 'shortcode' } : { ambiguous: bindings };
  }
  if (name) {
    const hit = bindings.find((b) => b.workspaceName === name || b.workspaceId === name);
    return hit ? { binding: hit, text, via: 'prefix' } : { ambiguous: bindings };
  }
  if (quotedWorkspaceId) {
    const hit = bindings.find((b) => b.workspaceId === quotedWorkspaceId);
    if (hit) return { binding: hit, text, via: 'quote' };
  }
  if (chatState?.activeWorkspaceId) {
    const hit = bindings.find((b) => b.workspaceId === chatState.activeWorkspaceId);
    if (hit) return { binding: hit, text, via: 'active' };
  }
  return { ambiguous: bindings };
}

export function clampText(text, max = TEXT_MAX) {
  const s = String(text ?? '');
  if (s.length <= max) return { text: s, truncated: false };
  return { text: s.slice(0, max), truncated: true };
}

/**
 * 终端输出清洗：把 Claude Code / agent 的原始 TUI 输出整理成适合企微阅读的纯文本。
 * 处理项：CSI/OSC 转义序列、\r 覆盖行（进度条反复重绘）、其它控制字符、
 * 纯 spinner 行、空行折叠。保留有效结果行，不改写语义。
 */
export function cleanTerminalOutput(text, maxChars = 1500) {
  let s = String(text ?? '');
  // OSC 序列（超链接/标题）：ESC ] ... BEL 或 ESC \
  s = s.replace(/\u001b\][^\u0007\u001b]*(?:\u0007|\u001b\\)/g, '');
  // CSI 序列（颜色/光标/擦除）：ESC [ ... 终结符
  s = s.replace(/\u001b\[[0-?]*[ -/]*[@-~]/g, '');
  // 其它 ESC 双字符序列
  s = s.replace(/\u001b[@-_]/g, '');
  // \r 覆盖：同一物理行只保留最后一次写入的内容（进度条重绘的最后态）
  s = s.split('\n').map((line) => {
    const parts = line.split('\r');
    return parts[parts.length - 1];
  }).join('\n');
  // 剩余控制字符（保留 \t 与 \n）
  s = s.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '');
  // 逐行清理：去行尾空白；丢弃纯 spinner/进度条行与空行
  const lines = [];
  for (const raw of s.split('\n')) {
    const line = raw.replace(/[ \t]+$/, '');
    if (!line.trim()) continue;
    if (/^[\s⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏▋▌▍▎▏█░▒▓=─]+$/.test(line)) continue;
    lines.push(line);
  }
  s = lines.join('\n');
  // 尾部截取：保留最新结果，加省略标记
  if (s.length > maxChars) s = '…\n' + s.slice(-maxChars);
  return s.trim();
}

/**
 * 把清洗后的终端文本整理成适合企微阅读的摘要：
 * - 丢掉 Claude Code / Orca 的 TUI 状态行（思考耗时、Stop hook、权限提示、裸提示符等）
 * - 统一项目符号；把 ● 段落标题转成加粗小标题
 * - 限制行数与字符数，避免 40 行终端原文直接糊在企微里
 */
const SUMMARY_NOISE = [
  /^Thought for \d+/i,                 // Thought for 1s, ran 1 shell command
  /^Baked for \d+/i,                   // Baked for 4s · done 7:09 PM
  /^Sweeping\.\.\./i,                  // Sweeping... (running Stop hook · …)
  /^[※✻]/,                            // 状态符号行
  /^❯\s/,                             // 用户 prompt 回显
  /^›[\s›▸]*/,                         // 交互提示符 / 权限提示
  /\(running Stop hook/,               // Stop hook 进度
  /^\s*\d+ tokens?\b/i,                // token 统计
  /^\s*[-─=]{3,}$/,                    // 纯分隔线
];

function normalizeSummaryLine(raw) {
  let line = raw.replace(/^[ \t]+/, '').replace(/[ \t]+$/, '');
  if (!line) return '';
  if (SUMMARY_NOISE.some((re) => re.test(line))) return '';
  // Claude Code 的 ● 用作段落标题，加粗后层级更清楚；• 统一成 markdown 列表
  if (/^●\s+/.test(line)) return `**${line.replace(/^●\s+/, '')}**`;
  if (/^[•▪◦]\s+/.test(line)) return `- ${line.replace(/^[•▪◦]\s+/, '')}`;
  return line;
}

export function formatTerminalSummary(text, maxChars = 1500, maxLines = 24) {
  const cleaned = cleanTerminalOutput(text, Math.max(maxChars * 3, 3000));
  const lines = cleaned.split('\n').map(normalizeSummaryLine).filter(Boolean);
  let out = lines.slice(-maxLines).join('\n');
  if (out.length > maxChars) out = '…\n' + out.slice(-maxChars);
  return out.trim();
}

/** 面板请求的返回值必须是纯 JSON：剥掉 undefined / NaN / 函数，避免宿主报 non-JSON value。 */
function jsonSafe(value) {
  try { return JSON.parse(JSON.stringify(value ?? null)); } catch { return null; }
}

const describeError = (err) => {
  const code = err?.code ?? 'action_failed';
  const msg = String(err?.message ?? err ?? '');
  if (code === 'capability_denied') return `缺少宿主权限（${msg || 'capability denied'}）`;
  if (msg.includes('outside the active worktree')) return '目标终端不在当前聚焦的 worktree';
  if (msg.includes('no active worktree')) return 'Orca 当前没有活跃 worktree';
  return `${code}: ${msg}`;
};

// ---------------------------------------------------------------------------
// 企微长连接
// ---------------------------------------------------------------------------

class WeComConn {
  constructor({ config, botKey = DEFAULT_BOT_KEY, label = '', secret, onCallback, log, onStatus }) {
    this.cfg = config;                 // 已是把该 bot 的 botId 合并进去的“per-bot config”
    this.botKey = botKey;
    this.label = label || botKey;
    this.secret = secret;
    this.onCallback = onCallback;
    this.log = log;
    this.onStatus = onStatus ?? (() => {});
    this.status = 'DISCONNECTED';
    this.statusDetail = '';
    this.connectedAt = 0;
    this.lastConnectedAt = 0;
    this.ws = null;
    this.seq = 0;
    this.hb = null;
    this.hbMiss = 0;
    this.backoff = 1000;
    this.retry = null;
    this.stopped = true;
    this.pending = new Map();
  }

  setSecret(s) { this.secret = s; }

  start() {
    this.stopped = false;
    if (!this.cfg.botId || !this.secret) { this.#status('UNCONFIGURED', '缺少 BotID 或 Secret'); return; }
    this.#status('CONNECTING');
    this.#connect();
  }

  stop() {
    this.stopped = true;
    clearInterval(this.hb);
    clearTimeout(this.retry);
    this.hb = null;
    try { this.ws?.close(1000, 'stopped'); } catch { /* ignore */ }
    this.ws = null;
    this.#status('DISCONNECTED');
  }

  #status(s, d = '') {
    this.status = s;
    this.statusDetail = d;
    if (s === 'CONNECTED') {
      this.connectedAt = Date.now();
    } else if (s !== 'CONNECTING' && this.connectedAt) {
      // 掉线时把建连时间归档，避免面板显示一个假的在线时长
      this.lastConnectedAt = this.connectedAt;
      this.connectedAt = 0;
    }
    this.onStatus(s, d);
  }

  #connect() {
    if (this.stopped) return;
    let ws;
    try { ws = new SocketImpl(this.cfg.gateway); }
    catch (err) { this.#retry(err); return; }
    this.ws = ws;

    ws.onopen = () => {
      this.hbMiss = 0;
      // req_id 前缀必须是 aibot_subscribe：服务端回执不带 cmd，只能靠前缀识别认证结果
      this.#send({
        cmd: 'aibot_subscribe',
        headers: { req_id: this.#reqId('aibot_subscribe') },
        body: { bot_id: this.cfg.botId, secret: this.secret },
      });
    };

    ws.onmessage = (ev) => {
      let f;
      try { f = JSON.parse(typeof ev.data === 'string' ? ev.data : String(ev.data)); } catch { return; }
      try { this.#frame(f); } catch (err) { this.log.error(`帧处理失败：${err?.message ?? err}`); }
    };

    ws.onerror = () => { /* onclose 里统一处理 */ };

    ws.onclose = (ev) => {
      clearInterval(this.hb);
      this.hb = null;
      if (this.stopped) return;
      this.#status('RECONNECTING', `closed code=${ev?.code ?? '?'}`);
      this.#retry(new Error(`code=${ev?.code ?? '?'}`));
    };
  }

  #frame(f) {
    const cmd = f?.cmd;
    const reqId = f?.headers?.req_id ?? '';
    const { body, errcode, errmsg } = f ?? {};

    // 1) 业务回调（服务端推送）——来源 bot 由连接层注入，路由不需要从消息体猜
    if (cmd === 'aibot_msg_callback') {
      Promise.resolve(this.onCallback('message', body, f.headers ?? {}, this.botKey)).catch((e) => this.log.error(String(e)));
      return;
    }
    if (cmd === 'aibot_event_callback') {
      Promise.resolve(this.onCallback('event', body, f.headers ?? {}, this.botKey)).catch((e) => this.log.error(String(e)));
      return;
    }
    if (cmd === 'pong') { this.hbMiss = 0; return; }
    if (cmd === 'ping') { this.#send({ cmd: 'pong', headers: { req_id: this.#reqId('pong') } }); return; }

    // 2) 无 cmd 的帧（官方 SDK 明确：认证/心跳响应与回执都不带 cmd，靠 req_id 前缀区分）
    if (!cmd) {
      if (reqId.startsWith('aibot_subscribe')) { this.#authResult(errcode, errmsg); return; }
      if (reqId.startsWith('ping')) { this.hbMiss = 0; return; }
      if (reqId && this.pending.has(reqId)) {
        const done = this.pending.get(reqId);
        this.pending.delete(reqId);
        done({ errcode, errmsg, body, ok: (errcode ?? 0) === 0 });
        return;
      }
      this.log.warn(`收到未知无 cmd 帧，忽略：req_id=${reqId}`);
      return;
    }

    // 3) 兼容：个别部署会在订阅响应里带上 cmd
    if (cmd === 'aibot_subscribe') { this.#authResult(errcode, errmsg); return; }
    if (reqId && this.pending.has(reqId)) {
      const done = this.pending.get(reqId);
      this.pending.delete(reqId);
      done({ errcode, errmsg, body, ok: (errcode ?? 0) === 0 });
    }
  }

  #authResult(errcode, errmsg) {
    if ((errcode ?? 0) === 0) {
      this.backoff = 1000;
      this.hbMiss = 0;
      this.#status('CONNECTED');
      this.log.info(`[bot:${this.label}] 已连上企微长连接网关 · botId=${this.cfg.botId.slice(0, 8)}… · 心跳 ${this.cfg.heartbeatMs}ms`);
      this.#heartbeat();
      return;
    }
    this.#status('AUTH_FAILED', `${errcode} ${errmsg ?? ''}`.trim());
    this.log.error(`[bot:${this.label}] aibot_subscribe 失败：${errcode} ${errmsg ?? ''}`);
    this.stop();
  }

  #heartbeat() {
    clearInterval(this.hb);
    this.hb = setInterval(() => {
      if (this.ws?.readyState !== SOCKET_OPEN) return;
      if (this.hbMiss >= 3) {
        this.log.warn('连续 3 次心跳无响应，强制重连');
        try { this.ws.close(4000, 'hb-timeout'); } catch { /* ignore */ }
        return;
      }
      // 官方 SDK 的心跳带 req_id，且响应按 `ping` 前缀识别
      this.#send({ cmd: 'ping', headers: { req_id: this.#reqId('ping') } });
      this.hbMiss++;
    }, this.cfg.heartbeatMs);
  }

  #retry(err) {
    if (this.stopped) return;
    const wait = this.backoff;
    this.log.warn(`将在 ${wait}ms 后重连（${err?.message ?? err}）`);
    clearTimeout(this.retry);
    this.retry = setTimeout(() => {
      this.backoff = Math.min(this.backoff * 2, this.cfg.reconnectMaxMs);
      this.#connect();
    }, wait);
  }

  #reqId(prefix = 'wecom-bridge') { return `${prefix}-${Date.now()}-${++this.seq}`; }

  #send(obj) {
    if (this.ws?.readyState !== SOCKET_OPEN) return false;
    try { this.ws.send(JSON.stringify(obj)); return true; } catch { return false; }
  }

  #request(cmd, body, reqId) {
    const id = reqId ?? this.#reqId();
    return new Promise((resolve) => {
      this.pending.set(id, resolve);
      if (!this.#send({ cmd, headers: { req_id: id }, body })) {
        this.pending.delete(id);
        resolve({ ok: false, errcode: -1, errmsg: 'socket not open' });
        return;
      }
      setTimeout(() => {
        if (this.pending.has(id)) { this.pending.delete(id); resolve({ ok: false, errcode: -2, errmsg: 'timeout' }); }
      }, 10000);
    });
  }

  /**
   * 回应用户这次消息：官方协议是流式回复体
   * `{ msgtype:'stream', stream:{ id, content, finish } }`，req_id 透传回调帧。
   */
  respond(reqId, content) {
    if (!reqId) return Promise.resolve({ ok: false, errcode: -3 });
    const { text } = clampText(content, 4000);
    return this.#request('aibot_respond_msg', {
      msgtype: 'stream',
      stream: { id: `stream-${reqId}`, content: text, finish: true },
    }, reqId);
  }

  /**
   * 主动推送：单聊与群聊统一用 body.chatid（单聊填 userid），消息体为 markdown。
   * 官方回执只有 errcode/errmsg，**不返回 msgid**，所以引用路由改按内容匹配（见 OutMsgIndex）。
   */
  async send(chatKey, content) {
    const [, id] = String(chatKey).split(':');
    if (!id) return { ok: false, errcode: -4, reason: 'bad chatKey' };
    const { text } = clampText(content, 4000);
    const resp = await this.#request('aibot_send_msg', {
      chatid: id,
      msgtype: 'markdown',
      markdown: { content: text },
    });
    return { ok: resp?.ok !== false, errcode: resp?.errcode, text };
  }

  /** 进入会话欢迎语：必须用该事件帧的 req_id，且 5 秒内发出。 */
  respondWelcome(reqId, content) {
    if (!reqId) return Promise.resolve({ ok: false, errcode: -3 });
    const { text } = clampText(content, 1000);
    return this.#request('aibot_respond_welcome_msg', {
      msgtype: 'text',
      text: { content: text },
    }, reqId);
  }
}

/**
 * 连接池：一个 bot 一条长连接，互不干扰。
 * 每个 WeComConn 拿到的是「per-bot config」——全局配置浅拷贝后只覆盖 botId，
 * 因此心跳/网关/截断等全局参数仍由 config 统一控制。
 */
export class ConnPool {
  constructor({ config, host, log, onCallback, onStatus }) {
    this.cfg = config;
    this.host = host;
    this.log = log;
    this.onCallback = onCallback;
    this.onStatus = onStatus ?? (() => {});
    this.conns = new Map();
  }

  /** 按当前 config.bots 增删 / 更新连接实例；secret 从各 bot 的分键读取。 */
  async sync({ start = false } = {}) {
    const bots = Array.isArray(this.cfg.bots) ? this.cfg.bots : [];
    const keys = new Set(bots.map((b) => b.key).filter(Boolean));
    // 移除已删除的 bot
    for (const [key, conn] of this.conns) {
      if (!keys.has(key)) { conn.stop(); this.conns.delete(key); }
    }
    for (const bot of bots) {
      if (!bot.key) continue;
      const perBot = { ...this.cfg, botId: bot.botId || '' };
      let conn = this.conns.get(bot.key);
      if (!conn) {
        const secret = (await this.host.getSecretBy(bot.key).catch(() => null)) ?? '';
        conn = new WeComConn({
          config: perBot,
          botKey: bot.key,
          label: bot.label || bot.key,
          secret,
          log: this.log,
          onCallback: this.onCallback,
          onStatus: (s, d) => this.onStatus(bot.key, s, d),
        });
        this.conns.set(bot.key, conn);
        if (start) conn.start();
      } else {
        // 运行中更新 botId / secret：不重建连接，交给用户手动 reconnect
        conn.cfg = perBot;
        conn.label = bot.label || bot.key;
      }
    }
    return this.conns;
  }

  get(botKey) { return this.conns.get(botKey ?? this.cfg.activeBot) ?? null; }
  all() { return [...this.conns.values()]; }

  /** 状态快照，供 bridge.state 逐 bot 渲染。 */
  statuses() {
    return this.all().map((c) => ({
      key: c.botKey,
      label: c.label,
      botId: c.cfg.botId || '',
      status: c.status,
      statusDetail: c.statusDetail,
      connectedAt: c.connectedAt || 0,
      lastConnectedAt: c.lastConnectedAt || 0,
    }));
  }

  aggregateStatus() {
    const rows = this.all();
    if (!rows.length) return 'UNCONFIGURED';
    if (rows.some((c) => c.status === 'CONNECTED')) return 'CONNECTED';
    if (rows.some((c) => c.status === 'CONNECTING' || c.status === 'RECONNECTING')) return 'CONNECTING';
    if (rows.every((c) => c.status === 'AUTH_FAILED')) return 'AUTH_FAILED';
    return rows[0].status;
  }

  async start(botKey) {
    await this.sync();
    if (botKey) { const c = this.get(botKey); if (c) c.start(); return; }
    for (const c of this.conns.values()) c.start();
  }

  stop(botKey) {
    if (botKey) { this.get(botKey)?.stop(); return; }
    for (const c of this.conns.values()) c.stop();
  }

  async setSecret(botKey, secret) {
    let conn = this.conns.get(botKey);
    if (!conn) { await this.sync(); conn = this.conns.get(botKey); }
    if (conn) { conn.setSecret(secret); return; }
    // 尚未存在于连接池（比如刚保存配置还没 sync）：先建出来
    const bot = (this.cfg.bots ?? []).find((b) => b.key === botKey);
    if (!bot) return;
    conn = new WeComConn({
      config: { ...this.cfg, botId: bot.botId || '' },
      botKey, label: bot.label || botKey, secret,
      log: this.log, onCallback: this.onCallback,
      onStatus: (s, d) => this.onStatus(botKey, s, d),
    });
    this.conns.set(botKey, conn);
  }

  respond(botKey, reqId, content) {
    const c = this.get(botKey);
    return c ? c.respond(reqId, content) : Promise.resolve({ ok: false, errcode: -5, reason: 'unknown bot' });
  }
  respondWelcome(botKey, reqId, content) {
    const c = this.get(botKey);
    return c ? c.respondWelcome(reqId, content) : Promise.resolve({ ok: false, errcode: -5 });
  }
  send(botKey, chatKey, content) {
    const c = this.get(botKey);
    return c ? c.send(chatKey, content) : Promise.resolve({ ok: false, errcode: -5, reason: 'unknown bot' });
  }
}

// ---------------------------------------------------------------------------
// 下行注入（处理 terminal.sendText 的“仅当前聚焦 worktree”限制）
// ---------------------------------------------------------------------------

class TerminalSender {
  constructor({ host, config, log }) { this.host = host; this.cfg = config; this.log = log; }

  /**
   * @returns {{ok:boolean, via?:'direct'|'focus', focused?:boolean, truncated?:boolean, code?:string, error?:string}}
   */
  async send({ workspaceId, terminalId, text }) {
    if (!terminalId) return { ok: false, code: 'no_terminal', error: '该绑定没有可用终端' };
    const { text: body, truncated } = clampText(text);
    if (!body.trim()) return { ok: false, code: 'empty', error: '消息为空' };

    const active = await this.host.activeWorkspaceId();
    const outside = !!active && !!workspaceId && active !== workspaceId;

    if (!outside) {
      try {
        await this.host.sendText(terminalId, body);
        return { ok: true, via: 'direct', truncated };
      } catch (err) {
        // 焦点可能刚变；只有在允许切焦点时才继续尝试
        if (!this.cfg.stealFocus) return { ok: false, code: err?.code, error: describeError(err), truncated };
      }
    } else if (!this.cfg.stealFocus) {
      return {
        ok: false, code: 'not_focused', truncated,
        error: '目标 worktree 不在前台。请先在 Orca 切到该 worktree，或在面板打开“允许自动切焦点”。',
      };
    }

    if (!this.host.canFocus()) {
      return { ok: false, code: 'no_focus', truncated, error: '当前 Orca 宿主不支持 terminal.focus（可能是无头模式）' };
    }

    const f = await this.host.focusTerminal(terminalId);
    const active2 = await this.host.waitForActive(workspaceId, 2500);
    if (!active2) this.log.warn(`聚焦 ${workspaceId} 超时，仍尝试注入`);
    try {
      await this.host.sendText(terminalId, body);
      return { ok: true, via: 'focus', focused: f?.focused !== false, truncated };
    } catch (err) {
      return { ok: false, code: err?.code, error: describeError(err), truncated };
    }
  }
}

// ---------------------------------------------------------------------------
// Agent 型绑定：代管一个 terminal-surface 的 agent 会话
// ---------------------------------------------------------------------------

/** 1.4.269 RESUMABLE_TUI_AGENTS 的子集（面板下拉用；launch 接受更多，这里只列常见的可恢复 agent）。 */
export const RESUMABLE_AGENTS = [
  'claude', 'codebuddy', 'codex', 'qoder', 'qoder-cn', 'qwen-code',
  'gemini', 'antigravity', 'opencode', 'opencode2', 'pi', 'mimo-code', 'droid',
];

// ---------------------------------------------------------------------------
// 消息路由
// ---------------------------------------------------------------------------

class MsgRouter {
  constructor({ host, config, tables, pool, sender, log }) {
    this.host = host;
    this.cfg = config;
    this.tables = tables;
    this.pool = pool;
    this.sender = sender;
    this.log = log;
    this.dedup = new Deduper(config.dedupeTtlMs);
  }

  chatKeyOf(body) {
    if (!body) return null;
    if (body.chattype === 'group' || body.chatid) {
      return body.chatid ? `group:${body.chatid}` : null;
    }
    const uid = body.from?.userid ?? body.userid;
    return uid ? `single:${uid}` : null;
  }

  allowed(body) {
    const uid = body?.from?.userid ?? body?.userid;
    if (!uid) return false;
    return this.cfg.acl.length === 0 || this.cfg.acl.includes(uid);
  }

  async onMessage(body, headers, botKey = DEFAULT_BOT_KEY) {
    const chatKey = this.chatKeyOf(body);
    if (!this.dedup.seenOnce(body?.msgid, botKey)) return;
    if (!chatKey) { this.log.warn('无法识别会话（缺 chatid / userid），忽略'); return; }
    const bot = this.cfg.bots?.find((b) => b.key === botKey);
    const label = bot?.label || botKey;
    // 群聊防串线：只处理归属本 bot 的消息。企微服务端本身按 @ 分发，这里再做一道
    // 防御性校验——多 bot 同群时，即便回调异常串到别的连接也不会误投。
    // aibotid 缺失时不拦截（兼容异常帧/旧版），botId 未配置时也不拦截。
    if (chatKey.startsWith('group:') && this.cfg.groupMentionOnly !== false) {
      const expected = String(bot?.botId || '').trim();
      const actual = String(body?.aibotid || '').trim();
      if (expected && actual && expected !== actual) {
        this.log.info(`[bot:${label}] 群消息归属其他 bot（aibotid=${actual.slice(0, 8)}…），忽略`);
        return;
      }
    }
    // 实测排障用：只记会话标识与形态，不记正文，避免敏感内容进日志
    const q = body?.quote ?? body?.reference ?? body?.quoted ?? body?.reply;
    this.log.info(`[bot:${label}] 收到消息 ${chatKey} · msgid=${body?.msgid ?? '-'}${q ? ' · 带引用' : ''}`);

    if (!this.allowed(body)) {
      await this.pool.respond(botKey, headers.req_id, '未授权用户。请联系机器人管理员把你加入白名单。');
      return;
    }
    if (body?.msgtype && body.msgtype !== 'text') {
      await this.pool.respond(botKey, headers.req_id, '该消息类型暂不支持，请发送文本。');
      return;
    }
    await this.dispatch({ botKey, chatKey, rawText: body?.text?.content ?? '', reqId: headers.req_id, rawBody: body });
  }

  /** 多 bot 时：未绑定会话先让用户选择要绑到哪个 bot；单 bot 时沿用老引导。 */
  async unboundHint(botKey, chatKey, reqId) {
    const bots = (this.cfg.bots ?? []).filter((b) => b.botId);
    if (bots.length <= 1) {
      await this.pool.respond(botKey, reqId, `该会话（${chatKey}）尚未绑定 worktree。请在 Orca 面板 WeCom Bridge 中添加绑定。`);
      return;
    }
    const lines = bots.map((b, i) => `${i + 1}. ${b.label || b.key}`).join('\n');
    await this.pool.respond(botKey, reqId,
      `该会话（${chatKey}）尚未绑定 worktree。本机器人收到的是「${bots.find((b) => b.key === botKey)?.label || botKey}」。\n` +
      `请在 Orca 面板 WeCom Bridge 中添加绑定，并选择目标机器人：\n${lines}\n` +
      `也可以在面板里为某个机器人直接新增绑定。`);
  }

  async dispatch({ botKey = DEFAULT_BOT_KEY, chatKey, rawText, reqId, rawBody } = {}) {
    const { bindings, chatState, outMsg } = this.tables;
    const list = await bindings.byBotChat(botKey, chatKey);
    const state = await chatState.get(chatKey, botKey);

    // 歧义选择中的编号回复
    const pending = state.pendingSelection;
    if (pending && Date.now() < pending.expiresAt) {
      const m = /^\s*(\d{1,2})\s*$/.exec(rawText);
      if (m) {
        const pick = pending.candidates[Number(m[1]) - 1];
        await chatState.set(chatKey, { pendingSelection: null }, botKey);
        if (pick) {
          await chatState.setActive(chatKey, pick.workspaceId, botKey);
          await this.pool.respond(botKey, reqId, `已切换到 [${pick.workspaceName}]，请继续发送指令。`);
        } else {
          await this.pool.respond(botKey, reqId, '编号超出范围，请重新发送指令。');
        }
        return;
      }
    }

    const parsed = parseTarget(rawText);
    if (!parsed.text.trim()) {
      await this.pool.respond(botKey, reqId, '指令为空。例：#1 跑一下单测；或直接回复某条结果卡片继续追问。');
      return;
    }

    const quoted = rawBody ? await this.#quoted(outMsg, rawBody, botKey) : null;
    const qraw = rawBody?.quote ?? rawBody?.reference ?? rawBody?.quoted ?? rawBody?.reply;
    if (qraw && !quoted) {
      this.log.warn(`引用未能解析为 worktree：${JSON.stringify(qraw).slice(0, 500)}`);
    }
    const route = resolveRoute({ bindings: list, chatState: state, parsed, quotedWorkspaceId: quoted });

    if (route.none) {
      await this.unboundHint(botKey, chatKey, reqId);
      return;
    }
    if (route.ambiguous) {
      await chatState.set(chatKey, {
        pendingSelection: { candidates: route.ambiguous, expiresAt: Date.now() + this.cfg.pendingSelectTtlMs },
      }, botKey);
      await this.pool.send(botKey, chatKey, selectionText(route.ambiguous));
      return;
    }

    const { binding, text, via } = route;

    const terminalId = binding.terminalId;
    const r = await this.sender.send({ workspaceId: binding.workspaceId, terminalId, text });
    if (!r.ok) {
      await this.pool.respond(botKey, reqId, `[${binding.workspaceName}] 投递失败：${r.error ?? r.code}`);
      if (r.code === 'not_focused' || r.code === 'action_failed') {
        this.log.warn(`dispatch 失败 ${binding.workspaceName}: ${r.error}`);
      }
      return;
    }

    await chatState.setActive(chatKey, binding.workspaceId, botKey);
    this.log.info(`dispatch via=${via}${r.via === 'focus' ? '(focus)' : ''} bot=${botKey} ${chatKey} -> ${binding.workspaceName}(${terminalId})`);
    const extra = r.via === 'focus' ? '（已切到该 worktree 前台）' : (via === 'active' ? '（当前活跃）' : '');
    const cut = r.truncated ? '（超长已截断）' : '';
    await this.pool.respond(botKey, reqId, `已投递到 [${binding.workspaceName}]${extra}${cut}`);
  }

  async #quoted(outMsg, body, botKey = DEFAULT_BOT_KEY) {
    // 引用结构体的确切路径未在文档公开，这里覆盖常见几种；拿不到内容时退回 msgid。
    const q = body?.quote ?? body?.reference ?? body?.quoted ?? body?.reply;
    if (!q) return null;
    const msgid = q.msgid ?? q.message_id ?? q.origin?.msgid ?? q.message?.msgid ?? null;
    const text = q.text?.content ?? (typeof q.text === 'string' ? q.text : undefined)
      ?? q.content ?? q.message?.text?.content ?? null;
    return outMsg.resolve({ msgid, text, botKey });
  }

  async onEvent(body, headers, botKey = DEFAULT_BOT_KEY) {
    const chatKey = this.chatKeyOf(body);
    if (!this.dedup.seenOnce(body?.msgid, botKey)) return;
    if (!chatKey) return;
    const reply = (text) => (headers?.req_id ? this.pool.respond(botKey, headers.req_id, text) : this.pool.send(botKey, chatKey, text));

    const ev = body?.event ?? {};
    // 进入会话：回欢迎语（需用该事件帧的 req_id，5 秒内有效）
    if (ev.eventtype === 'enter_chat') {
      const list = await this.tables.bindings.byBotChat(botKey, chatKey);
      const bot = this.cfg.bots?.find((b) => b.key === botKey);
      const prefix = bot ? `[${bot.label || bot.key}] ` : '';
      const welcome = list.length
        ? `${prefix}已接入 ${list.length} 个 worktree：\n${list.map((b) => `${b.shortCode}. ${b.workspaceName}`).join('\n')}\n直接发指令即可；用 #短号 定向。`
        : `${prefix}这里是 Orca 桥接机器人。请先在 Orca 的 WeCom Bridge 面板把本会话绑定到「${bot?.label || botKey}」下的一个 worktree，再发指令给我。`;
      await this.pool.respondWelcome(botKey, headers?.req_id, welcome);
      return;
    }

    // 模板卡片按钮：按键在 body.event.event_key；多 bot 时 key 里带 botKey 前缀
    const key = ev.event_key ?? body?.action?.value?.key ?? body?.button?.key;
    if (typeof key !== 'string') return;

    const scope = (k) => {
      // 形如 bind@<botKey>:<ref>，兼容老的 bind:<ref>（默认 bot）
      const m = /^(\w+)@([^:]+):([\s\S]+)$/.exec(k);
      if (m) return { verb: m[1], botKey: m[2], arg: m[3] };
      const i = k.indexOf(':');
      return i < 0 ? null : { verb: k.slice(0, i), botKey, arg: k.slice(i + 1) };
    };
    const cmd = scope(key);
    if (!cmd) return;

    if (cmd.verb === 'bind') {
      const ref = cmd.arg;
      const workspaces = await this.host.listWorkspaces({ fresh: true }).catch(() => []);
      const ws = workspaces.find((w) => w.id === ref || w.name === ref);
      const workspaceId = ws?.id ?? ref;
      const terminals = await this.host.listTerminals(workspaceId);
      const ok = await this.tables.bindings.add({
        botKey: cmd.botKey, chatKey,
        workspaceId,
        workspaceName: ws?.name ?? ref,
        terminalId: terminals[0]?.id ?? '',
        createdBy: body?.from?.userid ?? '',
      });
      await reply(ok ? `已绑定到 [${this.cfg.bots?.find((b) => b.key === cmd.botKey)?.label || cmd.botKey}] → ${ws?.name ?? ref}` : '该会话已绑定过这个 worktree。');
      return;
    }
    if (cmd.verb === 'switch') {
      await this.tables.chatState.setActive(chatKey, cmd.arg, cmd.botKey);
      await reply(`活跃 worktree 已切换 → ${cmd.arg}`);
      return;
    }
    if (cmd.verb === 'unbind') {
      const ok = await this.tables.bindings.remove(cmd.botKey, chatKey, cmd.arg);
      await reply(ok ? '已解绑。' : '没有这条绑定。');
    }
  }
}

function selectionText(bindings, botLabel = '') {
  const prefix = botLabel ? `[${botLabel}] ` : '';
  return `${prefix}该会话绑定了多个 worktree，回复编号选择目标（5 分钟内有效）：\n`
    + bindings.map((b, i) => `${i + 1}. ${b.workspaceName}`).join('\n')
    + '\n也可用 [名字] 或 #短号 前缀定向。';
}

/** 绑定变更后的路由清单：告诉用户这个会话现在有哪些短号（多 bot 按 bot 分组）。 */
function routeTableText(bindings, bots = []) {
  const labelOf = (botKey) => bots.find((b) => b.key === botKey)?.label || botKey;
  const byBot = new Map();
  for (const b of bindings) {
    if (!byBot.has(b.botKey)) byBot.set(b.botKey, []);
    byBot.get(b.botKey).push(b);
  }
  const sections = [];
  for (const [botKey, rows] of byBot) {
    const label = bots.length > 1 ? `[${labelOf(botKey)}] ` : '';
    sections.push(`${label}共 ${rows.length} 个 worktree：\n${rows.map((b) => `${b.shortCode}. ${b.workspaceName}`).join('\n')}`);
  }
  return `本会话绑定已更新：\n${sections.join('\n\n')}\n`
    + '用 #短号 或 [名字] 开头可定向；直接回复某条结果卡片则回到产生它的 worktree。';
}

// ---------------------------------------------------------------------------
// 上行推送
// ---------------------------------------------------------------------------

class EventPusher {
  constructor({ host, config, tables, pool, log }) {
    this.host = host;
    this.cfg = config;
    this.tables = tables;
    this.pool = pool;
    this.log = log;
    this.lastPush = new Map();   // `${botKey}:${ws}:${state}` -> ts
  }

  /** group = done|blocked|waiting|running，按状态套模板；显式状态模板 > 自定义旧模板 > 内置模板。 */
  fmt(vars, group = 'done') {
    const customState = this.cfg.templates?.[group];
    const customLegacy = typeof this.cfg.template === 'string' && this.cfg.template.trim()
      && this.cfg.template !== DEFAULT_CONFIG.template ? this.cfg.template : null;
    const tpl = String(customState || customLegacy || STATE_TEMPLATES[group]);
    return tpl.replace(/\{\{(\w+)\}\}/g, (_, k) => (vars[k] ?? ''));
  }

  /**
   * 事件里的两个 id 各版本含义不同（见文件头）：绑定表/工作区列表用的是 workspace.list 的 id。
   * 两个候选都试：先看谁能对上台账里的绑定（O(1)，事件高频时也不打宿主），
   * 再看谁在 workspace.list 里，都不认识就退回 workspaceId。
   */
  async eventWorkspaceId(p) {
    const cands = [p?.workspaceId, p?.workspaceListId].filter((v) => typeof v === 'string' && v);
    if (cands.length < 2) return cands[0] ?? null;
    for (const c of cands) {
      if ((await this.tables.bindings.byWorkspace(c)).length) return c;
    }
    const rows = await this.host.listWorkspaces().catch(() => []);
    for (const c of cands) if (rows.some((w) => w.id === c)) return c;
    return cands[0];
  }

  async onWorkspaceCreated(p) {
    if (!this.cfg.push.workspaceCreated) return;
    const wsId = await this.eventWorkspaceId(p);
    const name = p?.branch || p?.path || wsId || '';
    const text = `新 worktree：${name}\n${p?.path ? `${p.path}\n` : ''}在 WeCom Bridge 面板绑定后即可从企微派活。`;
    await this.broadcast(text, wsId);
  }

  async onWorkspaceRemoved(p) {
    const wsId = await this.eventWorkspaceId(p);
    if (!wsId) return;
    const affected = await this.tables.bindings.byWorkspace(wsId);
    if (!affected.length) return;
    for (const b of affected) await this.tables.bindings.remove(b.botKey, b.chatKey, wsId);
    for (const b of affected) {
      await this.pool.send(b.botKey, b.chatKey, `worktree 已移除，绑定已自动解除：${p?.path ?? wsId}`);
    }
  }

  async onAgentStatus(p) {
    const wsId = await this.eventWorkspaceId(p);
    if (!wsId) return;                                  // 无法定位 worktree 时不猜
    const state = p?.state;
    const group = groupOf(state);
    if (group === 'other') return;
    if (group === 'running' && !this.cfg.push.agentRunning) return;
    if (group !== 'running' && !this.cfg.push.agentDone) return;

    // 同 worktree 同状态同 bot 5 秒内只推一次，避免状态抖动刷屏
    const key = `${wsId}:${state}`;
    const now = Date.now();
    if (now - (this.lastPush.get(key) ?? 0) < 5000) return;
    this.lastPush.set(key, now);

    const targets = await this.tables.bindings.byWorkspace(wsId);
    if (!targets.length) return;                        // 没绑定就不推，避免打扰无关会话

    const terminalId = p?.terminalId || targets[0].terminalId;
    const name = (await this.host.nameOf(wsId)) || p?.title || wsId;

  let summary = '';
  const wantChat = (this.cfg.push?.source || this.cfg.replySource || 'chat') === 'chat';
  // Chat UI 的 lastAssistantMessage 是「已完成的那条回复」：只在 done 用它；
  // running/blocked/waiting 用终端或固定文案，否则会把上一轮结果误标成当前进展。
  const chatReply = wantChat && group === 'done'
    ? await readChatUiReply({ paneKey: p?.paneKey, workspaceId: wsId, name, title: p?.title, log: this.log })
    : null;

  if (group === 'done') {
    if (chatReply?.text) {
      summary = formatChatReply(chatReply.text);
    } else {
      let out = terminalId ? await this.host.readTerminal(terminalId, this.cfg.resultLines) : null;
      if (!out?.text) {
        // 绑定终端为空或已关闭：临时读该 worktree 的终端尾部，并把失效引用同步到现有终端。
        const terminals = await this.host.listTerminals(wsId);
        const alt = terminals.find((t) => t.id && t.id !== terminalId)?.id ?? terminals[0]?.id;
        if (alt) out = await this.host.readTerminal(alt, this.cfg.resultLines);
        await this.tables.bindings.syncTerminals(wsId, terminals);
      }
      if (out?.text) {
        const cleaned = formatTerminalSummary(out.text, 1500);
        summary = cleaned ? `**结果摘要**\n${cleaned}` : '';
      }
      const outcome = p?.mainAgent?.outcome;
      if (outcome && outcome !== 'success') summary = `outcome: ${outcome}${summary ? `\n${summary}` : ''}`;
      if (!summary) summary = '该 worktree 暂无可读取的终端输出，请在 Orca 中查看运行结果。';
    }
    } else if (group === 'blocked') {
      summary = 'agent 正在等待授权/输入，请在 Orca 或企微回复推进。';
    } else if (group === 'running') {
      // 宿主事件不带「正在做什么」，只能读终端尾部作为当前进展；只取少量行避免刷屏。
      let out = terminalId ? await this.host.readTerminal(terminalId, Math.min(this.cfg.resultLines, 20)) : null;
      if (!out?.text) {
        const terminals = await this.host.listTerminals(wsId);
        const alt = terminals.find((t) => t.id && t.id !== terminalId)?.id ?? terminals[0]?.id;
        if (alt) out = await this.host.readTerminal(alt, Math.min(this.cfg.resultLines, 20));
        await this.tables.bindings.syncTerminals(wsId, terminals);
      }
      if (out?.text) {
        const cleaned = formatTerminalSummary(out.text, 600, 6);
        summary = cleaned ? `**当前进展**\n${cleaned}` : '';
      }
      if (!summary) summary = 'agent 正在执行，暂未读到可展示的终端输出。';
    }

    const stateLabel = STATE_LABEL[state] ?? state;
    // ⚠️ 指纹取前 80 字符：模板必须让 worktree 名出现在开头，才能靠引用回复定位。
    const text = `${this.fmt({ workspace: name, state: stateLabel, summary: summary || '（无终端输出）' }, group)}\n[${name}]`;
    for (const b of targets) {
      // 每条绑定经自己 bot 的连接推送；指纹索引也按该 bot 作用域记录
      const r = await this.pool.send(b.botKey, b.chatKey, text);
      if (r.ok) this.tables.outMsg.record({ text: r.text ?? text, workspaceId: wsId, botKey: b.botKey, chatKey: b.chatKey });
      else this.log.warn(`[bot:${b.botKey}] 推送失败 ${b.chatKey}: errcode=${r.errcode}`);
    }
  }

  async broadcast(text, workspaceId) {
    const all = await this.tables.bindings.all();
    for (const b of all) {
      const r = await this.pool.send(b.botKey, b.chatKey, text);
      if (r.ok && workspaceId) this.tables.outMsg.record({ text: r.text ?? text, workspaceId, botKey: b.botKey, chatKey: b.chatKey });
    }
  }
}

// ---------------------------------------------------------------------------
// 面板 / 命令动作
// ---------------------------------------------------------------------------

function createActions({ host, config, tables, pool, sender }) {
  const { bindings, chatState } = tables;
  const botKeyOf = (p) => p.botKey || config.activeBot || DEFAULT_BOT_KEY;

  const saveAndSync = async () => {
    // 注意：不调用 normalizeConfig——它含 heartbeatMs 下限 5000，会把面板/测试的小间隔冲掉。
    // 字段收敛只在 activate 读盘时做；这里只收紧 resultLines（宿主硬上限）。
    config.resultLines = Math.max(1, Math.min(Number(config.resultLines) || 40, READ_MAX));
    await host.set(K.CONFIG, config);
    await pool.sync();
  };

  return async function action(req) {
    const { action, params = {} } = req ?? {};
    switch (action) {
      case 'getState': {
        const [protection, workspaces, active] = await Promise.all([
          host.secretsProtection(),
          host.listWorkspaces({ status: true, fresh: true }).catch(() => []),
          host.activeWorkspaceId(),
        ]);
        const bots = config.bots ?? [];
        const secretSet = {};
        for (const b of bots) secretSet[b.key] = !!(await host.getSecretBy(b.key).catch(() => null));
        return {
          ok: true,
          status: pool.aggregateStatus(),
          bots: pool.statuses(),
          secretSet,                       // {botKey: boolean}，面板逐 bot 显示
          secretsProtection: protection,
          config: jsonSafe(config),
          canFocus: host.canFocus(),
          activeWorkspaceId: active,
          bindings: await bindings.all(),
          workspaces: workspaces.map((w) => ({
            id: w.id, name: w.name, branch: w.branch, path: w.path,
            kind: w.kind, state: w.status?.state ?? '',
          })),
        };
      }

      case 'saveConfig': {
        for (const k of ['gateway', 'heartbeatMs', 'acl', 'push', 'template', 'templates', 'resultLines', 'stealFocus', 'groupMentionOnly', 'activeBot', 'cliPath', 'userDataPath']) {
          if (k in params) config[k] = params[k];
        }
        // push 是整对象替换：收敛字段，避免面板漏传时 source 丢失
        if (config.push && typeof config.push === 'object') {
          config.push.source = config.push.source === 'terminal' ? 'terminal' : 'chat';
        }
        await saveAndSync();
        return { ok: true };
      }

      // ---- 机器人管理 ----
      case 'addBot': {
        const bots = config.bots ?? [];
        let key = String(params.key || '').trim();
        if (!key) {
          let n = 1;
          while (bots.some((b) => b.key === `bot${n}`)) n++;
          key = `bot${n}`;
        }
        if (!/^[A-Za-z0-9_-]{1,64}$/.test(key)) return { ok: false, error: 'bot key 只能是字母数字、下划线、连字符（1-64）' };
        if (bots.some((b) => b.key === key)) return { ok: false, error: '该 bot key 已存在' };
        const label = String(params.label ?? '').trim();
        const botId = String(params.botId ?? '').trim();
        if (!label || !botId) return { ok: false, error: '名称和 BotID 都不能为空' };
        const secret = typeof params.botSecret === 'string' ? params.botSecret.trim() : '';
        if (secret) {
          const protection = await host.secretsProtection();
          if (protection === 'unavailable') {
            return { ok: false, error: '系统没有可用的密钥库。请先启用凭据管理（Windows Credential Manager）。' };
          }
          try { await host.setSecretBy(key, secret); }
          catch (err) { return { ok: false, error: `Secret 保存失败：${describeError(err)}` }; }
        }
        config.bots = bots;
        config.bots.push({ key, label: label.slice(0, 80), botId });
        await saveAndSync();
        return { ok: true, key, secretSaved: !!secret };
      }

      case 'updateBot': {
        const bot = (config.bots ?? []).find((b) => b.key === params.key);
        if (!bot) return { ok: false, error: '没有这个 bot' };
        if (params.label !== undefined) bot.label = String(params.label).slice(0, 80);
        if (params.botId !== undefined) bot.botId = String(params.botId).trim();
        await saveAndSync();
        return { ok: true };
      }

      case 'removeBot': {
        const key = String(params.key || '');
        const before = (config.bots ?? []).length;
        config.bots = (config.bots ?? []).filter((b) => b.key !== key);
        if (config.bots.length === before) return { ok: false, error: '没有这个 bot' };
        if (config.activeBot === key) config.activeBot = config.bots[0]?.key ?? DEFAULT_BOT_KEY;
        await saveAndSync();
        // 清理该 bot 的 secret
        try { await host.orca?.secrets?.delete?.(K.SECRET_PREFIX + key); } catch { /* 非致命 */ }
        return { ok: true };
      }

      case 'saveBotSecret': {
        const key = String(params.key || config.activeBot);
        const secret = params.botSecret;
        if (typeof secret !== 'string' || !secret.trim()) return { ok: false, error: 'Secret 不能为空' };
        const protection = await host.secretsProtection();
        if (protection === 'unavailable') {
          return { ok: false, error: '系统没有可用的密钥库。请先启用凭据管理（Windows Credential Manager）。' };
        }
        try {
          await host.setSecretBy(key, secret.trim());
          await pool.setSecret(key, secret.trim());
        } catch (err) {
          return { ok: false, error: `Secret 保存失败：${describeError(err)}` };
        }
        return { ok: true };
      }

      case 'connect': {
        const key = params.botKey || config.activeBot || DEFAULT_BOT_KEY;
        const bot = (config.bots ?? []).find((b) => b.key === key);
        if (!bot?.botId) return { ok: false, error: '请先为该 bot 填写 BotID' };
        const secret = (await host.getSecretBy(key)) || pool.get(key)?.secret;
        if (!secret) return { ok: false, error: '请先为该 bot 填写并保存 Secret' };
        await pool.setSecret(key, secret);
        pool.start(key);
        return { ok: true, botKey: key, status: pool.get(key)?.status };
      }

      case 'disconnect': {
        pool.stop(params.botKey);
        return { ok: true, status: pool.aggregateStatus() };
      }

      case 'listTerminals': return { ok: true, terminals: await host.listTerminals(params.workspaceId) };

      case 'listSessions': {
        // agent 型绑定的“恢复历史会话”选项；宿主不支持时返回空列表
        if (!host.has('agent.listSessions')) return { ok: true, sessions: [] };
        try {
          const r = await host.call('agent.listSessions', {
            ...(params.workspaceId ? { workspaceId: params.workspaceId } : {}),
            ...(params.limit ? { limit: Math.max(1, Math.min(Number(params.limit) || 50, 200)) } : {}),
          });
          const rows = Array.isArray(r?.sessions) ? r.sessions : [];
          return {
            ok: true,
            sessions: rows.map((s) => ({ id: s.sessionId ?? s.id, title: s.title ?? '', agent: s.agent ?? '' })),
            truncated: !!r?.truncated,
          };
        } catch (err) { return { ok: false, error: describeError(err), sessions: [] }; }
      }

      case 'createTerminal': {
        // 宿主以 background 呈现新终端，不会抢占用户当前 UI（1.4.269 terminal.create 语义）
        try {
          const r = await host.call('terminal.create', {
            workspaceId: params.workspaceId,
            ...(params.title ? { title: params.title } : {}),
          });
          return { ok: true, terminalId: r?.terminalId };
        } catch (err) {
          return { ok: false, error: describeError(err) };
        }
      }

      case 'debugResolveQuote': {
        const ws = await tables.outMsg.resolve({ text: params.text, msgid: params.msgid, botKey: params.botKey });
        return { ok: true, workspaceId: ws };
      }

      case 'readTerminal': {
        const r = await host.readTerminal(params.terminalId, params.maxLines);
        if (!r) return { ok: false, error: '读取失败（无权限或终端不存在）' };
        return { ok: true, text: r.text, truncated: r.truncated };
      }

      case 'addBinding': {
        const botKey = botKeyOf(params);
        const chatKey = String(params.chatKey ?? '').trim();
        const workspaceId = String(params.workspaceId ?? '').trim();
        if (!chatKey || !workspaceId) return { ok: false, error: '会话标识和 worktree 都不能为空' };
        const terminals = await host.listTerminals(workspaceId);
        const target = { kind: 'terminal', terminalId: params.terminalId || terminals[0]?.id || '' };
        const ok = await bindings.add({
          botKey, chatKey,
          workspaceId,
          workspaceName: params.workspaceName ?? workspaceId,
          terminalId: target.terminalId,
          target,
          createdBy: 'panel',
        });
        if (!ok) return { ok: false, error: '该会话已绑定过这个 worktree' };
        // 多绑定时把短号清单推给该会话，用户才知道可以用 #2 定向
        const list = await bindings.byBotChat(botKey, chatKey);
        if (list.length > 1 && pool.get(botKey)?.status === 'CONNECTED') {
          await pool.send(botKey, chatKey, routeTableText(list, config.bots));
        }
        return { ok: true, terminalId: target.terminalId };
      }

      case 'removeBinding': {
        const ok = await bindings.remove(botKeyOf(params), params.chatKey, params.workspaceId);
        return ok ? { ok: true } : { ok: false, error: '没有这条绑定' };
      }

      case 'setTerminal': return {
        ok: await bindings.setTerminal(botKeyOf(params), params.chatKey, params.workspaceId, params.terminalId),
      };

      case 'refreshTerminals': {
        const terminals = await host.listTerminals(params.workspaceId);
        await bindings.syncTerminals(params.workspaceId, terminals);
        return { ok: true, terminals };
      }

      case 'testInject': {
        const list = await bindings.byBotChat(botKeyOf(params), params.chatKey);
        const b = params.workspaceId
          ? list.find((x) => x.workspaceId === params.workspaceId)
          : list[0];
        if (!b?.terminalId) return { ok: false, error: '该绑定没有终端' };
        const r = await sender.send({
          workspaceId: b.workspaceId,
          terminalId: b.terminalId,
          text: params.text || 'ping from WeCom bridge',
        });
        if (!r.ok) return { ok: false, error: r.error ?? r.code };
        return { ok: true, terminalId: b.terminalId, via: r.via, focused: !!r.focused };
      }

      case 'setActive': {
        await chatState.setActive(params.chatKey, params.workspaceId, botKeyOf(params));
        return { ok: true };
      }

      case 'getChatState': return { ok: true, state: await chatState.get(params.chatKey, botKeyOf(params)) };

      default: return { ok: false, error: `unknown action: ${action}` };
    }
  };
}

// ---------------------------------------------------------------------------
// activate / deactivate
// ---------------------------------------------------------------------------

let RT = null;

/**
 * v1.0 → v1.1.0 配置迁移（幂等）：
 *   · 旧 { botId, wecom.botSecret } → bots[0]={key:'default',...} + secret 分键 wecom.botSecret.default
 *   · 迁移前把旧配置完整备份到 wecom.config.v1.bak；已含 bots 字段则不重复迁移
 */
export async function migrateConfig(host, saved) {
  const src = saved && typeof saved === 'object' ? saved : {};
  if (Array.isArray(src.bots)) return { config: src, migrated: false };
  const backup = await host.get(K.CONFIG_BACKUP, null);
  if (!backup) await host.set(K.CONFIG_BACKUP, src).catch(() => {});
  const botId = typeof src.botId === 'string' ? src.botId.trim() : '';
  const next = { ...src };
  delete next.botId;
  next.bots = [{ key: DEFAULT_BOT_KEY, label: '默认机器人', botId }];
  next.activeBot = DEFAULT_BOT_KEY;
  // secret 迁移：旧键 → default 分键（旧键保留，不删除）
  const oldSecret = await host.getSecret().catch(() => null);
  if (oldSecret) await host.setSecretBy(DEFAULT_BOT_KEY, oldSecret).catch(() => {});
  await host.set(K.CONFIG, next).catch(() => {});
  return { config: next, migrated: true };
}

export default async function activate(orca) {
  const log = makeLog(orca);
  const host = new Host(orca, log);

  const saved = await host.get(K.CONFIG, {});
  const { config: migrated } = await migrateConfig(host, saved);
  // 旧版 replySource 字段迁移到 push.source（deepMerge 会填满 push，需在合并前处理）
  if (migrated?.replySource === 'terminal' && !migrated?.push?.source) {
    migrated.push = { ...(migrated.push || {}), source: 'terminal' };
  }
  const config = normalizeConfig(deepMerge(structuredClone(DEFAULT_CONFIG), migrated));
  _cliConfig = config;   // CLI 旁路读取用（面板可覆盖 cliPath / userDataPath）

  const tables = {
    bindings: new BindingTable(host),
    chatState: new ChatState(host),
    outMsg: new OutMsgIndex(host),
  };

  let router;
  const pool = new ConnPool({
    config, host, log,
    onStatus: (botKey, s, d) => {
      const bot = config.bots?.find((b) => b.key === botKey);
      if (s === 'AUTH_FAILED') host.notify('WeCom Bridge', `[${bot?.label || botKey}] 凭证校验失败：${d}`);
      try { orca.panels.post('bridge.status', { botKey, status: s, detail: d }); } catch { /* 无面板 */ }
    },
    onCallback: (kind, body, headers, botKey) => (kind === 'message'
      ? router.onMessage(body, headers, botKey)
      : router.onEvent(body, headers, botKey)),
  });
  await pool.sync();

  const sender = new TerminalSender({ host, config, log });
  router = new MsgRouter({ host, config, tables, pool, sender, log });
  const pusher = new EventPusher({ host, config, tables, pool, log });
  const action = createActions({ host, config, tables, pool, sender });

  // 事件：清单已声明 workspace.created / workspace.removed / agent.status.changed
  orca.events.on('workspace.created', (p) => { pusher.onWorkspaceCreated(p).catch((e) => log.error(String(e))); });
  orca.events.on('workspace.removed', (p) => { pusher.onWorkspaceRemoved(p).catch((e) => log.error(String(e))); });
  orca.events.on('agent.status.changed', (p) => { pusher.onAgentStatus(p).catch((e) => log.error(String(e))); });

  // 面板 → worker（返回值统一过 jsonSafe：宿主只接受纯 JSON）
  orca.panels.handle('bridge.state', async () => jsonSafe(await action({ action: 'getState' })));
  orca.panels.handle('bridge.action', async (input) => jsonSafe(await action(input ?? {})));

  // 命令
  orca.commands.register('bridge.status', async () => {
    const s = await action({ action: 'getState' });
    const bots = (s.bots ?? []).map((b) => `${b.label}:${b.status}`).join(', ') || '未配置';
    return `${s.status} · 绑定 ${s.bindings.length} 条 · bots=[${bots}] · 密钥库 ${s.secretsProtection}`;
  });
  orca.commands.register('bridge.connect', async () => jsonSafe(await action({ action: 'connect' })));
  orca.commands.register('bridge.disconnect', async () => jsonSafe(await action({ action: 'disconnect' })));
  orca.commands.register('bridge.dispatch', async (args) => {
    const { terminalId, workspaceId, text } = args ?? {};
    if (!terminalId || !text) return '用法: bridge.dispatch { workspaceId?, terminalId, text }';
    const r = await sender.send({ workspaceId, terminalId, text });
    return r.ok ? `已投递到 ${terminalId}（${r.via}）` : `投递失败：${r.error ?? r.code}`;
  });

  RT = { pool, router, pusher, action, host, config };

  // 自动连接：所有已配置 bot 并行起连，各自 secret 独立读取
  for (const bot of config.bots ?? []) {
    if (!bot.botId) continue;
    if (await host.getSecretBy(bot.key).catch(() => null)) pool.start(bot.key);
  }

  log.info(`activated · host API ${orca.api?.major ?? '?'}.${orca.api?.minor ?? '?'} · 授权 ${orca.grantedCapabilities?.length ?? 0} 项 · 可切焦点 ${host.canFocus()} · bots=${(config.bots ?? []).length}`);
  return { pool, router, pusher, action };
}

export function deactivate() {
  try { RT?.pool?.stop(); } catch { /* ignore */ }
  RT = null;
}

function deepMerge(base, over) {
  if (!over || typeof over !== 'object') return base;
  for (const [k, v] of Object.entries(over)) {
    if (v && typeof v === 'object' && !Array.isArray(v) && base[k] && typeof base[k] === 'object' && !Array.isArray(base[k])) deepMerge(base[k], v);
    else base[k] = v;
  }
  return base;
}

/** 存储是用户可写的历史数据：读回来后按契约收敛，避免脏值让路由/推送抛异常。 */
function normalizeConfig(config) {
  if (!Array.isArray(config.acl)) config.acl = [];
  config.acl = config.acl.filter((v) => typeof v === 'string' && v);
  if (!config.push || typeof config.push !== 'object') {
    config.push = { workspaceCreated: true, agentDone: true, agentRunning: false };
  }
  config.push = {
    workspaceCreated: config.push.workspaceCreated !== false,
    agentDone: config.push.agentDone !== false,
    agentRunning: config.push.agentRunning === true,
    source: config.push.source === 'terminal' ? 'terminal' : 'chat',
  };
  delete config.replySource;
  config.cliPath = typeof config.cliPath === 'string' ? config.cliPath.trim().slice(0, 512) : '';
  config.userDataPath = typeof config.userDataPath === 'string' ? config.userDataPath.trim().slice(0, 512) : '';
  if (typeof config.template !== 'string' || !config.template.trim()) {
    config.template = DEFAULT_CONFIG.template;
  }
  // 状态化模板：只收敛脏值，不填默认值；缺省在 fmt 里按「自定义旧模板 → 内置状态模板」回退
  if (!config.templates || typeof config.templates !== 'object' || Array.isArray(config.templates)) {
    config.templates = {};
  }
  for (const k of Object.keys(STATE_TEMPLATES)) {
    const v = config.templates[k];
    // 旧面板会把缺省状态模板回退成旧单模板并保存固化；这类值视为“未定制”，
    // 清掉让 fmt 回退到状态化内置模板。真正自定义过的文案（含非默认旧 template）保留。
    if (typeof v === 'string' && v.trim() && v.trim() !== DEFAULT_CONFIG.template.trim()) config.templates[k] = v;
    else delete config.templates[k];
  }
  config.resultLines = Math.max(1, Math.min(Number(config.resultLines) || 40, READ_MAX));
  config.heartbeatMs = Math.max(5000, Number(config.heartbeatMs) || 30000);
  config.reconnectMaxMs = Math.max(5000, Number(config.reconnectMaxMs) || 60000);
  // bots 数组收敛：去重 key、截断字段；旧 botId 单字段若还残留，补成 default bot（双保险）
  if (!Array.isArray(config.bots)) config.bots = [];
  const seen = new Set();
  config.bots = config.bots.filter((b) => {
    if (!b || typeof b !== 'object') return false;
    const key = String(b.key ?? '').trim();
    if (!key || seen.has(key)) return false;
    seen.add(key);
    b.key = key;
    b.label = String(b.label ?? key).slice(0, 80);
    b.botId = String(b.botId ?? '').trim();
    return true;
  }).slice(0, 16);   // 合理上限，避免误配几百个 bot 拖垮连接池
  if (typeof config.botId === 'string' && config.botId.trim() && !config.bots.length) {
    config.bots = [{ key: DEFAULT_BOT_KEY, label: '默认机器人', botId: config.botId.trim() }];
  }
  delete config.botId;
  if (!config.bots.some((b) => b.key === config.activeBot)) config.activeBot = config.bots[0]?.key ?? DEFAULT_BOT_KEY;
  config.gateway = typeof config.gateway === 'string' && config.gateway.startsWith('ws')
    ? config.gateway
    : DEFAULT_CONFIG.gateway;
  config.stealFocus = config.stealFocus !== false;
  config.groupMentionOnly = config.groupMentionOnly !== false;
  return config;
}

export { BindingTable, Deduper, ChatState, OutMsgIndex, groupOf, selectionText, routeTableText, normalizeConfig };
