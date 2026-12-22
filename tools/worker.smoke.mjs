// 端到端冒烟测试：假 Orca 宿主 + 假 WebSocket，验证 worker 的真实调用链。
//   node tools/worker.smoke.mjs
//
// 覆盖：
//   1. activate() 注册面板处理器 / 命令 / 事件
//   2. aibot_subscribe → CONNECTED（含心跳帧）
//   3. 企微消息 → 终端注入；目标不在前台时走 terminal.focus 再注入
//   4. agent.status.changed(done) → aibot_send_msg 推送，且 msgid 入索引
//   5. 引用该 msgid 回复 → 路由回同一 worktree

import activate, { deactivate, setSocketImpl, setCliRunner, cleanTerminalOutput, formatTerminalSummary, normalizeConfig, readChatUiReply } from '../main.mjs';

let pass = 0, fail = 0;
const check = (name, cond, extra = '') => {
  if (cond) { pass++; console.log(`  ok   ${name}`); }
  else { fail++; console.log(`  FAIL ${name}${extra ? ` — ${extra}` : ''}`); }
};

// ---------------------------------------------------------------- 假 WebSocket
const sentFrames = [];
let incoming = null;      // 触发服务端推送
const wsByBot = new Map(); // bot_id -> FakeWS 实例（多 bot 隔离验证用）
let midSeq = 0;

class FakeWS {
  static OPEN = 1;
  static CLOSED = 3;
  constructor(url) {
    this.url = url;
    this.readyState = FakeWS.OPEN;
    this.botId = null;
    incoming = this;
    setTimeout(() => this.onopen && this.onopen(), 0);
  }
  send(raw) {
    const f = JSON.parse(raw);
    sentFrames.push(f);
    if (f.cmd === 'aibot_subscribe' && f.body?.bot_id) {
      this.botId = f.body.bot_id;
      wsByBot.set(this.botId, this);
    }
    // 照抄官方 SDK 的处理方式：认证/心跳响应与回执都**没有 cmd**，只有 req_id + errcode
    const ack = (reqId) => setTimeout(() => this.onmessage && this.onmessage({
      data: JSON.stringify({ headers: { req_id: reqId }, errcode: 0, errmsg: 'ok' }),
    }), 0);
    if (f.cmd === 'aibot_subscribe' || f.cmd === 'ping' || f.cmd === 'aibot_send_msg'
      || f.cmd === 'aibot_respond_msg' || f.cmd === 'aibot_respond_welcome_msg') {
      ack(f.headers.req_id);
    }
  }
  close(code = 1000) {
    this.readyState = FakeWS.CLOSED;
    if (this.onclose) this.onclose({ code });
  }
}
setSocketImpl(FakeWS);

// ---------------------------------------------------------------- 假 orca CLI（Chat UI 正文旁路）
let cliMode = 'fallback';   // fallback | chat | working | read
let cliCalls = [];
setCliRunner(async (args) => {
  cliCalls.push(args.join(' '));
  if (cliMode !== 'chat' && cliMode !== 'working' && cliMode !== 'read') {
    throw new Error('orca cli unavailable');
  }
  if (args[1] === 'list') {
    return JSON.stringify({ id: 'x', ok: true, result: { agents: [
      { orcaSessionId: 'orca-1', paneKey: 'pane-1', workspace: 'vue-spa-migration', title: 'SPA',
        state: cliMode === 'working' ? 'working' : 'done',
        lastAssistantMessage: cliMode === 'chat' ? '**来自 Chat UI**\n\n- 干净的回复正文' : '' },
    ] } });
  }
  return JSON.stringify({ id: 'x', ok: true, result: { state: 'done', entries: [
    { kind: 'message', role: 'assistant', text: '**从 agent read 回退拿到**' },
  ] } });
});

// ---------------------------------------------------------------- 假 Orca 宿主
const store = new Map();
const secrets = new Map();
const sentText = [];          // {terminalId, text}
const notifications = [];
const agentLaunches = [];      // agent.launch 调用记录
const agentResumes = [];       // agent.resume 调用记录

const WORKSPACES = [
  { id: 'ws-a', kind: 'worktree', name: 'fix-login-bug', path: 'C:/repo/wt-a', branch: 'fix/login', status: { state: 'working' } },
  { id: 'ws-b', kind: 'worktree', name: 'vue-spa-migration', path: 'C:/repo/wt-b', branch: 'feat/spa', status: { state: 'done' } },
  { id: 'ws-c', kind: 'worktree', name: 'stream-sdk-docs', path: 'C:/repo/wt-c', branch: 'docs/sdk', status: { state: 'inactive' } },
];
const TERMINALS = {
  'ws-a': [{ id: 't-a', title: 'agent-a' }],
  'ws-b': [{ id: 't-b', title: 'agent-b' }],
  'ws-c': [{ id: 't-c', title: 'agent-c' }],
};
const OWNER = { 't-a': 'ws-a', 't-b': 'ws-b', 't-c': 'ws-c' };
let activeWs = 'ws-a';        // 当前聚焦

const handlers = { panel: new Map(), commands: new Map(), events: new Map() };

const orca = {
  api: { major: 1, minor: 10 },
  grantedCapabilities: ['workspace:read', 'agent:read', 'terminal:read', 'terminal:send', 'workspace:write', 'storage:own', 'secrets:own'],
  log: () => {},
  commands: { register: (id, fn) => { handlers.commands.set(id, fn); return { dispose() {} }; } },
  events: { on: (name, fn) => { handlers.events.set(name, fn); return { dispose() {} }; } },
  panels: {
    handle: (name, fn) => { handlers.panel.set(name, fn); return { dispose() {} }; },
    post: () => {},
  },
  storage: {
    get: async (k) => (store.has(k) ? store.get(k) : null),
    set: async (k, v) => { store.set(k, v); },
    delete: async (k) => { store.delete(k); },
    keys: async () => [...store.keys()],
    onDidChange: () => ({ dispose() {} }),
  },
  settings: {
    get: async () => ({}),
    set: async () => {},
    onDidChange: () => ({ dispose() {} }),
  },
  secrets: {
    get: async (k) => secrets.get(k) ?? null,
    set: async (k, v) => { secrets.set(k, v); },
    delete: async (k) => { secrets.delete(k); },
  },
  host: {
    has: () => true,
    call: async (method, params) => {
      switch (method) {
        case 'secrets.protection': return { status: 'os-keyring' };
        case 'workspace.list':
          return { workspaces: params?.includeStatus ? WORKSPACES : WORKSPACES.map(({ status, ...w }) => w), truncated: false };
        case 'workspace.readContext':
          return { workspaceId: activeWs, branch: 'x', displayName: 'X', terminals: TERMINALS[activeWs] ?? [] };
        case 'terminal.list':
          return { terminals: TERMINALS[params.workspaceId] ?? [], truncated: false };
        case 'terminal.read':
          return { lines: ['$ npm test', 'Tests: 12 passed', 'Done in 3.1s'], truncated: false };
        case 'terminal.focus':
          activeWs = OWNER[params.terminalId] ?? activeWs;
          return { focused: true };
        case 'agent.launch': {
          // 后台起 agent，返回一个新 terminalId（纳入 t-* 体系，便于 sendText 复用）
          const tid = `t-agent-${++midSeq}`;
          OWNER[tid] = params.workspaceId;
          if (!TERMINALS[params.workspaceId]) TERMINALS[params.workspaceId] = [];
          TERMINALS[params.workspaceId].push({ id: tid, title: `agent:${params.agent}` });
          agentLaunches.push({ ...params, terminalId: tid });
          return { terminalId: tid };
        }
        case 'agent.resume': {
          const tid = `t-resume-${++midSeq}`;
          OWNER[tid] = params.workspaceId;
          if (!TERMINALS[params.workspaceId]) TERMINALS[params.workspaceId] = [];
          TERMINALS[params.workspaceId].push({ id: tid, title: 'resumed' });
          agentResumes.push({ ...params, terminalId: tid });
          return { terminalId: tid, started: true };
        }
        case 'agent.listSessions':
          return { sessions: [{ sessionId: 'sess-1', title: '上次会话', agent: 'claude', workspaceId: params.workspaceId, updatedAt: Date.now(), messageCount: 3, totalTokens: 100, running: false }], truncated: false };
        case 'terminal.sendText': {
          // 复刻 1.4.269 的真实约束：只允许当前聚焦 worktree 的终端
          if (OWNER[params.terminalId] !== activeWs) {
            const err = new Error('terminal is outside the active worktree');
            err.code = 'action_failed';
            throw err;
          }
          sentText.push({ terminalId: params.terminalId, text: params.text, enter: params.enter });
          return { accepted: true };
        }
        case 'notifications.show':
          notifications.push(params);
          return { delivered: true };
        default: {
          const err = new Error(`unknown method ${method}`);
          err.code = 'unknown_method';
          throw err;
        }
      }
    },
  },
};

const request = (name, input) => handlers.panel.get(name)(input, { signal: new AbortController().signal });
const act = (action, params) => request('bridge.action', { action, params: params ?? {} });
const emit = (name, payload) => handlers.events.get(name)(payload);
const lastSent = (cmd) => [...sentFrames].reverse().find((f) => f.cmd === cmd);
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------- 用例
async function main() {
  console.log('状态模板归一化（旧固化模板迁移）');
  const legacyTpl = '🛠 {{workspace}} — {{state}}\n{{summary}}\n回复本条可直接向该会话追加指令';
  const normalizedTpl = normalizeConfig({
    template: legacyTpl,
    templates: { done: legacyTpl, blocked: '## 自定义 {{workspace}}', waiting: '', running: null },
  });
  check('归一化清掉固化的旧默认状态模板', normalizedTpl.templates.done === undefined, JSON.stringify(normalizedTpl.templates));
  check('归一化保留真正自定义的状态模板', normalizedTpl.templates.blocked === '## 自定义 {{workspace}}', JSON.stringify(normalizedTpl.templates));
  check('归一化清掉空/脏状态模板', normalizedTpl.templates.waiting === undefined && normalizedTpl.templates.running === undefined);

  console.log('终端输出清洗（纯函数）');
  const dirty = '\u001b[31mERROR: failed\u001b[0m\n\r downloading...\r downloading done\n\n  \nfinal ok';
  const cleaned = cleanTerminalOutput(dirty);
  check('清除 CSI 颜色序列', !cleaned.includes('\u001b') && cleaned.includes('ERROR: failed'), cleaned);
  check('去 \\r 覆盖与 spinner 噪音', !cleaned.includes('downloading...') && cleaned.includes('downloading done'), cleaned);
  check('去空行并保留有效结果行', cleaned === 'ERROR: failed\n downloading done\nfinal ok', JSON.stringify(cleaned));
  check('超长输出保留尾部并加省略标记', (() => {
    const r = cleanTerminalOutput('x'.repeat(3000), 100);
    return r.startsWith('…\n') && r === '…\n' + 'x'.repeat(100);
  })());

  console.log('企微摘要格式化（去 TUI 噪音 / 列表化 / 限量）');
  const tuiDump = [
    '❯ 最后一次commit是什么',
    '  Thought for 1s, ran 1 shell command',
    '  ● 最后一次 commit:',
    '    • SHA: 9b3efb7b',
    '    • 标题: [ISSUE #5428] Stop reading heartbeat load fields',
    '  改动内容: 心跳值新增了负载后缀',
    '  1. ClusterMembership.addressOf 会把负载字段一并当作地址',
    '  ※ Sweeping... (running Stop hook · 4s · ↓ 288 tokens · thinking)',
    '  › ▸ bypass permissions on (shift+tab to cycle · esc to interrupt)',
  ].join('\n');
  const summary = formatTerminalSummary(tuiDump);
  check('丢弃 TUI 状态行与用户 prompt 回显',
    !/Thought for|Sweeping|bypass permissions|❯|^›/m.test(summary), summary);
  check('● 段落标题转加粗小标题', summary.startsWith('**最后一次 commit:**'), summary.slice(0, 80));
  check('• 项目符号转成 markdown 列表', summary.includes('- SHA: 9b3efb7b'), summary);
  check('保留正文与编号列表', summary.includes('改动内容: 心跳值新增了负载后缀')
    && summary.includes('1. ClusterMembership.addressOf'), summary);
  check('摘要限制行数并保留尾部', formatTerminalSummary(
    Array.from({ length: 40 }, (_, i) => `line-${i}`).join('\n'), 1500, 5,
  ) === 'line-35\nline-36\nline-37\nline-38\nline-39');
  check('摘要限制字符数并标记截断', (() => {
    const r = formatTerminalSummary('x'.repeat(3000), 100, 100);
    return r === '…\n' + 'x'.repeat(100);
  })());

  console.log('activate');
  // 预置一条旧 agent 型绑定，验证激活时自动降级为 terminal 型并保留 terminalId
  store.set('wecom.bindings', [{
    botKey: 'default', chatKey: 'single:legacy-agent', workspaceId: 'ws-a', workspaceName: 'fix-login-bug',
    shortCode: 1, terminalId: 't-a', target: { kind: 'agent', agent: 'claude', sessionId: 'old-sess' },
    createdAt: 1, createdBy: 'panel',
  }]);
  await activate(orca);
  check('注册了面板处理器', handlers.panel.has('bridge.state') && handlers.panel.has('bridge.action'));
  check('注册了 4 条命令', handlers.commands.size === 4, `实际 ${handlers.commands.size}`);
  check('订阅了 3 个事件', ['workspace.created', 'workspace.removed', 'agent.status.changed'].every((e) => handlers.events.has(e)));
  const migrated = (await request('bridge.state')).bindings.find((b) => b.chatKey === 'single:legacy-agent');
  check('旧 agent 绑定迁移为 terminal 型', migrated?.target?.kind === 'terminal', JSON.stringify(migrated?.target));
  check('迁移保留已回填的 terminalId', migrated?.terminalId === 't-a' && migrated?.target?.terminalId === 't-a', JSON.stringify(migrated));
  check('迁移清掉 sessionId', !migrated?.target?.sessionId, JSON.stringify(migrated?.target));

  console.log('配置与连接');
  // v1.1.0：迁移会给全新配置建一个空 default bot → 用 updateBot 填 BotID
  const added = await act('updateBot', { key: 'default', label: '工作助手', botId: 'bot-1' });
  check('updateBot 成功', added.ok === true, JSON.stringify(added));
  const bad = await act('saveBotSecret', { key: 'default', botSecret: 's3cret' });
  check('密钥库可用时保存 Secret 成功', bad.ok === true, JSON.stringify(bad));
  await act('saveConfig', {
    gateway: 'wss://openws.work.weixin.qq.com',
    heartbeatMs: 60,
  });
  const conn = await act('connect', { botKey: 'default' });
  await wait(160);   // 心跳间隔设为 60ms，等至少一次心跳发出
  check('连接返回 ok', conn.ok === true, JSON.stringify(conn));
  const sub = lastSent('aibot_subscribe');
  check('发出 aibot_subscribe', !!sub, '未捕获订阅帧');
  check('订阅带 bot_id 与 secret', sub?.body?.bot_id === 'bot-1' && sub?.body?.secret === 's3cret');
  check('订阅 req_id 以 aibot_subscribe 开头', String(sub?.headers?.req_id ?? '').startsWith('aibot_subscribe'));

  const state = await request('bridge.state', undefined);
  check('无 cmd 的订阅回执也能进入 CONNECTED', state.status === 'CONNECTED', state.status);
  check('bots 数组含该 bot 且状态为 CONNECTED', state.bots?.find((b) => b.key === 'default')?.status === 'CONNECTED', JSON.stringify(state.bots));
  check('secretSet 按 botKey 索引', state.secretSet?.default === true, JSON.stringify(state.secretSet));

  const ping = lastSent('ping');
  check('心跳用 cmd=ping 且带 req_id', ping?.headers?.req_id?.startsWith('ping'), JSON.stringify(ping));

  console.log('绑定（单绑定 → 直接投递）');
  const emptyChat = await act('addBinding', { botKey: 'default', chatKey: '   ', workspaceId: 'ws-a' });
  check('会话标识为空时拒绝绑定', emptyChat.ok === false && /会话标识/.test(emptyChat.error ?? ''), JSON.stringify(emptyChat));
  const emptyWs = await act('addBinding', { botKey: 'default', chatKey: 'single:empty-ws', workspaceId: '' });
  check('worktree 为空时拒绝绑定', emptyWs.ok === false && /worktree/.test(emptyWs.error ?? ''), JSON.stringify(emptyWs));
  const add = await act('addBinding', { chatKey: 'group:g1', workspaceId: 'ws-a', workspaceName: 'fix-login-bug' });
  check('绑定成功', add.ok === true, JSON.stringify(add));
  check('自动选中终端 t-a', (await request('bridge.state')).bindings[0].terminalId === 't-a');

  const before = sentText.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback',
    headers: { req_id: 'req-1' },
    body: {
      msgid: 'in-1', msgtype: 'text', chattype: 'group', chatid: 'g1',
      from: { userid: 'u1' }, text: { content: '@Orca机器人 跑一下单测' },
    },
  }) });
  await wait(30);
  check('消息已注入终端', sentText.length === before + 1);
  check('@前缀被剥离', sentText.at(-1)?.text === '跑一下单测', sentText.at(-1)?.text);
  check('sendText 带 enter', sentText.at(-1)?.enter === true);
  const resp = lastSent('aibot_respond_msg');
  check('回执透传 req_id', resp?.headers?.req_id === 'req-1');
  check('回复体是 stream 结构', resp?.body?.msgtype === 'stream' && typeof resp?.body?.stream?.id === 'string',
    JSON.stringify(resp?.body));
  check('回复体 finish=true', resp?.body?.stream?.finish === true);
  check('回复内容为投递回执', /已投递到/.test(resp?.body?.stream?.content ?? ''), resp?.body?.stream?.content);

  console.log('重复回调去重');
  const dupBefore = sentText.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'req-1b' },
    body: { msgid: 'in-1', msgtype: 'text', chattype: 'group', chatid: 'g1', from: { userid: 'u1' }, text: { content: '重复' } },
  }) });
  await wait(20);
  check('同 msgid 不重复注入', sentText.length === dupBefore);

  console.log('跨 worktree 下行（聚焦兜底）');
  const add2 = await act('addBinding', { chatKey: 'single:u1', workspaceId: 'ws-b', workspaceName: 'vue-spa-migration' });
  check('第二条绑定成功', add2.ok === true);
  activeWs = 'ws-a';
  const inj = await act('testInject', { chatKey: 'single:u1', workspaceId: 'ws-b' });
  check('非前台 worktree 注入成功', inj.ok === true, JSON.stringify(inj));
  check('通过 focus 路径', inj.via === 'focus', inj.via);
  check('focus 后活跃 worktree 变为 ws-b', activeWs === 'ws-b', activeWs);

  console.log('关闭自动切焦点后应拒绝');
  await act('saveConfig', { stealFocus: false });
  activeWs = 'ws-a';
  const inj2 = await act('testInject', { chatKey: 'single:u1', workspaceId: 'ws-b' });
  check('stealFocus=false 时拒绝并给出原因', inj2.ok === false && /不在前台/.test(inj2.error ?? ''), JSON.stringify(inj2));
  await act('saveConfig', { stealFocus: true });

  console.log('上行推送（agent done）');
  const pushesBefore = sentFrames.filter((f) => f.cmd === 'aibot_send_msg').length;
  emit('agent.status.changed', {
    workspaceId: 'raw-ws-b', workspaceListId: 'ws-b', paneKey: 'tab:1', terminalId: 't-b',
    title: 'agent-b', state: 'done', receivedAt: Date.now(),
    mainAgent: { state: 'done', outcome: 'success', stateStartedAt: Date.now() },
  });
  await wait(60);
  const pushes = sentFrames.filter((f) => f.cmd === 'aibot_send_msg');
  check('产生一次推送', pushes.length === pushesBefore + 1, `${pushesBefore} → ${pushes.length}`);
  const pushBody = pushes.at(-1)?.body ?? {};
  const content = pushBody?.markdown?.content ?? '';
  check('推送体是 markdown', pushBody.msgtype === 'markdown' && typeof pushBody.markdown?.content === 'string',
    JSON.stringify(pushBody).slice(0, 160));
  check('推送含 worktree 名', content.includes('vue-spa-migration'), content);
  check('推送含状态文案', content.includes('已完成'), content);
  check('推送带终端输出摘要', content.includes('Tests: 12 passed'), content);
  check('摘要带「结果摘要」小标题', content.includes('**结果摘要**'), content.slice(0, 200));
  check('done 用状态化 markdown 标题', content.startsWith('## ✅ vue-spa-migration · 已完成'), content.slice(0, 80));
  check('摘要不使用 markdown 引用前缀', !content.includes('> Tests: 12 passed'), content);
  check('worktree 名在前 80 字符（引用定位前提）',
    content.replace(/\s+/g, ' ').trim().slice(0, 80).includes('vue-spa-migration'));
  check('自定义状态模板可覆盖内置模板', await (async () => {
    await act('saveConfig', { templates: { done: 'CUSTOM {{workspace}}|{{state}}|{{summary}}' } });
    emit('agent.status.changed', {
      workspaceId: 'raw-ws-a', workspaceListId: 'ws-a', paneKey: 'tab:2', terminalId: 't-a',
      title: 'agent-a', state: 'done', receivedAt: Date.now(),
      mainAgent: { state: 'done', outcome: 'success', stateStartedAt: Date.now() },
    });
    await wait(40);
    const c = [...sentFrames].reverse().find((f) => f.cmd === 'aibot_send_msg')?.body?.markdown?.content ?? '';
    await act('saveConfig', { templates: {} });
    return c.startsWith('CUSTOM fix-login-bug|已完成|');
  })());
  check('单聊统一用 chatid（=userid）', pushBody.chatid === 'u1', JSON.stringify(pushBody.chatid));
  check('不再使用 touser 字段', !('touser' in pushBody) && !('chat_id' in pushBody));

  console.log('上行推送（agent running 带当前进展）');
  await act('saveConfig', { push: { workspaceCreated: true, agentDone: true, agentRunning: true } });
  const runningBefore = sentFrames.filter((f) => f.cmd === 'aibot_send_msg').length;
  emit('agent.status.changed', {
    workspaceId: 'raw-ws-b', workspaceListId: 'ws-b', paneKey: 'tab:9', terminalId: 't-b',
    title: 'agent-b', state: 'working', receivedAt: Date.now(),
    mainAgent: { state: 'working', stateStartedAt: Date.now() },
  });
  await wait(60);
  const runningPush = sentFrames.filter((f) => f.cmd === 'aibot_send_msg');
  check('running 状态产生推送', runningPush.length === runningBefore + 1, `${runningBefore} → ${runningPush.length}`);
  const runningText = runningPush.at(-1)?.body?.markdown?.content ?? '';
  check('running 推送带「当前进展」而非「无终端输出」',
    runningText.includes('**当前进展**') && !runningText.includes('（无终端输出）'), runningText.slice(0, 200));
  check('running 推送带终端输出摘要', runningText.includes('Tests: 12 passed'), runningText.slice(0, 200));
  check('running 用状态化 markdown 标题', runningText.startsWith('## 🔄 vue-spa-migration · 执行中'), runningText.slice(0, 80));
  await act('saveConfig', { push: { workspaceCreated: true, agentDone: true, agentRunning: false } });

  console.log('Chat UI 同源正文推送（orca CLI 旁路）');
  // readChatUiReply 纯函数级用例
  cliMode = 'chat';
  cliCalls = [];
  const viaPaneKey = await readChatUiReply({ paneKey: 'pane-1', workspaceId: 'ws-b', name: 'vue-spa-migration', log: { warn() {} } });
  check('按 paneKey 命中并取到 Chat UI 正文', !!viaPaneKey?.text?.includes('来自 Chat UI'), JSON.stringify(viaPaneKey));
  check('CLI 先调 agent list --json', cliCalls[0] === 'agent list --json', cliCalls.join(' | '));
  const viaName = await readChatUiReply({ name: 'vue-spa-migration', log: { warn() {} } });
  check('无 paneKey 时按 worktree 名回退命中', !!viaName?.text);
  const noHit = await readChatUiReply({ paneKey: 'pane-unknown', name: '不存在', log: { warn() {} } });
  check('匹配不到返回 null（调用方回退终端）', noHit === null, JSON.stringify(noHit));

  cliMode = 'working';
  const working = await readChatUiReply({ paneKey: 'pane-1', name: 'vue-spa-migration', log: { warn() {} } });
  check('agent 未 done 时不取未完成正文', working === null, JSON.stringify(working));

  cliMode = 'read';
  cliCalls = [];
  const viaRead = await readChatUiReply({ paneKey: 'pane-1', name: 'vue-spa-migration', log: { warn() {} } });
  check('lastAssistantMessage 为空时用 agent read 取最后一条 assistant',
    !!viaRead?.text?.includes('agent read 回退') && viaRead.via === 'read', JSON.stringify(viaRead));
  check('agent read 带 orcaSessionId 与 limit', cliCalls[1] === 'agent read orca-1 --limit 8 --json', cliCalls.join(' | '));

  cliMode = 'fallback';
  const failed = await readChatUiReply({ paneKey: 'pane-1', log: { warn() {} } });
  check('CLI 不可用返回 null（不抛异常）', failed === null, JSON.stringify(failed));

  // 端到端：done 事件推送应直接带 Chat UI 正文，而不是终端的 Tests: 12 passed
  // 用全新 wsId 避开 5 秒同状态去重（ws-b:done 前面已推过）
  await act('addBinding', { botKey: 'default', chatKey: 'single:chatui', workspaceId: 'ws-chat', workspaceName: 'vue-spa-migration' });
  cliMode = 'chat';
  const chatPushBefore = sentFrames.filter((f) => f.cmd === 'aibot_send_msg').length;
  emit('agent.status.changed', {
    workspaceId: 'raw-ws-chat', workspaceListId: 'ws-chat', paneKey: 'pane-1', terminalId: 't-b',
    title: 'vue-spa-migration', state: 'done', receivedAt: Date.now(),
    mainAgent: { state: 'done', outcome: 'success', stateStartedAt: Date.now() },
  });
  await wait(60);
  const chatPush = sentFrames.filter((f) => f.cmd === 'aibot_send_msg');
  const chatText = chatPush.at(-1)?.body?.markdown?.content ?? '';
  check('chat 来源：done 产生推送', chatPush.length === chatPushBefore + 1, `${chatPushBefore} → ${chatPush.length}`);
  check('chat 来源：推送正文来自 Chat UI', chatText.includes('来自 Chat UI'), chatText.slice(0, 200));
  check('chat 来源：不再是终端 TUI 文本', !chatText.includes('Tests: 12 passed'), chatText.slice(0, 200));
  cliMode = 'fallback';

  console.log('引用回复路由（按内容匹配，因回执无 msgid）');
  const quoteBefore = sentText.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'req-2' },
    body: {
      msgid: 'in-2', msgtype: 'text', chattype: 'single',
      from: { userid: 'u1' }, text: { content: '再补一个用例' },
      quote: { text: { content: content } },
    },
  }) });
  await wait(40);
  check('引用消息注入到原 worktree 的终端', sentText.length === quoteBefore + 1 && sentText.at(-1)?.terminalId === 't-b',
    JSON.stringify(sentText.at(-1)));

  console.log('多绑定歧义消解（全新会话，无活跃指针）');
  // 用 group:g2 这个从未交互过的会话，才能真正走到第 ④ 级“歧义卡片”
  await act('addBinding', { chatKey: 'group:g2', workspaceId: 'ws-a', workspaceName: 'fix-login-bug' });
  await act('addBinding', { chatKey: 'group:g2', workspaceId: 'ws-b', workspaceName: 'vue-spa-migration' });
  const tableNotice = [...sentFrames].reverse().find((f) => f.cmd === 'aibot_send_msg')?.body?.markdown?.content ?? '';
  check('绑定变更推送短号清单', /绑定已更新/.test(tableNotice) && /2\. vue-spa-migration/.test(tableNotice), tableNotice);

  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'req-3' },
    body: { msgid: 'in-3', msgtype: 'text', chattype: 'group', chatid: 'g2', from: { userid: 'u1' }, text: { content: '新任务' } },
  }) });
  await wait(50);
  const askContent = [...sentFrames].reverse().find((f) => f.cmd === 'aibot_send_msg')?.body?.markdown?.content ?? '';
  check('回编号选择卡片', /回复编号选择/.test(askContent), askContent);

  const selBefore = sentText.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'req-4' },
    body: { msgid: 'in-4', msgtype: 'text', chattype: 'group', chatid: 'g2', from: { userid: 'u1' }, text: { content: '2' } },
  }) });
  await wait(40);
  check('选号本身不注入正文', sentText.length === selBefore);
  check('选号回执确认目标', /vue-spa-migration/.test(lastSent('aibot_respond_msg')?.body?.stream?.content ?? ''),
    lastSent('aibot_respond_msg')?.body?.stream?.content);

  console.log('进入会话欢迎语');
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_event_callback', headers: { req_id: 'ev-1' },
    body: { msgid: 'e-1', msgtype: 'event', chattype: 'single', from: { userid: 'u5' }, event: { eventtype: 'enter_chat' } },
  }) });
  await wait(40);
  const welcome = lastSent('aibot_respond_welcome_msg');
  check('回欢迎语且提示先绑定', welcome?.body?.msgtype === 'text' && /绑定/.test(welcome?.body?.text?.content ?? ''),
    JSON.stringify(welcome?.body));

  // 同 msgid 重复事件应被排重
  const welcomeCount = sentFrames.filter((f) => f.cmd === 'aibot_respond_welcome_msg').length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_event_callback', headers: { req_id: 'ev-1b' },
    body: { msgid: 'e-1', msgtype: 'event', chattype: 'single', from: { userid: 'u5' }, event: { eventtype: 'enter_chat' } },
  }) });
  await wait(30);
  check('事件按 msgid 排重', sentFrames.filter((f) => f.cmd === 'aibot_respond_welcome_msg').length === welcomeCount);

  console.log('模板卡片按钮绑定（event_key）');
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_event_callback', headers: { req_id: 'ev-2' },
    body: {
      msgid: 'e-2', msgtype: 'event', chattype: 'group', chatid: 'g3', from: { userid: 'u1' },
      event: { eventtype: 'template_card_event', event_key: 'bind:ws-c' },
    },
  }) });
  await wait(50);
  const g3 = (await request('bridge.state')).bindings.filter((b) => b.chatKey === 'group:g3');
  check('按钮 key 触发绑定', g3.length === 1 && g3[0].workspaceId === 'ws-c', JSON.stringify(g3));
  check('按钮绑定自动选终端', g3[0]?.terminalId === 't-c', g3[0]?.terminalId);
  check('按钮绑定有回执', /已绑定/.test(lastSent('aibot_respond_msg')?.body?.stream?.content ?? ''),
    lastSent('aibot_respond_msg')?.body?.stream?.content);

  console.log('未绑定会话');
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'req-5' },
    body: { msgid: 'in-5', msgtype: 'text', chattype: 'single', from: { userid: 'u9' }, text: { content: 'hi' } },
  }) });
  await wait(30);
  const noBind = lastSent('aibot_respond_msg')?.body?.stream?.content ?? '';
  check('提示尚未绑定', /尚未绑定/.test(noBind), noBind);

  console.log('仅 terminal 模式：绑定与投递（阶段④）');
  // 即使传了 targetKind='agent'，也一律按 terminal 型创建（兼容旧面板/CLI 调用）
  const termBind = await act('addBinding', {
    botKey: 'default', chatKey: 'single:agent-user', workspaceId: 'ws-a', workspaceName: 'fix-login-bug',
    targetKind: 'agent', agent: 'claude',
  });
  check('agent 参数被忽略，绑定仍成功', termBind.ok === true, JSON.stringify(termBind));
  let termBinding = (await request('bridge.state')).bindings.find((b) => b.chatKey === 'single:agent-user');
  check('落点一律为 terminal 型', termBinding?.target?.kind === 'terminal' && !!termBinding?.terminalId,
    JSON.stringify(termBinding));

  const launchedBefore = agentLaunches.length;
  const textBefore = sentText.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'agent-req-1' },
    body: {
      msgid: 'agent-in-1', msgtype: 'text', chattype: 'single',
      from: { userid: 'agent-user' }, text: { content: '帮我看下登录bug' },
    },
  }) });
  await wait(60);
  check('从不调用 agent.launch', agentLaunches.length === launchedBefore, JSON.stringify(agentLaunches));
  check('消息走 sendText 注入终端', sentText.length === textBefore + 1 && sentText.at(-1)?.text === '帮我看下登录bug',
    JSON.stringify(sentText.at(-1)));

  // 第二条同样直接注入，验证无 launch
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'agent-req-2' },
    body: {
      msgid: 'agent-in-2', msgtype: 'text', chattype: 'single',
      from: { userid: 'agent-user' }, text: { content: '继续' },
    },
  }) });
  await wait(40);
  check('后续消息仍不 launch', agentLaunches.length === launchedBefore);
  check('后续消息走 sendText', sentText.at(-1)?.text === '继续', JSON.stringify(sentText.at(-1)));

  // sessionId / agent 等旧参数同样被忽略
  const resumeBind = await act('addBinding', {
    botKey: 'default', chatKey: 'single:resume-user', workspaceId: 'ws-b', workspaceName: 'vue-spa-migration',
    targetKind: 'agent', agent: 'claude', sessionId: 'sess-1',
  });
  check('带旧 agent 参数的绑定成功', resumeBind.ok === true, JSON.stringify(resumeBind));
  const resumeBinding = (await request('bridge.state')).bindings.find((b) => b.chatKey === 'single:resume-user');
  check('旧 sessionId 不写入落点', resumeBinding?.target?.kind === 'terminal' && !resumeBinding?.target?.sessionId,
    JSON.stringify(resumeBinding?.target));
  const resumeBefore = agentResumes.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'resume-req-1' },
    body: {
      msgid: 'resume-in-1', msgtype: 'text', chattype: 'single',
      from: { userid: 'resume-user' }, text: { content: '接着上次做' },
    },
  }) });
  await wait(60);
  check('从不调用 agent.resume', agentResumes.length === resumeBefore, JSON.stringify(agentResumes));
  check('旧参数绑定也以 sendText 投递', sentText.at(-1)?.text === '接着上次做', JSON.stringify(sentText.at(-1)));

  console.log('多 bot 并行连接与隔离（阶段①②核心）');
  const noLabel = await act('addBot', { label: '', botId: 'bot-x' });
  check('名称为空时拒绝添加 bot', noLabel.ok === false && /名称/.test(noLabel.error ?? ''), JSON.stringify(noLabel));
  const noBotId = await act('addBot', { label: '无 ID', botId: '   ' });
  check('BotID 为空时拒绝添加 bot', noBotId.ok === false && /BotID/.test(noBotId.error ?? ''), JSON.stringify(noBotId));
  const addCi = await act('addBot', { key: 'ci', label: 'CI 通知', botId: 'bot-ci' });
  check('新增第二个 bot 成功', addCi.ok === true, JSON.stringify(addCi));
  const ciSecret = await act('saveBotSecret', { key: 'ci', botSecret: 'ci-s3cret' });
  check('第二 bot 独立 Secret 保存成功', ciSecret.ok === true, JSON.stringify(ciSecret));
  check('两 bot Secret 各自分键', secrets.get('wecom.botSecret.default') === 's3cret' && secrets.get('wecom.botSecret.ci') === 'ci-s3cret');

  const connCi = await act('connect', { botKey: 'ci' });
  await wait(30);
  check('第二 bot 连接成功', connCi.ok === true, JSON.stringify(connCi));
  const st2 = await request('bridge.state');
  check('两个 bot 同时 CONNECTED', st2.bots?.length === 2 && st2.bots.every((b) => b.status === 'CONNECTED'), JSON.stringify(st2.bots));
  check('每个 bot 各自发出订阅帧', !!wsByBot.get('bot-1') && !!wsByBot.get('bot-ci'), [...wsByBot.keys()].join(','));
  const subCi = sentFrames.find((f) => f.cmd === 'aibot_subscribe' && f.body?.bot_id === 'bot-ci');
  check('CI bot 订阅带自己的 secret', subCi?.body?.secret === 'ci-s3cret');

  const auto1 = await act('addBot', { label: '自动一', botId: 'bot-auto-1', botSecret: 'auto1-s3cret' });
  check('未传 key 时自动生成 bot1', auto1.ok === true && auto1.key === 'bot1', JSON.stringify(auto1));
  check('addBot 一次性保存 Secret', secrets.get('wecom.botSecret.bot1') === 'auto1-s3cret');
  check('一次性保存后 secretSet 可见', (await request('bridge.state')).secretSet?.bot1 === true);
  const auto2 = await act('addBot', { label: '自动二', botId: 'bot-auto-2' });
  check('自动生成 key 递增为 bot2', auto2.ok === true && auto2.key === 'bot2', JSON.stringify(auto2));
  check('Secret 留空时不写入', secrets.get('wecom.botSecret.bot2') == null);
  const autoDup = await act('addBot', { key: 'bot1', label: '重复', botId: 'x' });
  check('显式重复 key 仍被拒绝', autoDup.ok === false, JSON.stringify(autoDup));

  // 同一 chat 在 default 下已绑 ws-a/ws-b，CI bot 下绑定互不串
  const ciBind = await act('addBinding', { botKey: 'ci', chatKey: 'group:g1', workspaceId: 'ws-c', workspaceName: 'stream-sdk-docs' });
  check('CI bot 下同会话可独立绑定', ciBind.ok === true, JSON.stringify(ciBind));
  const st3 = await request('bridge.state');
  const dBindings = st3.bindings.filter((b) => b.botKey === 'default' && b.chatKey === 'group:g1');
  const ciBindings = st3.bindings.filter((b) => b.botKey === 'ci' && b.chatKey === 'group:g1');
  check('default 下绑定数不受 CI 影响', dBindings.length === 1 && dBindings[0].workspaceId === 'ws-a', `default=${dBindings.length}`);
  check('CI 下只有自己的绑定', ciBindings.length === 1 && ciBindings[0].workspaceId === 'ws-c', JSON.stringify(ciBindings));
  check('两个 bot 的短号互不冲突', ciBindings[0].shortCode === 1 && dBindings.some((b) => b.shortCode === 1));

  // 来源 bot 由连接层注入：CI 连接收到消息，只投到 CI 的 ws-c，不碰 default 的 ws-a/ws-b
  const beforeMulti = sentText.length;
  const ciWs = wsByBot.get('bot-ci');
  ciWs.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'ci-req-1' },
    body: { msgid: 'ci-in-1', msgtype: 'text', chattype: 'group', chatid: 'g1', from: { userid: 'u1' }, text: { content: 'CI 任务' } },
  }) });
  await wait(40);
  check('CI 消息只注入自己的绑定终端 ws-c', sentText.length === beforeMulti + 1 && sentText.at(-1)?.terminalId === 't-c', JSON.stringify(sentText.at(-1)));
  const ciResp = [...sentFrames].reverse().find((f) => f.cmd === 'aibot_respond_msg');
  check('CI 回执走 CI 连接（req_id 透传）', ciResp?.headers?.req_id === 'ci-req-1');

  // 跨 bot 指纹隔离：default 下推过的内容，用 CI bot 引用不应命中
  const cross = await act('debugResolveQuote', { botKey: 'ci', text: 'vue-spa-migration · 已完成' });
  check('跨 bot 引用指纹不串线', cross.workspaceId === null || cross.workspaceId === undefined, JSON.stringify(cross));

  console.log('群聊只响应 @本机器人（aibotid 归属校验）');
  const respCount = () => sentFrames.filter((f) => f.cmd === 'aibot_respond_msg').length;
  // CI 连接收到归属 default 的群消息 → 静默忽略（不注入、不回执）
  const wrongBefore = sentText.length, wrongRespBefore = respCount();
  ciWs.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'ci-wrong-req' },
    body: { msgid: 'ci-wrong-msgid', aibotid: 'bot-1', msgtype: 'text', chattype: 'group', chatid: 'g1', from: { userid: 'u1' }, text: { content: '@CI通知 跨bot消息' } },
  }) });
  await wait(30);
  check('群聊归属其他 bot 时不注入', sentText.length === wrongBefore, `注入数 ${wrongBefore}→${sentText.length}`);
  check('群聊归属其他 bot 时不回执', respCount() === wrongRespBefore);

  // CI 连接收到归属自己的群消息 → 正常注入
  const ownBefore = sentText.length;
  ciWs.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'ci-own-req' },
    body: { msgid: 'ci-own-msgid', aibotid: 'bot-ci', msgtype: 'text', chattype: 'group', chatid: 'g1', from: { userid: 'u1' }, text: { content: '@CI通知 正常消息' } },
  }) });
  await wait(30);
  check('群聊归属本 bot 时正常注入', sentText.length === ownBefore + 1 && sentText.at(-1)?.terminalId === 't-c', JSON.stringify(sentText.at(-1)));

  // 单聊不校验 aibotid（CI 下无 single 绑定 → 走未绑定引导回执）
  const singleRespBefore = respCount();
  ciWs.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'ci-single-req' },
    body: { msgid: 'ci-single-msgid', aibotid: 'bot-1', msgtype: 'text', chattype: 'single', from: { userid: 'u1' }, text: { content: '单聊消息' } },
  }) });
  await wait(30);
  check('单聊不校验 aibotid（仍有回执）', respCount() === singleRespBefore + 1);

  // 关闭开关后：归属其他 bot 的群消息也处理
  await act('saveConfig', { groupMentionOnly: false });
  const offBefore = sentText.length;
  ciWs.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'ci-off-req' },
    body: { msgid: 'ci-off-msgid', aibotid: 'bot-1', msgtype: 'text', chattype: 'group', chatid: 'g1', from: { userid: 'u1' }, text: { content: '开关关闭后' } },
  }) });
  await wait(30);
  check('关闭开关后跨 bot 群消息仍处理', sentText.length === offBefore + 1);
  await act('saveConfig', { groupMentionOnly: true });

  // terminal 绑定 terminalId 为空时，完成事件仍从该 worktree 的终端兜底读摘要并回填
  const agentBindNoTid = await act('addBinding', {
    botKey: 'default', chatKey: 'single:agent-notid', workspaceId: 'ws-c',
    workspaceName: 'stream-sdk-docs', terminalId: '',
  });
  check('无 terminalId 的终端绑定创建成功', agentBindNoTid.ok === true, JSON.stringify(agentBindNoTid));
  check('默认选中该 worktree 的第一个终端并回传', agentBindNoTid.terminalId === 't-c', JSON.stringify(agentBindNoTid));
  const beforeAgentPush = sentFrames.filter((f) => f.cmd === 'aibot_send_msg').length;
  emit('agent.status.changed', {
    workspaceId: 'raw-ws-c', workspaceListId: 'ws-c', paneKey: 'chat:1',
    title: 'agent-c', state: 'done', receivedAt: Date.now(),
    mainAgent: { state: 'done', outcome: 'success', stateStartedAt: Date.now() },
  });
  await wait(60);
  const afterAgentPush = sentFrames.filter((f) => f.cmd === 'aibot_send_msg');
  check('无 terminalId 仍产生推送', afterAgentPush.length > beforeAgentPush);
  const agentPushText = afterAgentPush.at(-1)?.body?.markdown?.content ?? '';
  check('无 terminalId 仍读到终端摘要', agentPushText.includes('Tests: 12 passed'), agentPushText.slice(0, 140));
  const agentState2 = await request('bridge.state');
  const agentRow = agentState2.bindings.find((b) => b.chatKey === 'single:agent-notid');
  check('兜底读终端后回填 terminalId', agentRow?.terminalId === 't-c' && agentRow?.target?.terminalId === 't-c', JSON.stringify(agentRow));

  // 断开其中一个 bot，另一个不受影响
  await act('disconnect', { botKey: 'ci' });
  const st4 = await request('bridge.state');
  check('断开 CI 后 default 仍 CONNECTED',
    st4.bots?.find((b) => b.key === 'default')?.status === 'CONNECTED' && st4.bots?.find((b) => b.key === 'ci')?.status === 'DISCONNECTED',
    JSON.stringify(st4.bots));

  // Orca 1.4.x 事件 payload：workspaceId 才是 workspace.list 的 id（复合 worktree id），
  // workspaceListId 是内部 identity 串（identity:wt2:local:<uuid>）。两个字段都不能定向依赖。
  await act('addBinding', {
    botKey: 'default', chatKey: 'single:u-shape', workspaceId: 'ws-b',
    workspaceName: 'vue-spa-migration', terminalId: 't-b',
  });
  const shapePushBefore = sentFrames.filter((f) => f.cmd === 'aibot_send_msg').length;
  emit('agent.status.changed', {
    workspaceId: 'ws-b', workspaceListId: 'identity:wt2:local:e87134bb-f8a1-4d6b-aaab-237451b0e67a',
    paneKey: 'tab:1', terminalId: 't-b', title: 'agent-b', state: 'blocked', receivedAt: Date.now(),
    mainAgent: { state: 'blocked', stateStartedAt: Date.now() },
  });
  await wait(60);
  const shapePushes = sentFrames.filter((f) => f.cmd === 'aibot_send_msg').slice(shapePushBefore);
  check('1.4.x payload：workspaceId 对上绑定时仍推送', shapePushes.length > 0, `${shapePushBefore} → ${shapePushBefore + shapePushes.length}`);
  check('1.4.x payload：推到 ws-b 的绑定会话', shapePushes.some((f) => f.body?.chatid === 'u-shape'),
    JSON.stringify(shapePushes.map((f) => f.body?.chatid)));
  const shapeText = shapePushes.at(-1)?.body?.markdown?.content ?? '';
  check('1.4.x payload：推送含正确的 worktree 名', shapeText.includes('vue-spa-migration'), shapeText.slice(0, 120));
  emit('workspace.removed', {
    workspaceId: 'ws-b', workspaceListId: 'identity:wt2:local:e87134bb-f8a1-4d6b-aaab-237451b0e67a',
    path: 'C:/repo/wt-b',
  });
  await wait(60);
  const shapeState = await request('bridge.state');
  check('1.4.x payload：workspace.removed 能解除绑定',
    shapeState.bindings.some((b) => b.chatKey === 'single:u-shape') === false && shapeState.bindings.some((b) => b.chatKey === 'single:u1') === false,
    JSON.stringify(shapeState.bindings.map((b) => `${b.chatKey}@${b.workspaceId}`)));

  deactivate();
  await wait(10);
  console.log(`\n${pass} passed, ${fail} failed`);
  process.exit(fail > 0 ? 1 : 0);
}

main().catch((e) => { console.error('smoke crashed:', e); process.exit(1); });
