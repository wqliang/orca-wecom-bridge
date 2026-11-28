// 端到端冒烟测试：假 Orca 宿主 + 假 WebSocket，验证 worker 的真实调用链。
//   node tools/worker.smoke.mjs
//
// 覆盖：
//   1. activate() 注册面板处理器 / 命令 / 事件
//   2. aibot_subscribe → CONNECTED（含心跳帧）
//   3. 企微消息 → 终端注入；目标不在前台时走 terminal.focus 再注入
//   4. agent.status.changed(done) → aibot_send_msg 推送，且 msgid 入索引
//   5. 引用该 msgid 回复 → 路由回同一 worktree

import activate, { deactivate, setSocketImpl } from '../main.mjs';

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
  console.log('activate');
  await activate(orca);
  check('注册了面板处理器', handlers.panel.has('bridge.state') && handlers.panel.has('bridge.action'));
  check('注册了 4 条命令', handlers.commands.size === 4, `实际 ${handlers.commands.size}`);
  check('订阅了 3 个事件', ['workspace.created', 'workspace.removed', 'agent.status.changed'].every((e) => handlers.events.has(e)));

  console.log('配置与连接');
  // v1.1.0：迁移会给全新配置建一个空 default bot → 用 updateBot 填 BotID
  const added = await act('updateBot', { key: 'default', label: '工作助手', botId: 'bot-1' });
  check('updateBot 成功', added.ok === true, JSON.stringify(added));
  const bad = await act('saveBotSecret', { key: 'default', botSecret: 's3cret' });
  check('密钥库可用时保存 Secret 成功', bad.ok === true, JSON.stringify(bad));
  await act('saveConfig', {
    gateway: 'wss://openws.work.weixin.qq.com',
    template: '{{workspace}} · {{state}}\n{{summary}}',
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
  check('单聊统一用 chatid（=userid）', pushBody.chatid === 'u1', JSON.stringify(pushBody.chatid));
  check('不再使用 touser 字段', !('touser' in pushBody) && !('chat_id' in pushBody));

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

  console.log('agent 型绑定（阶段④）');
  // 用全新会话 single:agent-user，绑定为 agent 型（target.kind='agent'）
  const agentBind = await act('addBinding', {
    botKey: 'default', chatKey: 'single:agent-user', workspaceId: 'ws-a', workspaceName: 'fix-login-bug',
    targetKind: 'agent', agent: 'claude',
  });
  check('agent 型绑定成功', agentBind.ok === true, JSON.stringify(agentBind));
  let agentBinding = (await request('bridge.state')).bindings.find((b) => b.chatKey === 'single:agent-user');
  check('绑定落点标记为 agent 型', agentBinding?.target?.kind === 'agent' && !agentBinding?.terminalId, JSON.stringify(agentBinding?.target));

  const launchBefore = agentLaunches.length;
  const agentTextBefore = sentText.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'agent-req-1' },
    body: {
      msgid: 'agent-in-1', msgtype: 'text', chattype: 'single',
      from: { userid: 'agent-user' }, text: { content: '帮我看下登录bug' },
    },
  }) });
  await wait(60);
  check('首次投递触发 agent.launch', agentLaunches.length === launchBefore + 1, JSON.stringify(agentLaunches.at(-1)));
  check('agent.launch 带 workspace/agent/prompt', agentLaunches.at(-1)?.workspaceId === 'ws-a'
    && agentLaunches.at(-1)?.agent === 'claude' && agentLaunches.at(-1)?.prompt === '帮我看下登录bug',
    JSON.stringify(agentLaunches.at(-1)));
  check('首条 prompt 不重复 sendText', sentText.length === agentTextBefore);
  agentBinding = (await request('bridge.state')).bindings.find((b) => b.chatKey === 'single:agent-user');
  check('launch 后 terminalId 回填绑定', agentBinding?.terminalId === agentLaunches.at(-1)?.terminalId, JSON.stringify(agentBinding));

  // 第二条消息走已回填的 terminalId，不再 launch
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'agent-req-2' },
    body: {
      msgid: 'agent-in-2', msgtype: 'text', chattype: 'single',
      from: { userid: 'agent-user' }, text: { content: '继续' },
    },
  }) });
  await wait(40);
  check('后续消息不再 launch', agentLaunches.length === launchBefore + 1);
  check('后续消息走 sendText 注入代管终端', sentText.at(-1)?.terminalId === agentLaunches.at(-1)?.terminalId && sentText.at(-1)?.text === '继续',
    JSON.stringify(sentText.at(-1)));

  // sessionId 恢复历史会话
  const resumeBind = await act('addBinding', {
    botKey: 'default', chatKey: 'single:resume-user', workspaceId: 'ws-b', workspaceName: 'vue-spa-migration',
    targetKind: 'agent', agent: 'claude', sessionId: 'sess-1',
  });
  check('带 sessionId 的 agent 绑定成功', resumeBind.ok === true, JSON.stringify(resumeBind));
  const resumeBefore = agentResumes.length;
  incoming.onmessage({ data: JSON.stringify({
    cmd: 'aibot_msg_callback', headers: { req_id: 'resume-req-1' },
    body: {
      msgid: 'resume-in-1', msgtype: 'text', chattype: 'single',
      from: { userid: 'resume-user' }, text: { content: '接着上次做' },
    },
  }) });
  await wait(60);
  check('带 sessionId 首次走 agent.resume', agentResumes.length === resumeBefore + 1 && agentResumes.at(-1)?.sessionId === 'sess-1',
    JSON.stringify(agentResumes.at(-1)));
  check('resume 后消息以 sendText 投递', sentText.at(-1)?.text === '接着上次做', JSON.stringify(sentText.at(-1)));

  console.log('多 bot 并行连接与隔离（阶段①②核心）');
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

  // 断开其中一个 bot，另一个不受影响
  await act('disconnect', { botKey: 'ci' });
  const st4 = await request('bridge.state');
  check('断开 CI 后 default 仍 CONNECTED',
    st4.bots?.find((b) => b.key === 'default')?.status === 'CONNECTED' && st4.bots?.find((b) => b.key === 'ci')?.status === 'DISCONNECTED',
    JSON.stringify(st4.bots));

  deactivate();
  await wait(10);
  console.log(`\n${pass} passed, ${fail} failed`);
  process.exit(fail > 0 ? 1 : 0);
}

main().catch((e) => { console.error('smoke crashed:', e); process.exit(1); });
