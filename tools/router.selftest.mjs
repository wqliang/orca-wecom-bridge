// 纯逻辑自测：不依赖 Orca 宿主，直接跑 `node tools/router.selftest.mjs`
// 覆盖 design.md §5.2.1 的路由优先级，以及行内文本处理（@前缀剥离、4096 截断）。

import {
  parseTarget, stripMentions, resolveRoute, clampText, groupOf, selectionText, Deduper,
} from '../main.mjs';

let pass = 0;
let fail = 0;
const eq = (name, actual, expected) => {
  const a = JSON.stringify(actual);
  const e = JSON.stringify(expected);
  if (a === e) { pass++; console.log(`  ok   ${name}`); }
  else { fail++; console.log(`  FAIL ${name}\n       got ${a}\n       want ${e}`); }
};

const b = (shortCode, workspaceName, workspaceId) => ({
  chatKey: 'group:g1', shortCode, workspaceName, workspaceId, terminalId: `t-${shortCode}`,
});

// ---- stripMentions / parseTarget ------------------------------------------
console.log('stripMentions');
eq('剥离单个 @机器人', stripMentions('@Orca机器人 请跑测试'), '请跑测试');
eq('剥离 @ 与非 ASCII', stripMentions('@小助手 #2 重跑'), '#2 重跑');
eq('无 @ 不动', stripMentions('#1 部署'), '#1 部署');
eq('空串安全', stripMentions(null), '');

console.log('parseTarget');
eq('短号前缀', parseTarget('#2 重跑测试'), { name: undefined, shortCode: 2, text: '重跑测试' });
eq('名字前缀', parseTarget('[fix-login-bug] 继续'), { name: 'fix-login-bug', shortCode: undefined, text: '继续' });
eq('无前缀', parseTarget('帮我看看 CI'), { text: '帮我看看 CI' });
eq('@ + 短号组合', parseTarget('@bot #1 停一下'), { name: undefined, shortCode: 1, text: '停一下' });

// ---- resolveRoute ---------------------------------------------------------
const two = [b(1, 'fix-login-bug', 'ws-a'), b(2, 'vue-spa-migration', 'ws-b')];
const state = { activeWorkspaceId: 'ws-b' };

console.log('resolveRoute');
eq('零绑定 → none', resolveRoute({ bindings: [], parsed: parseTarget('x'), chatState: {} }), { none: true });
eq('单绑定直投（忽略前缀歧义）',
  resolveRoute({ bindings: [two[0]], parsed: parseTarget('#9 随便'), chatState: {} }).via, 'single');
eq('短号命中优先级最高',
  resolveRoute({ bindings: two, parsed: parseTarget('#2 干活'), chatState: state, quotedWorkspaceId: 'ws-a' }).via, 'shortcode');
eq('名字前缀命中',
  resolveRoute({ bindings: two, parsed: parseTarget('[vue-spa-migration] 干活'), chatState: state }).binding.workspaceId, 'ws-b');
eq('引用回复命中',
  resolveRoute({ bindings: two, parsed: parseTarget('接着改'), chatState: {}, quotedWorkspaceId: 'ws-a' }).via, 'quote');
eq('活跃指针兜底',
  resolveRoute({ bindings: two, parsed: parseTarget('接着改'), chatState: state }).via, 'active');
eq('全失败 → 歧义卡片',
  Object.keys(resolveRoute({ bindings: two, parsed: parseTarget('新任务'), chatState: {} })), ['ambiguous']);
eq('引用指向未绑定的 worktree → 回落活跃',
  resolveRoute({ bindings: two, parsed: parseTarget('接着改'), chatState: state, quotedWorkspaceId: 'ws-z' }).via, 'active');
eq('前缀剥离后正文干净',
  resolveRoute({ bindings: two, parsed: parseTarget('#1 只留这句'), chatState: {} }).text, '只留这句');

// ---- clampText（terminal.sendText 上限 4096）-------------------------------
console.log('clampText');
eq('短文本不截断', clampText('hello'), { text: 'hello', truncated: false });
eq('超长截断到 4000', clampText('x'.repeat(5000)).text.length, 4000);
eq('超长标记 truncated', clampText('x'.repeat(5000)).truncated, true);
eq('null 安全', clampText(null), { text: '', truncated: false });

// ---- groupOf（真实枚举 working|blocked|waiting|done）---------------------
console.log('groupOf');
eq('working → running', groupOf('working'), 'running');
eq('done → done', groupOf('done'), 'done');
eq('blocked → blocked', groupOf('blocked'), 'blocked');
eq('waiting → waiting', groupOf('waiting'), 'waiting');
eq('未知 → other', groupOf('whatever'), 'other');

// ---- Deduper -------------------------------------------------------------
console.log('Deduper');
const d = new Deduper(60000);
eq('首见放行', d.seenOnce('m1'), true);
eq('重复拦截', d.seenOnce('m1'), false);
eq('不同 msgid 放行', d.seenOnce('m2'), true);
eq('无 msgid 放行', d.seenOnce(undefined), true);

// ---- selectionText -------------------------------------------------------
console.log('selectionText');
eq('列出编号与名字', selectionText(two).includes('2. vue-spa-migration'), true);

console.log(`\n${pass} passed, ${fail} failed`);
if (fail > 0) process.exit(1);
