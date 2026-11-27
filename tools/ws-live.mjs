// 真实网关连通性自检（用无效凭证，只验证握手 + 帧收发，不涉及真实 Secret）
import { MiniWebSocket } from '../lib/ws-client.mjs';

const t0 = Date.now();
const ws = new MiniWebSocket('wss://openws.work.weixin.qq.com');
let got = false;

ws.onopen = () => {
  console.log(`握手成功（${Date.now() - t0}ms），发送 aibot_subscribe（无效凭证）`);
  ws.send(JSON.stringify({
    cmd: 'aibot_subscribe',
    headers: { req_id: 'aibot_subscribe-selftest' },
    body: { bot_id: 'invalid-bot-id-for-test', secret: 'invalid-secret' },
  }));
};
ws.onmessage = (ev) => {
  got = true;
  console.log('收到服务端帧（证明收发链路通）：', String(ev.data).slice(0, 200));
  ws.close(1000, 'done');
};
ws.onerror = (e) => console.log('error:', e?.message ?? e);
ws.onclose = (e) => {
  console.log(`closed code=${e.code} wasClean=${e.wasClean} 用时 ${Date.now() - t0}ms`);
  process.exit(got ? 0 : 2);
};
setTimeout(() => { console.log('超时：未收到任何帧'); ws.close(); }, 12000);
