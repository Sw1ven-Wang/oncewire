// 跨节点探针：每个有序节点对 (承载节点, 客户端节点) 测 建群 + 加入 + 收消息
import { user, group, until } from './lib/tn.mjs';
const port = n => `http://127.0.0.1:${+(process.env.PORT0 || 6081) + n}`; let bad = 0;
await Promise.all([0, 1, 2].flatMap(m => [0, 1, 2].filter(n => n !== m).map(async n => {
  let r; try { const o = await user('carol', port(m)), c = await user('bob', port(n)); const g = await group(o, [c]);
    const x = await o.pub(g, 'p'); await until(() => c.data.find(d => d.topic === g && d.seq === x.params.seq), 3000, 'delivery'); r = 'ok'; } catch (e) { r = e.message; bad++; }
  console.log(`master ${m} client ${n}: ${r}`); })));
process.exit(bad ? 1 : 0);
