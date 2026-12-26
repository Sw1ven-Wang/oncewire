// M0：在原版上做冒烟，并复现“服务端已提交、确认丢失、客户端重试”。
// 运行：PROJECT=tinode-lab-base BASE=http://127.0.0.1:6070 node tests/m0/baseline.mjs
import { user, group, sql, sleep, cmid, CMID } from '../lib/tn.mjs';
const log = (...a) => console.log(...a);
const [alice, bob, carol] = await Promise.all(['alice', 'bob', 'carol'].map(u => user(u)));
const g = await group(alice, [bob, carol], '基线群');
log('SMOKE group', g, 'created; members joined');
let c = await alice.pub(g, 'hello'); log('SMOKE group pub', c.code, c.params);
await alice.sub(bob.uid); await bob.sub(alice.uid);
c = await alice.pub(bob.uid, 'p2p hi'); log('SMOKE p2p pub', c.code); await sleep(300);
log('SMOKE bob got p2p', bob.data.some(d => d.topic === alice.uid));
const rows = () => sql(`SELECT CONCAT((SELECT COUNT(*) FROM messages WHERE topic='${g}'),' rows, topic.seqid=',(SELECT seqid FROM topics WHERE name='${g}'))`);
log('BEFORE', rows());
const head = { [CMID]: cmid() };
const dropped = [];
alice.dropAck = ctrl => ctrl.params?.seq && (dropped.push(ctrl.params.seq), true);
await alice.pub(g, '丢确认', head, 700).catch(e => log('EVENT first attempt:', e.message));
alice.dropAck = () => false;
c = await alice.pub(g, '丢确认', head); log('EVENT retry reached server, ack', c.code, 'seq', c.params.seq);
await sleep(400);
log('EVENT dropped ack seqs', dropped);
log('EVENT bob received copies:', bob.data.filter(d => d.head?.[CMID] === head[CMID]).map(d => d.seq));
log('AFTER ', rows());
alice.close(); const again = await user('alice'); await again.sub(g);
const h = await again.history(g); log('RELOGIN history seqs', h.map(d => d.seq).sort((a, b) => a - b), 'head survives:', h.some(d => d.head?.[CMID] === head[CMID]));
process.exit(0);
