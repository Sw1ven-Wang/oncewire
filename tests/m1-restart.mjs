// T01. Run through tests/t01.sh with a dedicated Compose project.
import {randomUUID} from 'node:crypto';
import {Client, signup, group, compose, until, CMID, cmid} from './lib/tn.mjs';
const {BASE, PROJECT} = process.env;
if (!PROJECT || PROJECT.startsWith('tinode-lab-') || !BASE) throw new Error('需要独立项目和地址');
const version = async () => (await (await fetch(BASE + '/build-id.txt')).text()).trim();
const build = await version();
if (!build.startsWith('im-')) throw new Error('构建号不符');
const users = [];
try {
  for (let i = 0; i < 3; i++) users.push(await signup(BASE));
  const [a, b, c] = users;
  const room = await group(a, [b,c]);
  await a.sub(b.uid);
  await b.sub(a.uid);
  const records = [];
  for (const topic of [room, b.uid]) {
    const content = randomUUID();
    const r = await a.pub(topic, content, {[CMID]: cmid()});
    if (r.code !== 202 || !r.params?.seq) throw new Error('写入失败');
    records.push({topic: topic === room ? room : a.uid, seq: r.params.seq, content});
  }
  users.forEach(u => u.close());
  compose('mod', 'restart', 'tinode');
  await until(() => version().then(id => id === build).catch(() => false), 60000, '原构建恢复');
  for (const u of users) {
    const client = new Client(BASE);
    await client.connect();
    await client.login(...u.secret.split(':'));
    u.fresh = client;
  }
  for (const row of records) {
    const reader = row.topic === room ? c.fresh : b.fresh;
    const sub = await reader.sub(row.topic);
    if (sub.code !== 200) throw new Error('重启后加入失败');
    const history = await reader.history(row.topic, {since: row.seq, before: row.seq + 1});
    if (history.length !== 1 || history[0].seq !== row.seq || history[0].from !== a.uid ||
        history[0].content !== row.content) throw new Error('重启后历史与写入不一致');
    console.log('PASS', build, row.topic === room ? '群聊' : '私聊', '重启后重新登录，发送人、序号和正文一致');
  }
} finally {
  for (const u of users) {
    if (u.fresh) { await u.remove.call(u.fresh); u.fresh.close(); }
    u.close();
  }
}
