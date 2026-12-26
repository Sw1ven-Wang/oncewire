// 单账号限速与服务级过载保护。过载用触发器让每次写消息慢 0.6 秒来制造，结束时删除。
// 用法：单机 PROJECT=… BASE=… node tests/m5-limits.mjs      集群 PROJECT=… PORT0=… node tests/m5-limits.mjs cluster
import { Client, signup, group, sleep, until, metrics, quantile, sql, cmid, CMID } from './lib/tn.mjs';
const mode = process.argv[2] === 'cluster' ? 'cluster' : 'mod', p0 = +(process.env.PORT0 || 6081);
const base = n => mode === 'mod' ? process.env.BASE || 'http://127.0.0.1:6060' : `http://127.0.0.1:${p0 + n % 3}`;
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const count = codes => JSON.stringify(codes.reduce((m, c) => (m[c] = (m[c] || 0) + 1, m), {}));
const pub = (c, topic, id = cmid(), timeout = 40000) => c.req('pub', { topic, noecho: false, head: { [CMID]: id }, content: 'm-' + id }, timeout);
const rows = topic => new Set(sql(`SELECT JSON_UNQUOTE(content) FROM messages WHERE topic='${topic}'`, process.env.PROJECT).split('\n').filter(Boolean));

const users = await Promise.all(Array.from({ length: 20 }, (_, i) => signup(base(i))));
const topics = await Promise.all(Array.from({ length: 10 }, (_, g) => group(users[g], [users[g + 10]], '限流')));
const start = metrics(mode);

// 一、单账号
{ const [hot, calm] = [users[0], users[1]], topic = topics[0], ids = Array.from({ length: 80 }, cmid), calmAt = [], calmCodes = [];
  const other = (async () => { for (let i = 0; i < 15; i++) { const t = performance.now(); calmCodes.push((await pub(calm, topics[1])).code); calmAt.push(performance.now() - t); await sleep(100); } })();
  const r = await Promise.all(ids.map(id => pub(hot, topic, id))), yes = r.filter(c => c.code === 202), no = r.filter(c => c.code === 429);
  ok(yes.length >= 30 && yes.length <= 35 && yes.length + no.length === 80, '一次发 80 条，只接受突发额度内的', count(r.map(c => c.code)));
  ok(no.every(c => c.text === 'too many requests' && c.params.what === 'rate' && c.params.retry_after > 0 && !c.params.seq), '429 带 what=rate 与 retry_after', JSON.stringify(no[0]?.params));
  const [note, get, sub] = [hot.note(topic, 'read', 1), await hot.req('get', { topic, what: 'data', data: { limit: 24 } }), await hot.sub(topics[0])];
  ok(note === undefined && get.code < 300 && sub.code < 400, '超限期间读历史、订阅照常', get.code, sub.code);
  await other; ok(calmCodes.every(c => c === 202), '同时其他账号全部成功', `P95 ${quantile(calmAt, .95).toFixed(1)}ms`);
  await sleep(300); const refused = ids.filter((_, i) => r[i].code === 429), saved = rows(topic), heard = users[10].data.filter(d => d.topic === topic);
  ok(refused.every(id => !saved.has('m-' + id)) && saved.size === yes.length && heard.length === yes.length, '被拒的未保存、未广播', `保存 ${saved.size} 收到 ${heard.length}`);
  const seqs = yes.map(c => c.params.seq).sort((a, b) => a - b); ok(seqs.every((s, i) => !i || s === seqs[i - 1] + 1), '被拒的不占序号', `${seqs[0]}–${seqs.at(-1)}`);
  await sleep(no[0].params.retry_after); const again = await pub(hot, topic, refused[0]);
  ok(again.code === 202 && again.params.seq === seqs.at(-1) + 1, '等 retry_after 后用原编号重发成功', JSON.stringify(again.params));
  ok(metrics(mode)['throttled_total{kind="rate"}'] - start['throttled_total{kind="rate"}'] === no.length, '限速次数计入指标', no.length); }

// 限速按节点计：同一账号连三个节点，总额度是三倍（见 deploy/README.md）。
if (mode === 'cluster') { const u = users[5], topic = topics[5], conns = await Promise.all([0, 1, 2].map(async n => { const c = new Client(base(n), 'n' + n); await c.connect(); await c.req('login', { scheme: 'basic', secret: Buffer.from(u.secret).toString('base64') }); await c.sub(topic); return c; }));
  const got = await Promise.all(conns.map(async c => (await Promise.all(Array.from({ length: 50 }, () => pub(c, topic)))).filter(r => r.code === 202).length));
  ok(got.every(n => n >= 30 && n <= 35), '同一账号连三个节点，各节点分别计算', got.join('+')); for (const c of conns) c.close(); }

// 二、过载。每个账号 5 条/秒，共 100 条/秒，10 个会话；变慢后每个会话每秒只能写不到 2 条。
{ const PROJECT = process.env.PROJECT || (mode === 'mod' ? 'tinode-lab-mod' : 'tinode-lab-cluster');
  await sleep(3000); // 等上一段的账号额度恢复
  const log = [], t0 = performance.now(), now = () => Math.round(performance.now() - t0); let sending = true, probe = [];
  const jobs = [], sender = users.map(async (c, i) => { await sleep(i * 10); while (sending) { const id = cmid(), at = now();
    jobs.push(pub(c, topics[i % 10], id).then(r => log.push({ id, at, took: now() - at, code: r.code, p: r.params, topic: topics[i % 10] }), e => log.push({ id, at, code: e.message, topic: topics[i % 10] }))); await sleep(200); } });
  await sleep(3000); ok(log.length > 200 && log.every(l => l.code === 202), '数据库正常时 100 条/秒全部接受', count(log.map(l => l.code)), `P95 ${quantile(log.map(l => l.took), .95)}ms`);
  const slow = on => sql(on ? 'CREATE TRIGGER qa_slow BEFORE INSERT ON messages FOR EACH ROW DO SLEEP(0.6)' : 'DROP TRIGGER IF EXISTS qa_slow', PROJECT);
  process.on('exit', () => slow(false)); slow(true);
  const bulk = async () => { const t = now(), r = await users[2].req('get', { topic: topics[2], what: 'data', data: { limit: 100 } }, 20000); probe.push({ t: r.code === 503 ? now() : t, code: r.code, p: r.params }); };
  const slowAt = now();
  while (now() - slowAt < 9000) { await bulk(); await sleep(200); }
  // 过载时仍须工作：恢复订阅、小缺口、已读上报
  const back = await Promise.all([users[3].sub(topics[3]), users[12].req('get', { topic: topics[2], what: 'data', data: { since: 1, before: 5, limit: 100 } }, 20000)]);
  const high = await users[13].data.at(-1); users[13].note(topics[3], 'read', high.seq);

  slow(false); const healed = now();
  const marked = await until(() => sql(`SELECT 1 FROM subscriptions WHERE topic='${topics[3]}' AND readseqid=${high.seq}`, PROJECT), 10000, '已读').catch(() => '');
  ok(back[0].code < 400 && back[1].code < 300 && marked, '过载时订阅、小缺口、已读上报照常', back.map(c => c.code).join(), marked && '已读已保存');
  await sleep(18000); sending = false; await Promise.all(sender); await Promise.all(jobs);
  const no = log.filter(l => l.code === 503), yes = log.filter(l => l.code === 202), waits = no.map(l => l.p.retry_after);
  ok(no.length && no.length + yes.length === log.length, '每条都有应答：接受，或 503', count(log.map(l => l.code)));
  ok(no.every(l => l.p.what === 'overload' && l.p.retry_after >= 1000) && new Set(waits).size > waits.length / 4, '503 带 what=overload 与随机 retry_after', `${Math.min(...waits)}–${Math.max(...waits)}ms`);
  const firstBulk = probe.find(p => p.code === 503), firstPub = Math.min(...no.filter(l => l.topic === topics[2]).map(l => l.at + l.took)) /* 过载按节点判断，只比较同一会话 */;
  ok(firstBulk?.p.what === 'overload' && firstBulk.t <= firstPub, '大批历史先于发消息被拒', `变慢后 ${firstBulk?.t - slowAt}ms，消息 ${firstPub - slowAt}ms`);
  const mid = log.filter(l => l.at > firstPub && l.at < healed); ok(mid.some(l => l.code === 202), '收紧期间按比例拒绝', count(mid.map(l => l.code)));
  const per = Array.from({ length: Math.ceil(now() / 1000) }, () => [0, 0]); for (const l of log) per[Math.floor(l.at / 1000)][l.code === 503 ? 1 : 0]++;
  console.log('OBSERVE 变慢期间保存耗时 P50/P95', [.5, .95].map(q => quantile(log.filter(l => l.code === 202 && l.at > slowAt && l.at < healed).map(l => l.took), q)).join('/') + 'ms');
  console.log('OBSERVE 每秒 接受/拒绝', per.map(p => p.join('/')).join(' '));
  const lastNo = Math.max(...no.map(l => l.at)); ok(lastNo - healed < 15000 && log.filter(l => l.at > lastNo).length > 100, '数据库恢复后逐步放开，之后不再拒绝', `恢复后 ${lastNo - healed}ms`);
  const saved = new Set(topics.flatMap(t => [...rows(t)]));
  ok(no.every(l => !saved.has('m-' + l.id)) && yes.every(l => saved.has('m-' + l.id)), '被拒的都未保存，确认过的都已保存', yes.length);
  const retry = no.slice(0, 20), r = await Promise.all(retry.map((l, i) => pub(users[topics.indexOf(l.topic) + 10 * (i % 2)], l.topic, l.id)));
  ok(r.every(c => c.code === 202 && !c.params.dup), '被拒的消息用原编号重发成功', count(r.map(c => c.code)));
  const m = metrics(mode), counted = m['throttled_total{kind="overload"}'] - start['throttled_total{kind="overload"}'], bulks = probe.filter(p => p.code === 503).length;
  const history = m['throttled_total{kind="history"}'] - start['throttled_total{kind="history"}'];
  ok(counted === no.length && history === bulks, '过载拒绝计入指标', `消息 ${counted} 历史 ${history}`); }

for (const c of users.slice(10)) await c.remove(); for (const c of users.slice(0, 10)) await c.remove(); for (const c of users) c.close();
process.exit(bad ? 1 : 0);
