import assert from 'node:assert/strict';
import {readFileSync, writeFileSync} from 'node:fs';
import {Client, CMID, cmid, sql, until, sleep, signup} from './lib/tn.mjs';
import {pair, settled, mode, observations, send, box, docker, snapshot} from './lib/notifications.mjs';

const step = process.argv[2],
  file = process.env.NOTIFY_COHORT;
async function login(secret) {
  const c = new Client();
  await c.connect();
  await c.login(...secret.split(':'));
  return c;
}
if (step === 'before') {
  mode('clear');
  const p = await pair();
  const id = cmid();
  assert.equal((await send(p, id)).code, 202);
  assert.equal((await settled(p, 1)).accepted, 1);
  docker('stop', box('notify'));
  for (let i = 0; i < 3; i++) assert.equal((await send(p)).code, 202);
  await until(() => snapshot(p.instance).unpublished === 0);
  writeFileSync(file, JSON.stringify({a: p.a.secret, b: p.b.secret, instance: p.instance, topic: p.topic, id}), {
    mode: 0o600,
  });
  const before = snapshot(p.instance);
  assert.equal(before.open, 3);
  assert.equal(before.accepted, 1);
  console.log(JSON.stringify({step, ...before}));
  p.close();
} else {
  const old = JSON.parse(readFileSync(file));
  const [a, b] = await Promise.all([login(old.a), login(old.b)]);
  assert.equal((await a.sub(b.uid)).params.instance, old.instance);
  const rows = await a.history(b.uid);
  const expected = {off: 4, old: 5, again: 6}[step];
  assert.equal(rows.length, expected);
  assert.ok(rows.every((m) => m.content === 'x'.repeat(200)));
  assert.ok((await a.pub(b.uid, 'x'.repeat(200), {[CMID]: old.id})).params.dup);
  const msg = await a.pub(b.uid, 'x'.repeat(200), {[CMID]: cmid()});
  assert.equal(msg.params.seq, expected + 1);
  const saved = sql(`SELECT GROUP_CONCAT(notifyroute ORDER BY seqid) FROM messages WHERE topic='${old.topic}'`);
  assert.equal(saved.split(',').filter((v) => v === '1').length, 4);
  assert.equal(saved.split(',').at(-1), '0');
  const state = snapshot(old.instance);
  assert.equal(state.events, 4);
  assert.equal(state.accepted, 1);
  assert.equal(state.skipped, 3);
  if (step === 'off') {
    await until(() => observations().some((x) => x.legacy && x.event === old.instance + '/5'));
    await sleep(900);
    const seen = observations().filter((x) => x.event.startsWith(old.instance + '/'));
    assert.equal(seen.length, 2);
    assert.equal(seen.filter((x) => x.legacy).length, 1);
  }
  if (step === 'old') {
    const [x, y] = await Promise.all([signup(), signup()]);
    const del = (c, peer) => c.req('del', {topic: peer.uid, what: 'topic', hard: true});
    assert.equal((await x.sub(y.uid)).code, 200);
    await y.sub(x.uid);
    const key = cmid();
    const head = {[CMID]: key};
    assert.equal((await x.pub(y.uid, 'roundtrip', head)).code, 202);
    assert.ok((await x.pub(y.uid, 'roundtrip', head)).params.dup);
    assert.equal((await y.history(x.uid)).length, 1);
    assert.ok((await del(x, y)).code < 300);
    await sleep(300);
    assert.ok((await del(y, x)).code < 300);
    await sleep(300);
    assert.equal((await x.sub(y.uid)).code, 200);
    assert.equal((await x.history(y.uid)).length, 0);
    x.close();
    y.close();
  }
  console.log(
    JSON.stringify({
      step,
      checked: rows.length,
      next: msg.params.seq,
      duplicate: true,
      deleted: step === 'old',
      routes: saved,
      ...state,
    })
  );
  a.close();
  b.close();
}
