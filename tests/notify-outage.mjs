import assert from 'node:assert/strict';
import {sleep} from './lib/tn.mjs';
import {pair, mode, send, snapshot, audit, now, observations} from './lib/notifications.mjs';

const p = await pair(),
  n = 16;
const data = {started: now(), case: 'provider-long', ttl_s: 21600, timeline: []};
const sample = (label) => {
  const s = snapshot(p.instance);
  data.timeline.push({time: now(), label, ...s});
  return s;
};
mode('clear');
mode('transient');
const start = Date.now();
try {
  for (let i = 0; i < n; i++) assert.equal((await send(p)).code, 202);
  data.online = audit(p);
  sample('published');
  for (let s = 10; s <= 310; s += 10) {
    await sleep(Math.max(0, start + s * 1000 - Date.now()));
    sample('unavailable');
  }
  data.down_ms = Date.now() - start;
  assert.ok(data.down_ms > 300000);
  const resume = Date.now();
  mode('accepted');
  while (Date.now() - resume < 95000) {
    const s = sample('recovering');
    if (!s.open) break;
    await sleep(1000);
  }
  data.catchup_ms = Date.now() - resume;
  data.final = sample('end');
  assert.equal(data.final.accepted, n);
  assert.equal(data.final.tasks, n);
  const seen = observations().filter((x) => x.event.startsWith(p.instance + '/'));
  const accepted = seen.filter((x) => x.result === 'accepted');
  data.unique_accepted = new Set(accepted.map((x) => x.event)).size;
  data.transient = seen.filter((x) => x.result === 'transient').length;
  data.max_attempts = Math.max(...accepted.map((o) => seen.filter((x) => x.event === o.event).length));
  data.peak_open = Math.max(...data.timeline.map((v) => v.open));
  data.peak_age_ms = Math.max(...data.timeline.map((v) => v.oldest_ms));
  assert.equal(data.unique_accepted, n);
  assert.ok(data.max_attempts > 10);
} finally {
  mode('accepted');
  p.close();
  console.log(JSON.stringify(data));
}
