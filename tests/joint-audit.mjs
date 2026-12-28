// Offline replay uses exactly the same checks as the live run.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {audit} from './lib/joint-audit.mjs';

const paths=process.argv.slice(2).filter(p=>!p.endsWith('.memory.jsonl'));
assert(paths.length,'specify a joint drill JSONL file');
for (const path of paths) {
  const [run,...rows] = readFileSync(path,'utf8').trim().split('\n').map(JSON.parse);
  const summary = audit(run,rows);
  assert.throws(() => audit(run,rows.slice(1)), /missing-row/);
  const copy = structuredClone(rows);
  const target = copy.find(x => x.to === 'Carol');
  target.accepted.push(target.accepted[0]);
  assert.throws(() => audit(run,copy), /duplicate-acceptance/);
  target.accepted.pop();
  target.deliveries.push(target.deliveries.find(d=>d.result==='accepted'));
  assert.throws(() => audit(run,copy), /duplicate-acceptance/);
  target.deliveries.pop();
  copy.find(x=>x.to==='Bob' && x.seq===1).paint.order=2;
  assert.throws(() => audit(run,copy), /render-order/);
  console.log(JSON.stringify({scenario:run.scenario,started:run.started,...summary,negativeChecks:4}));
}
