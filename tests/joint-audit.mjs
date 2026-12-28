// Offline replay uses exactly the same checks as the live run.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {audit} from './lib/joint-audit.mjs';

for (const path of process.argv.slice(2)) {
  const [run,...rows] = readFileSync(path,'utf8').trim().split('\n').map(JSON.parse);
  const summary = audit(run,rows);
  assert.throws(() => audit(run,rows.slice(1)), /missing-row/);
  const copy = structuredClone(rows);
  const target = copy.find(x => x.to === 'Carol');
  target.accepted.push(target.accepted[0]);
  assert.throws(() => audit(run,copy), /duplicate-acceptance/);
  console.log(JSON.stringify({scenario:run.scenario,started:run.started,...summary,negativeChecks:2}));
}
