import {readFileSync, mkdtempSync, writeFileSync, rmSync, mkdirSync, copyFileSync} from 'node:fs';
import {spawnSync} from 'node:child_process';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {test} from 'node:test';
import assert from 'node:assert/strict';
const read = path => readFileSync(new URL('../' + path, import.meta.url), 'utf8');

test('a failed deployment must stop the benchmark and never touch daily projects', () => {
  const root = mkdtempSync(join(tmpdir(), 'lab-test-'));
  try {
    for (const name of ['bench','scripts']) mkdirSync(join(root,name));
    copyFileSync(new URL('../bench/all.sh', import.meta.url), join(root,'bench/all.sh'));
    for (const [name,cmd] of Object.entries({
      docker: 'case "$1" in run) echo im-test;; esac',
      sleep: ':',
      'scripts/lab.sh': 'echo "$PROJECT $HTTP_PORT $*" >> called; exit 7',
      'bench/run.sh': 'touch measured'
    })) writeFileSync(join(root,name), '#!/bin/sh\n' + cmd + '\n',{mode:0o755});
    const r = spawnSync('bash',['bench/all.sh','mod'],{cwd:root,env:{PATH:root + ':' + process.env.PATH,HOME:root}});
    assert.notEqual(r.status,0);
    assert.match(readFileSync(join(root,'called'),'utf8'),/^im-bench-\S+ 6\d{3} mod up/m);
    assert.equal(spawnSync('test',['-e',join(root,'measured')]).status,1);
  } finally {rmSync(root,{recursive:true,force:true});}
});

test('T10 labels the baseline and both message sizes and names the small-message threshold', () => {
  const t = read('tests/m4-slow-client.mjs');
  assert.equal(t.match(/load\(28, 125000\)/g)?.length,2);
  assert.ok(t.includes('小消息接收 P95') && t.includes('大消息对照'));
});

test('T01 restarts the application, logs in again and verifies both histories', () => {
  const t = read('tests/m1-restart.mjs');
  assert.ok(t.includes("'restart'") && t.includes('.login(') && t.includes('.history(') && t.includes('.seq') && t.includes('.content'));
});

test('the fault build requires a clean, exact commit', () => {
  const t = read('tests/m1-t04-fault.mjs');
  assert.ok(t.includes('rev-parse') && t.includes('-fault') && !t.includes("buildId.includes('fault')"));
});
