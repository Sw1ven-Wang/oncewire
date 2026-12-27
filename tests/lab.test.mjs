import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
const read = path => readFileSync(new URL('../' + path, import.meta.url), 'utf8');

test('the Windows launcher exposes the same verified archive workflow', () => {
  const ps = read('scripts/windows/lab.ps1');
  assert.ok(ps.includes("'verify'") && ps.includes('compose.backup.yml'));
  assert.ok(ps.indexOf('Backup', ps.indexOf('function Restore')) > ps.indexOf('function Restore'));
  assert.match(ps, /Invoke-Snapshot verify \$File\s+Backup preserve\s+Invoke-Snapshot restore \$File/);
  assert.ok(ps.includes('Invoke-Snapshot $Operation $out') && ps.includes('已另存中断现场 $out'));
});

test('only the manual backup action prints the restart command', () => {
  const sh = read('scripts/lab.sh'), ps = read('scripts/windows/lab.ps1');
  assert.match(sh, /backup\)\s+backup\s*;?\s*echo "聊天已停止.*scripts\/lab\.sh \$MODE up/);
  assert.match(ps, /'backup'\s*\{\s*Backup\s*;?\s*Write-Host "聊天已停止.*lab\.ps1 \$Mode up/);
  for (const script of [sh, ps]) assert.equal(script.match(/聊天已停止/g)?.length, 1);
});

test('T14 prepares a clean checkout and forces a version-checked rebuild after rollback', () => {
  const drill = read('tests/m6-upgrade.sh');
  assert.ok(drill.indexOf('mkdir -p .run') >= 0 && drill.indexOf('mkdir -p .run') < drill.indexOf('.run/drill.log'));
  assert.ok(drill.lastIndexOf('mod build') > drill.indexOf('mod restore'));
  assert.ok(drill.lastIndexOf('build-id.txt') > 0 && drill.includes('mod.build'));
});

test('the documented web unit test installs its own dependencies first', () => {
  const doc = read('README.md');
  assert.ok(doc.indexOf('npm ci --prefix webapp') >= 0 &&
    doc.indexOf('npm ci --prefix webapp') < doc.indexOf('npm test --prefix webapp'));
});
