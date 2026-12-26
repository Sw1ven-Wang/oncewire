// M1 独立验收总入口（串行执行，读取环境变量 BASE、PROJECT，末尾汇总逐项 PASS / FAIL / 待后端返工）
// 用法：
//   PROJECT=tinode-lab-mod   BASE=http://127.0.0.1:6060 node tests/run-m1.mjs
//   PROJECT=tinode-lab-base  BASE=http://127.0.0.1:6070 node tests/run-m1.mjs
//   PROJECT=tinode-lab-fault BASE=http://127.0.0.1:6065 node tests/run-m1.mjs
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const __dirname = dirname(fileURLToPath(import.meta.url));
const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const PROJECT = process.env.PROJECT || 'tinode-lab-mod';
const args = new Set(process.argv.slice(2));

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

function runSuite(scriptName) {
  const scriptPath = join(__dirname, scriptName);
  const proc = spawnSync(process.execPath, [scriptPath, '--json'], {
    env: { ...process.env, BASE, PROJECT },
    encoding: 'utf8',
    maxBuffer: 10 * 1024 * 1024,
  });
  let parsed = null;
  try {
    parsed = JSON.parse(proc.stdout);
  } catch {
    return {
      suite: scriptName,
      exitCode: proc.status ?? 1,
      results: [{
        id: scriptName,
        name: `${scriptName} 执行异常`,
        status: 'FAIL',
        ms: 0,
        error: (proc.stderr || proc.stdout || `exit code ${proc.status}`).trim().slice(0, 400),
      }],
    };
  }
  return { ...parsed, exitCode: proc.status ?? 1 };
}

const t0 = performance.now();
const buildId = await getBuildId();
console.log(`====================================================================`);
console.log(`M1 独立验收总入口 | BASE=${BASE} | PROJECT=${PROJECT} | BUILD=${buildId}`);
console.log(`====================================================================`);

const suitesToRun = [];
if (PROJECT === 'tinode-lab-fault' || args.has('--fault')) {
  suitesToRun.push('m1-t04-fault.mjs');
} else {
  if (!args.has('--browser-only')) suitesToRun.push('m1-protocol.mjs');
  if (!args.has('--protocol-only')) suitesToRun.push('m1-browser.mjs');
}

const allResults = [];
let anyNonZeroExit = false;

for (const s of suitesToRun) {
  console.log(`\n>>> 运行套件: ${s} ...`);
  const out = runSuite(s);
  if (out.exitCode !== 0) anyNonZeroExit = true;
  for (const r of out.results || []) {
    allResults.push({ suite: s, ...r });
    const tag = r.status === 'PASS' ? 'PASS' : r.status === 'PENDING_REWORK' ? '待返工' : 'FAIL';
    const extra = r.status === 'PASS' ? (r.detail || '') : (r.error || '');
    console.log(`  [${tag}] ${r.id} (${r.ms}ms) ${r.name}${extra ? ' — ' + extra : ''}`);
  }
}

const totalSec = ((performance.now() - t0) / 1000).toFixed(1);
const passCount = allResults.filter(r => r.status === 'PASS').length;
const failCount = allResults.filter(r => r.status === 'FAIL').length;
const pendingCount = allResults.filter(r => r.status === 'PENDING_REWORK').length;

console.log(`\n==================== M1 逐项验收结果汇总 ====================`);
console.log(`目标: ${BASE} (${PROJECT}, build=${buildId}) | 总耗时: ${totalSec}s`);
for (const r of allResults) {
  const tag = r.status === 'PASS' ? 'PASS  ' : r.status === 'PENDING_REWORK' ? '待返工' : 'FAIL  ';
  console.log(`  ${tag} | ${r.id.padEnd(36)} | ${r.name}`);
}
console.log(`-------------------------------------------------------------`);
console.log(`合计: PASS=${passCount}  FAIL=${failCount}  待返工=${pendingCount}  总计=${allResults.length}`);
console.log(`=============================================================`);

process.exit(failCount > 0 || pendingCount > 0 || anyNonZeroExit ? 1 : 0);
