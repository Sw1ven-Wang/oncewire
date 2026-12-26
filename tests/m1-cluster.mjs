// M1 集群故障切换与跨节点验收入口（依次运行 cluster_probe 与 cluster_failover restart/kill）
// 用法：PROJECT=tinode-lab-cluster PORT0=6081 node tests/m1-cluster.mjs
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const __dirname = dirname(fileURLToPath(import.meta.url));
const PROJECT = process.env.PROJECT || 'tinode-lab-cluster';
const PORT0 = process.env.PORT0 || '6081';
const JSON_OUT = process.argv.includes('--json');

async function getBuildId() {
  try {
    const r = await fetch(`http://127.0.0.1:${PORT0}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

const steps = [
  { id: 'C1_cluster_probe', name: '跨节点双向探针（3节点两两建群+收消息）', script: 'cluster_probe.mjs', args: [] },
  { id: 'C2_cluster_failover_restart', name: '集群节点快速重启故障切换（同编号重试+历史一致）', script: 'cluster_failover.mjs', args: ['restart'] },
  { id: 'C3_cluster_failover_kill', name: '集群节点强制杀死故障切换（同编号重试+历史一致）', script: 'cluster_failover.mjs', args: ['kill'] },
];

const t0 = performance.now();
const buildId = await getBuildId();
if (!JSON_OUT) {
  console.log(`====================================================================`);
  console.log(`M1 集群独立验收 | PROJECT=${PROJECT} | PORT0=${PORT0} | BUILD=${buildId}`);
  console.log(`====================================================================`);
}

const results = [];
for (const step of steps) {
  const s0 = performance.now();
  if (!JSON_OUT) console.log(`\n>>> 运行 ${step.id}: node tests/${step.script} ${step.args.join(' ')}`.trim());
  const proc = spawnSync(process.execPath, [join(__dirname, step.script), ...step.args], {
    env: { ...process.env, PROJECT, PORT0 },
    encoding: 'utf8',
    maxBuffer: 10 * 1024 * 1024,
  });
  const ms = Math.round(performance.now() - s0);
  const out = `${proc.stdout || ''}${proc.stderr || ''}`.trim();
  const passed = proc.status === 0;
  results.push({
    id: step.id,
    name: step.name,
    status: passed ? 'PASS' : 'FAIL',
    exitCode: proc.status ?? 1,
    ms,
    output: out,
  });
  if (!JSON_OUT) {
    if (out) console.log(out);
    console.log(`[${passed ? 'PASS' : 'FAIL'}] ${step.id} (${ms}ms, exit=${proc.status ?? 1})`);
  }
}

const totalSec = ((performance.now() - t0) / 1000).toFixed(1);
const passCount = results.filter(r => r.status === 'PASS').length;
const failCount = results.filter(r => r.status === 'FAIL').length;

if (JSON_OUT) {
  console.log(JSON.stringify({ suite: 'm1-cluster', project: PROJECT, port0: PORT0, buildId, results }, null, 2));
} else {
  console.log(`\n==================== M1 集群验收汇总 ====================`);
  console.log(`目标: PROJECT=${PROJECT} PORT0=${PORT0} (build=${buildId}) | 总耗时: ${totalSec}s`);
  for (const r of results) {
    console.log(`  ${r.status.padEnd(4)} | ${r.id.padEnd(30)} | ${r.name} (${r.ms}ms)`);
  }
  console.log(`---------------------------------------------------------`);
  console.log(`合计: PASS=${passCount}  FAIL=${failCount}  总计=${results.length}`);
  console.log(`=========================================================`);
}

process.exit(failCount > 0 ? 1 : 0);
