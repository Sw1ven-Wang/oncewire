// M3 独立验收总入口（读 BASE、PROJECT；约 1 分钟，耗时项并行；未满足一律 FAIL，退出码非零）
// 用法：BASE=http://127.0.0.1:6060 PROJECT=tinode-lab-mod node tests/run-m3.mjs
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const __dirname = dirname(fileURLToPath(import.meta.url));
const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const PROJECT = process.env.PROJECT || 'tinode-lab-mod';

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

function execNode(script, scriptArgs = []) {
  return new Promise(resolve => {
    const t0 = performance.now();
    const child = spawn(process.execPath, [join(__dirname, script), ...scriptArgs], {
      env: { ...process.env, BASE, PROJECT },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', c => { stdout += c; });
    child.stderr.on('data', c => { stderr += c; });
    child.on('close', code => {
      resolve({
        script,
        exitCode: code ?? 1,
        ms: Math.round(performance.now() - t0),
        stdout,
        stderr,
      });
    });
  });
}

function wrapStandalone(res, id, name) {
  const passed = res.exitCode === 0;
  const lines = `${res.stdout}\n${res.stderr}`.trim().split('\n').filter(Boolean);
  const summary = lines.slice(-2).join(' | ');
  // 失败时保留最后完成的步骤和完整报错，否则偶发失败无从查起。
  const failure = [...res.stdout.trim().split('\n').slice(-3), res.stderr.trim().slice(0, 3000)].filter(Boolean).join('\n');
  return [{
    suite: res.script,
    id,
    name,
    status: passed ? 'PASS' : 'FAIL',
    ms: res.ms,
    detail: passed ? summary : '',
    error: passed ? '' : failure || `exit=${res.exitCode}`,
  }];
}

function parseJsonSuite(res, fallbackId, fallbackName) {
  try {
    const j = JSON.parse(res.stdout);
    return (j.results || []).map(r => ({ suite: res.script, ...r }));
  } catch {
    return [{
      suite: res.script,
      id: fallbackId,
      name: fallbackName,
      status: 'FAIL',
      ms: res.ms,
      error: (res.stderr || res.stdout || `exit=${res.exitCode}`).trim().slice(0, 400),
    }];
  }
}

const t0 = performance.now();
const buildId = await getBuildId();

console.log(`====================================================================`);
console.log(`M3 独立验收总入口 | BASE=${BASE} | PROJECT=${PROJECT} | BUILD=${buildId}`);
console.log(`====================================================================`);
console.log(`\n>>> 并行运行：m3-longlist.mjs（10,000条 T09）+ m3-product.mjs（3上下文产品流）+ m3-qa-extra.mjs（外部补充E1-E6）...`);

const [longlistItems, productItems, raceItems, createItems, extraItems] = await Promise.all([
  execNode('m3-longlist.mjs').then(r => wrapStandalone(r, 'M3_T09_longlist_10k', 'T09 万条混合高度虚拟化长列表、锚定、搜索、多选与跟底')),
  execNode('m3-product.mjs').then(r => wrapStandalone(r, 'M3_product_3ctx', 'M3 三独立上下文产品流、断线重连、上传重试、390×844 与退出再登录')),
  execNode('m3-scroll-race.mjs').then(r => wrapStandalone(r, 'M3_scroll_race', '滚动瞬间恰好重绘，阅读位置不被拉回')),
  execNode('m3-create-group.mjs').then(r => wrapStandalone(r, 'M3_create_group', '建群应答前后的切换、后退、断线与被拒，不重复建群')),
  execNode('m3-qa-extra.mjs', ['--json']).then(r => parseJsonSuite(r, 'm3-qa-extra', 'M3 外部补充验收套件异常')),
]);

const allResults = [...longlistItems, ...productItems, ...raceItems, ...createItems, ...extraItems];
for (const r of allResults) {
  const info = r.status === 'PASS' ? (r.detail || '') : (r.error || '');
  console.log(`  [${r.status}] ${r.id} (${r.ms}ms) ${r.name}${info ? ' — ' + info : ''}`);
}

const totalSec = ((performance.now() - t0) / 1000).toFixed(1);
const passCount = allResults.filter(r => r.status === 'PASS').length;
const failCount = allResults.filter(r => r.status === 'FAIL').length;

console.log(`\n==================== M3 逐项验收结果汇总 ====================`);
console.log(`目标: ${BASE} (${PROJECT}, build=${buildId}) | 总耗时: ${totalSec}s`);
for (const r of allResults) {
  console.log(`  ${r.status.padEnd(4)} | ${r.id.padEnd(44)} | ${r.name}`);
}
console.log(`-------------------------------------------------------------`);
console.log(`合计: PASS=${passCount}  FAIL=${failCount}  总计=${allResults.length}`);
console.log(`=============================================================`);

process.exit(failCount > 0 ? 1 : 0);
