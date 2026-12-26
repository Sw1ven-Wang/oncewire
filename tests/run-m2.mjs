// M2 独立验收总入口（读 BASE、PROJECT、PORT0；耗时项并行控制单套约 1 分钟；未满足一律 FAIL，退出码非零）
// 用法：
//   单机：PROJECT=tinode-lab-mod  BASE=http://127.0.0.1:6060 node tests/run-m2.mjs
//   原版协议对照：PROJECT=tinode-lab-base BASE=http://127.0.0.1:6070 node tests/run-m2.mjs --protocol-only
//   跨节点集群：PROJECT=im-qa PORT0=6481 node tests/run-m2.mjs --cluster-only
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const __dirname = dirname(fileURLToPath(import.meta.url));
const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const PROJECT = process.env.PROJECT || 'tinode-lab-mod';
const PORT0 = process.env.PORT0 || '';
const flags = new Set(process.argv.slice(2));

async function getBuildId(urlBase) {
  try {
    const r = await fetch(`${urlBase}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

function execNode(script, scriptArgs = [], extraEnv = {}) {
  return new Promise(resolve => {
    const t0 = performance.now();
    const child = spawn(process.execPath, [join(__dirname, script), ...scriptArgs], {
      env: { ...process.env, BASE, PROJECT, ...(PORT0 ? { PORT0 } : {}), ...extraEnv },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', c => { stdout += c; });
    child.stderr.on('data', c => { stderr += c; });
    child.on('close', code => {
      resolve({
        script,
        args: scriptArgs,
        exitCode: code ?? 1,
        ms: Math.round(performance.now() - t0),
        stdout,
        stderr,
      });
    });
  });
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

function wrapStandalone(res, id, name) {
  const passed = res.exitCode === 0;
  const lines = `${res.stdout}\n${res.stderr}`.trim().split('\n').filter(Boolean);
  const summaryLine = lines.slice(-3).join(' | ');
  return [{
    suite: `${res.script}${res.args.length ? ' ' + res.args.join(' ') : ''}`,
    id,
    name,
    status: passed ? 'PASS' : 'FAIL',
    ms: res.ms,
    detail: passed ? summaryLine : '',
    error: passed ? '' : summaryLine || `exit=${res.exitCode}`,
  }];
}

const t0 = performance.now();
const clusterOnly = flags.has('--cluster-only');
const protocolOnly = flags.has('--protocol-only');
const includeCluster = clusterOnly || flags.has('--cluster') || Boolean(PORT0);
const targetBase = clusterOnly && PORT0 ? `http://127.0.0.1:${PORT0}` : BASE;
const buildId = await getBuildId(targetBase);

console.log(`====================================================================`);
console.log(`M2 独立验收总入口 | BASE=${targetBase} | PROJECT=${PROJECT}${PORT0 ? ` | PORT0=${PORT0}` : ''} | BUILD=${buildId}`);
console.log(`====================================================================`);

const allResults = [];

if (!clusterOnly) {
  // Wave 1: Protocol suites (parallel) + main M2 browser suite (parallel if not protocolOnly)
  console.log(`\n>>> 阶段 1：运行协议套件${protocolOnly ? '' : ' + M2 主浏览器套件'}（并行）...`);
  const wave1Tasks = [
    execNode('m2-protocol.mjs', ['--json']).then(r => parseJsonSuite(r, 'm2-protocol', 'M2 协议套件执行异常')),
    execNode('m2_avatar_leak.mjs').then(r => wrapStandalone(r, 'P_avatar_leak', 'T08 头像越权防护（他人附件不得借资料公开）')),
    execNode('m2_signup_avatar.mjs').then(r => wrapStandalone(r, 'P_signup_avatar', 'T08 注册头像例外（newacc 可读、他人文件仍 404）')),
  ];
  if (!protocolOnly) {
    wave1Tasks.push(
      execNode('m2-browser.mjs', ['--json']).then(r => parseJsonSuite(r, 'm2-browser', 'M2 浏览器套件执行异常'))
    );
  }
  const wave1 = (await Promise.all(wave1Tasks)).flat();
  for (const r of wave1) {
    allResults.push(r);
    const info = r.status === 'PASS' ? (r.detail || '') : (r.error || '');
    console.log(`  [${r.status}] ${r.id} (${r.ms}ms) ${r.name}${info ? ' — ' + info : ''}`);
  }

  // Wave 2: Included browser regression suites (edit-read + rejoin-read present/missing/late) in parallel
  if (!protocolOnly) {
    console.log(`\n>>> 阶段 2：运行纳入的浏览器专项套件（m2-edit-read + m2-rejoin-read x3，并行）...`);
    const wave2 = (await Promise.all([
      execNode('m2-edit-read.mjs').then(r => wrapStandalone(r, 'B_edit_read', 'r4 替换消息/跳底屏障/2100条截断窗口/多端重入')),
      execNode('m2-rejoin-read.mjs', ['present']).then(r => wrapStandalone(r, 'B_rejoin_read_present', 'R1 退群重入已读屏障（present：首包带 unread）')),
      execNode('m2-rejoin-read.mjs', ['missing']).then(r => wrapStandalone(r, 'B_rejoin_read_missing', 'R1 退群重入已读屏障（missing：首包缺 unread）')),
      execNode('m2-rejoin-read.mjs', ['late']).then(r => wrapStandalone(r, 'B_rejoin_read_late', 'R1 退群重入已读屏障（late：计数晚 3s 到达）')),
    ])).flat();
    for (const r of wave2) {
      allResults.push(r);
      const info = r.status === 'PASS' ? (r.detail || '') : (r.error || '');
      console.log(`  [${r.status}] ${r.id} (${r.ms}ms) ${r.name}${info ? ' — ' + info : ''}`);
    }
  }
}

if (includeCluster) {
  console.log(`\n>>> 阶段 3：运行跨节点集群套件（T08 跨节点权限 + T07 节点重启持久化）...`);
  const cluRes = await execNode('m2-cluster-t08.mjs', ['--json']);
  const cluItems = parseJsonSuite(cluRes, 'm2-cluster-t08', 'M2 集群套件执行异常');
  for (const r of cluItems) {
    allResults.push(r);
    const info = r.status === 'PASS' ? (r.detail || '') : (r.error || '');
    console.log(`  [${r.status}] ${r.id} (${r.ms}ms) ${r.name}${info ? ' — ' + info : ''}`);
  }
}

const totalSec = ((performance.now() - t0) / 1000).toFixed(1);
const passCount = allResults.filter(r => r.status === 'PASS').length;
const failCount = allResults.filter(r => r.status === 'FAIL').length;

console.log(`\n==================== M2 逐项验收结果汇总 ====================`);
console.log(`目标: ${targetBase} (${PROJECT}${PORT0 ? `, PORT0=${PORT0}` : ''}, build=${buildId}) | 总耗时: ${totalSec}s`);
for (const r of allResults) {
  console.log(`  ${r.status.padEnd(4)} | ${r.id.padEnd(44)} | ${r.name}`);
}
console.log(`-------------------------------------------------------------`);
console.log(`合计: PASS=${passCount}  FAIL=${failCount}  总计=${allResults.length}`);
console.log(`=============================================================`);

process.exit(failCount > 0 ? 1 : 0);
