// 校验并更新文档里的代码链接：node scripts/docs-refs.mjs [--check]
// 写法：[`函数名`](../../chat/server/topic.go#L1) 按定义查找；
//       [文字](路径#L1 "代码原文") 按原文查找，必须唯一。
import { existsSync, globSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
process.chdir(resolve(dirname(fileURLToPath(import.meta.url)), '..'));
const check = process.argv.includes('--check'), esc = s => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
let bad = 0, moved = 0, total = 0;
for (const doc of ['README.md', ...globSync('docs/*.md'), ...globSync('docs/learn/**/*.md'), ...globSync('reports/*.md')].filter(existsSync)) {
  const text = readFileSync(doc, 'utf8'), fail = m => { bad++; console.log(`${doc}: ${m}`); };
  const out = text.replace(/\[([^\]\n]+)\]\(([^)\s#]+)(#L\d+)?(?: "([^"]+)")?\)/g, (all, label, path, line, literal) => {
    if (/^(https?|mailto):/.test(path)) return all;
    const file = resolve(dirname(doc), decodeURI(path));
    if (!existsSync(file)) { fail(`文件不存在 ${path}`); return all; }
    if (!line) return all;
    total++;
    const name = label.match(/`([\w#]+)/)?.[1], rows = readFileSync(file, 'utf8').split('\n');
    const rule = literal ? null : new RegExp(`^func (\\([^)]*\\) )?${esc(name || '')}\\(|^(export )?(default )?(async )?(function|class|const) ${esc(name || '')}\\b|^  (static |async )*${esc(name || '')}(\\(.*\\{$| = )|^type ${esc(name || '')}\\b`);
    const hits = rows.flatMap((r, i) => (literal ? r.includes(literal) : rule.test(r)) ? [i + 1] : []);
    if (hits.length !== 1) { fail(`${path} 中“${literal || name}”找到 ${hits.length} 处`); return all; }
    if (line !== `#L${hits[0]}`) moved++;
    return `[${label}](${path}#L${hits[0]}${literal ? ` "${literal}"` : ''})`;
  });
  if (!check && out !== text) writeFileSync(doc, out);
}
console.log(`代码链接 ${total} 个，行号${check ? '过期' : '更新'} ${moved} 个，错误 ${bad} 个`);
process.exit(bad || (check && moved) ? 1 : 0);
