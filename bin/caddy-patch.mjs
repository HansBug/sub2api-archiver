#!/usr/bin/env node
/**
 * caddy-patch.mjs —— 幂等地把 sub2api-archiver 接进（或摘出）Caddyfile
 *
 *   node caddy-patch.mjs --caddyfile /etc/caddy/Caddyfile \
 *        --upstream 127.0.0.1:3000 --archiver 127.0.0.1:3010            # 只看会改什么（dry-run）
 *   ... --apply                                                          # 真改（自动备份 + caddy validate，不过就回滚）
 *   ... --revert --apply                                                 # 撤掉归档接线，恢复直连
 *   ... --check                                                          # 只报告是否已接好：wired/not-wired，exit 0/1
 *
 * 做的事：在 `reverse_proxy <sub2api>` 的 upstream 列表最前面插入 archiver，并保证该块里有
 * `lb_policy first`（archiver 优先、它不健康时自动直连 sub2api）和 `flush_interval -1`
 * （SSE 流式必须逐块下发）。我们加的行都带 `# sub2api-archiver` 标记，--revert 只删带标记的行。
 *
 * 不做：不 reload caddy（交给调用方决定），不改 nginx，不动 sub2api。
 * 退出码：0 = 无需改动/检查通过；10 = 已改动（需要 reload）；2/3 = 参数或配置找不到。
 */

import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';

const MARK = '# sub2api-archiver';
const argv = process.argv.slice(2);
const flags = {};
for (let i = 0; i < argv.length; i++) {
  const a = argv[i];
  if (!a.startsWith('--')) continue;
  const key = a.slice(2);
  const next = argv[i + 1];
  if (next === undefined || next.startsWith('--')) flags[key] = true;
  else {
    flags[key] = next;
    i++;
  }
}

const norm = (hostport) => String(hostport).trim().replace(/^https?:\/\//, '').replace(/\/+$/, '');
const caddyfile = flags.caddyfile || '/etc/caddy/Caddyfile';
const archiver = norm(flags.archiver || '127.0.0.1:3010');
const upstream = norm(flags.upstream || '127.0.0.1:3000');
const APPLY = Boolean(flags.apply);
const REVERT = Boolean(flags.revert);

function usage(msg) {
  if (msg) {
    console.error(`错误: ${msg}`);
    console.error('用法: caddy-patch.mjs --caddyfile FILE --upstream HOST:PORT --archiver HOST:PORT [--apply|--revert|--check]');
    process.exit(2);
  }
  console.log('用法: caddy-patch.mjs --caddyfile FILE --upstream HOST:PORT --archiver HOST:PORT [--apply|--revert|--check]');
}

if (flags.help) usage();
if (!flags.upstream || !flags.archiver) usage('--upstream 和 --archiver 都是必填');
if (!fs.existsSync(caddyfile)) usage(`${caddyfile} 不存在（入口不是 Caddy 的话用 --ingress none 跳过自动接线）`);

const original = fs.readFileSync(caddyfile, 'utf8');
const lines = original.split('\n');

// 找出所有 reverse_proxy 块（含跨行的花括号边界）
function findBlocks(src) {
  const blocks = [];
  for (let i = 0; i < src.length; i++) {
    const stripped = src[i].replace(/#.*$/, '');
    if (!/(^|[\s{])reverse_proxy(\s|$)/.test(stripped)) continue;
    let depth = (stripped.match(/\{/g) || []).length - (stripped.match(/\}/g) || []).length;
    let end = i;
    for (let j = i + 1; j < src.length && depth > 0; j++) {
      const s = src[j].replace(/#.*$/, '');
      depth += (s.match(/\{/g) || []).length - (s.match(/\}/g) || []).length;
      end = j;
    }
    const args = stripped.replace(/^.*reverse_proxy/, '').replace(/\{.*$/, '').trim();
    blocks.push({ startLine: i, endLine: end, tokens: args.split(/\s+/).filter(Boolean).map(norm), raw: src[i] });
  }
  return blocks;
}

const blocks = findBlocks(lines);
const target = blocks.filter((b) => (REVERT ? b.tokens.includes(archiver) : b.tokens.includes(upstream)));

if (flags.check) {
  const wired = blocks.some((b) => b.tokens.includes(archiver));
  console.log(wired ? 'wired' : 'not-wired');
  process.exit(wired ? 0 : 1);
}

if (!target.length) {
  console.error(`未在 ${caddyfile} 中找到 reverse_proxy ${upstream}`);
  const known = blocks.map((b) => b.tokens.join(' ')).filter(Boolean);
  if (known.length) console.error(`   现有的 reverse_proxy 目标: ${known.join(' | ')}`);
  else console.error('   该 Caddyfile 里没有 reverse_proxy 指令');
  console.error('   请用 --upstream 指定 sub2api 真实监听地址；入口不是 Caddy 就用 --ingress none 跳过。');
  process.exit(3);
}

const SKIP_BLOCK = Symbol('skip');

function planBlock(b) {
  const indent = (b.raw.match(/^[\t ]*/) || [''])[0];
  const inner = indent + '\t';
  const multiLineBlock = b.raw.replace(/#.*$/, '').trimEnd().endsWith('{') && b.endLine > b.startLine;

  if (REVERT) {
    const rest = b.tokens.filter((t) => t !== archiver);
    // 块内每一行分类：我们插的（删）、我们改写过的（还原成原值）、用户的（不动）
    const inner = [];
    for (let j = b.startLine + 1; j < b.endLine; j++) {
      const was = lines[j].includes(MARK) ? /was:\s*(\S+)/.exec(lines[j]) : null;
      if (was) inner.push({ line: j, op: 'restore', to: was[1] });
      else if (lines[j].includes(MARK)) inner.push({ line: j, op: 'delete' });
      else inner.push({ line: j, op: 'keep' });
    }
    const bodyEmpty = inner.every((x) => x.op === 'delete' || lines[x.line].trim() === '');
    const actions = [];
    if (multiLineBlock && bodyEmpty) {
      // 块里已经没内容了（多半是接线时把单行写法展开成了块）→ 收回单行，逐字节还原
      actions.push({ line: b.startLine, action: 'replace', with: [`${indent}reverse_proxy ${rest.join(' ')}`] });
      for (const x of inner) actions.push({ line: x.line, action: 'delete' });
      actions.push({ line: b.endLine, action: 'delete' });
    } else {
      actions.push({ line: b.startLine, action: 'replace', with: [`${indent}reverse_proxy ${rest.join(' ')}${multiLineBlock ? ' {' : ''}`] });
      for (const x of inner) {
        if (x.op === 'delete') actions.push({ line: x.line, action: 'delete' });
        else if (x.op === 'restore') actions.push({ line: x.line, action: 'replace', with: [lines[x.line].replace(/\s*#.*$/, '').trimEnd().replace(/first$/, x.to)] });
      }
    }
    return actions;
  }

  if (b.tokens.includes(archiver)) return []; // 幂等：已接好
  if (b.tokens.length >= 2) {
    // 这块本来就往多个后端分发：把 archiver 插进去又保持原策略 → 只归档一部分流量；
    // 强行 lb_policy first → 所有流量压到一台后端。两种都不该偷偷做。
    console.error(`[caddy-patch] 跳过 reverse_proxy ${b.tokens.join(' ')} —— 该块有 ${b.tokens.length} 个后端，自动接线会改变负载语义。`);
    console.error('             要么手工把 archiver 作为唯一入口（reverse_proxy 127.0.0.1:3010，archiver 的 ARCHIVER_UPSTREAM_URL 指到 VIP/某一台），');
    console.error('             要么在每个后端机器上分别装 archiver。');
    return SKIP_BLOCK;
  }

  const body = lines.slice(b.startLine + 1, b.endLine + 1);
  const actions = [{ line: b.startLine, action: 'replace', with: [`${indent}reverse_proxy ${[archiver, ...b.tokens].join(' ')} {`] }];
  const inserts = [];
  let policyRewrote = null;
  for (let j = 0; j < body.length; j++) {
    const s = body[j].replace(/#.*$/, '').trim();
    const m = /^lb_policy\s+(\S+)/.exec(s);
    if (m && m[1] !== 'first') policyRewrote = { line: b.startLine + 1 + j, from: m[1] };
  }
  if (policyRewrote) actions.push({ line: policyRewrote.line, action: 'replace', with: [`${inner}lb_policy first ${MARK} was: ${policyRewrote.from}`] });
  else if (!/lb_policy/.test(body.join('\n'))) inserts.push(`${inner}lb_policy first ${MARK}`);
  if (!/flush_interval/.test(body.join('\n'))) inserts.push(`${inner}flush_interval -1 ${MARK}`);

  if (multiLineBlock) {
    if (inserts.length) actions.push({ line: b.endLine, action: 'insertBefore', with: inserts });
  } else {
    actions.push({ line: b.startLine, action: 'insertAfter', with: inserts.concat([`${indent}}`]) });
  }
  return actions;
}

const edits = [];
let skipped = 0;
for (const b of target) {
  const actions = planBlock(b);
  if (actions === SKIP_BLOCK) {
    skipped++;
    continue;
  }
  edits.push(...actions);
}

if (!edits.length) {
  if (skipped) {
    console.error(`[caddy-patch] ${caddyfile}: ${skipped} 个 reverse_proxy 块被跳过，没有可自动接线的块 —— 需要手工处理`);
    process.exit(3);
  }
  console.log(`[caddy-patch] ${caddyfile}: ${REVERT ? '没有需要摘除的 archiver 接线' : '已经接好了'}（无需修改）`);
  process.exit(0);
}

const del = new Set();
const replaceAt = new Map();
const beforeAt = new Map();
const afterAt = new Map();
for (const e of edits) {
  if (e.action === 'delete') del.add(e.line);
  else if (e.action === 'replace') replaceAt.set(e.line, e.with);
  else {
    const map = e.action === 'insertBefore' ? beforeAt : afterAt;
    map.set(e.line, (map.get(e.line) || []).concat(e.with));
  }
}
const out = [];
for (let i = 0; i < lines.length; i++) {
  if (beforeAt.has(i)) out.push(...beforeAt.get(i));
  if (!del.has(i)) out.push(replaceAt.has(i) ? replaceAt.get(i).join('\n') : lines[i]);
  if (afterAt.has(i)) out.push(...afterAt.get(i));
}
// replaceAt 里可能一行塞了多行文本，摊平一下
const nextLines = out.flatMap((l) => l.split('\n'));
const next = nextLines.join('\n');
const changed = next !== original;

// 真 diff（LCS），只报实际变动的行和少量上下文
function preview() {
  const a = original.split('\n');
  const b = nextLines;
  if (a.length * b.length > 4000000) {
    console.log('    (文件过大，跳过 diff 预览)');
    return;
  }
  const n = a.length;
  const m = b.length;
  const dp = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
  for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) dp[i][j] = a[i] === b[j] ? dp[i + 1][j + 1] + 1 : Math.max(dp[i + 1][j], dp[i][j + 1]);
  const ops = [];
  for (let i = 0, j = 0; i < n || j < m; ) {
    if (i < n && j < m && a[i] === b[j]) {
      ops.push([' ', a[i]]);
      i++;
      j++;
    } else if (j >= m || (i < n && dp[i + 1][j] >= dp[i][j + 1])) ops.push(['-', a[i++]]);
    else ops.push(['+', b[j++]]);
  }
  const keep = new Set();
  ops.forEach((op, idx) => {
    if (op[0] === ' ') return;
    for (let k = idx - 2; k <= idx + 2; k++) if (k >= 0 && k < ops.length) keep.add(k);
  });
  let prev = -10;
  for (const idx of [...keep].sort((x, y) => x - y)) {
    if (idx !== prev + 1) console.log('    …');
    console.log(`  ${ops[idx][0]} ${ops[idx][1]}`);
    prev = idx;
  }
}

console.log(`[caddy-patch] ${caddyfile}: ${changed ? '需要修改' : '无需修改'} — reverse_proxy ${upstream} → reverse_proxy ${archiver} ${upstream}`);
if (changed) preview();
if (!changed) process.exit(0);
if (!APPLY) {
  console.log('[caddy-patch] dry-run，未写入。加 --apply 才会改文件。');
  process.exit(0);
}

const backup = `${caddyfile}.bak.${new Date().toISOString().replace(/[-:]/g, '').slice(0, 14)}`;
const mode = fs.statSync(caddyfile).mode & 0o777;
fs.writeFileSync(backup, original, { mode: 0o600 });
fs.writeFileSync(caddyfile, next, { mode });
console.log(`[caddy-patch] 已写入，原文件备份: ${backup}`);

// 找得到 caddy 就 validate；不过就立刻回滚，绝不留下坏配置
const caddyBin = process.env.CADDY_BIN || which('caddy');
if (caddyBin) {
  // caddy 只在文件名是 Caddyfile/*.caddyfile 时才自动认格式；显式带上更保险
  const adapter = /\.json$/i.test(caddyfile) ? [] : ['--adapter', 'caddyfile'];
  try {
    execFileSync(caddyBin, ['validate', '--config', caddyfile, ...adapter], { stdio: 'pipe' });
    console.log('[caddy-patch] caddy validate 通过');
  } catch (err) {
    fs.writeFileSync(caddyfile, original, { mode });
    console.error('[caddy-patch] caddy validate 失败，已回滚: ' + String(err.stderr || err.message).split('\n').slice(0, 6).join(' | '));
    process.exit(4);
  }
} else {
  console.log('[caddy-patch] 没找到 caddy 可执行文件，跳过 validate（请自行 caddy validate --config ' + caddyfile + '）');
}
process.exit(10);

function which(cmd) {
  for (const d of (process.env.PATH || '').split(':')) {
    const p = path.join(d, cmd);
    try {
      fs.accessSync(p, fs.constants.X_OK);
      return p;
    } catch {
      /* 继续找 */
    }
  }
  return null;
}
