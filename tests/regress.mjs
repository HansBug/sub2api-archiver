#!/usr/bin/env node
// 归档器回归测试：自己起一个假 sub2api + 随机端口，不碰线上服务和线上 spool。
// 迁移到新机器后可以先跑它，确认捕获链路本身是好的：node tests/regress.mjs
// 覆盖：显式上游 / 自动探测、透传、SSE 重组、工具调用扁平化、打码、跳过路径、截断与按方向上限、
//       身份关联（zap 日志 / 注入 x-request-id / 轮转 / 坏行 / 关闭）、会话派生、图片抽出与去重、multipart。
import { spawn } from 'node:child_process';
import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import zlib from 'node:zlib';
import path from 'node:path';
import crypto from 'node:crypto';
import net from 'node:net';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const BASE = path.join(os.tmpdir(), `sub2api-archiver-regress-${process.pid}`);
const SPOOL = process.env.TEST_SPOOL || path.join(BASE, 'spool');
const LOGF = path.join(BASE, 'sub2api.log'); // 假的 sub2api 日志（zap console 格式）
const MISSING_LOG = path.join(BASE, 'nope', 'sub2api.log');
fs.rmSync(BASE, { recursive: true, force: true });
fs.mkdirSync(SPOOL, { recursive: true });
fs.writeFileSync(LOGF, '');

// 端口每次随机取，避免上一轮崩溃留下的进程污染结果
const freePort = () => new Promise((res, rej) => { const s = net.createServer(); s.on('error', rej).listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => res(p)); }); });
const FAKE_PORT = await freePort();
const ARCH_PORT = await freePort();

let pass = 0;
let fail = 0;
const check = (name, cond, extra = '') => {
  if (cond) { pass++; console.log(`  ok   ${name}`); }
  else { fail++; console.log(`  FAIL ${name} ${extra}`); }
};

// ── 假 sub2api：既当上游，又按 zap console 格式打自己的日志（归档器只读它换 user_id）──
const USER_ID = 42;
const T = '\t';
const zapJson = (pairs) => '{' + pairs.map(([k, v]) => JSON.stringify(k) + ':' + (typeof v === 'number' || typeof v === 'boolean' ? String(v) : JSON.stringify(v))).join(', ') + '}';
const zapLine = (msg, pairs, src = 'handler/gateway_handler.go:655') =>
  new Date().toISOString().replace('Z', '').slice(0, 23) + '+0800' + T + 'INFO' + T + src + T + msg + T + zapJson(pairs) + '\n';

const logIdentity = (rid, cid, p, model, stream) =>
  fs.appendFileSync(LOGF, zapLine('sticky.selecting_account', [
    ['service', 'sub2api'], ['env', 'test'], ['component', 'http'],
    ['request_id', rid], ['client_request_id', ''], ['path', p], ['method', 'POST'],
    // 同一行里 client_request_id 出现两次（第一次是空的）——真实日志就是这样，解析必须取第一个非空
    ['client_request_id', cid], ['component', 'handler.gateway'],
    ['user_id', USER_ID], ['api_key_id', 7], ['group_id', 3], ['model', model], ['stream', stream],
    ['session_key', 'sess-log-1'], ['sticky_bound_account_id', 18],
  ]));
const logAccess = (rid, cid, p, model) =>
  fs.appendFileSync(LOGF, zapLine('http request completed', [
    ['service', 'sub2api'], ['request_id', rid], ['client_request_id', ''], ['path', p], ['method', 'POST'],
    ['client_request_id', cid], ['component', 'http.access'],
    ['status_code', 200], ['latency_ms', 1234], ['client_ip', '203.0.113.9'], ['protocol', 'HTTP/1.1'],
    ['account_id', 18], ['platform', p.includes('chat/completions') ? 'openai' : 'anthropic'], ['model', model],
  ], 'middleware/logger.go:82'));

const PNG_B64_1X1 = png(60, 60, 600).toString('base64'); // ≥ MIN_RAW_B64_CHARS，raw 扫描才敢认定是图
const SSE_IMAGE_MARKER = '"want_sse_image":true';

const fake = http.createServer((req, res) => {
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', async () => {
    const body = Buffer.concat(chunks).toString('utf8');
    const p = req.url.split('?')[0];
    if (p === '/health') { res.writeHead(200, { 'content-type': 'application/json' }); return res.end('{"ok":true}'); }
    // 真实 sub2api 会自己造 client_request_id 并回显在响应头上（本部署的上游账号也回显）
    const rid = req.headers['x-request-id'] || crypto.randomUUID();
    const cid = req.headers['x-client-request-id'] || crypto.randomUUID();
    const hdrs = { 'x-request-id': rid, 'x-client-request-id': cid, 'x-echo-xrequestid': String(req.headers['x-request-id'] || ''), 'x-fake-cid': cid };
    // 真 sub2api 的 access 行是在响应写完时打的，也就是说归档器 build() 的那一刻它才刚落地；
    // 这里让假上游晚 100ms 再回，把「跨行合并 status_code」从运气变成确定（poll 只有 20ms）
    await new Promise((r) => setTimeout(r, 100));
    // count_tokens 在真实日志里本来就没有身份行 —— 只打 access 行
    logAccess(rid, cid, p, p.includes('chat/completions') ? 'gpt-log' : 'claude-log');
    // count_tokens 在真实日志里本来就没有身份行，只有 access 行
    if (!p.includes('count_tokens')) logIdentity(rid, cid, p, p.includes('chat/completions') ? 'gpt-log' : 'claude-log', body.includes('"stream":true'));
    if (p === '/api/auth/login') { res.writeHead(200, { 'content-type': 'application/json' }); return res.end(JSON.stringify({ seen: true })); }
    if (p === '/v1/messages/count_tokens') { res.writeHead(200, { 'content-type': 'application/json', ...hdrs }); return res.end(JSON.stringify({ count: 1234 })); }
    if (p.startsWith('/v1/images/')) { res.writeHead(200, { 'content-type': 'application/json', ...hdrs }); return res.end(JSON.stringify({ created: 1, data: [{ b64_json: PNG_B64_1X1, revised_prompt: 'a cat' }] })); }
    if (p === '/v1/messages' && body.includes(SSE_IMAGE_MARKER)) {
      res.writeHead(200, { 'content-type': 'text/event-stream', ...hdrs });
      res.write(`event: image_generation.completed\ndata: ${JSON.stringify({ type: 'image_generation.completed', result: { b64_json: PNG_B64_1X1 } })}\n\n`);
      return res.write('data: [DONE]\n\n'), res.end();
    }
    if (p === '/v1/messages' && body.includes('"stream":true')) {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', ...hdrs });
      const ev = (n, d) => res.write(`event: ${n}\ndata: ${JSON.stringify(d)}\n\n`);
      ev('message_start', { type: 'message_start', message: { id: 'msg_1', model: 'claude-sonnet-5', usage: { input_tokens: 11, output_tokens: 0 } } });
      ev('content_block_start', { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } });
      ev('content_block_delta', { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: '你好' } });
      ev('content_block_delta', { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: '，世界' } });
      ev('content_block_stop', { type: 'content_block_stop', index: 0 });
      ev('message_delta', { type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 7 } });
      return ev('message_stop', { type: 'message_stop' }), res.end();
    }
    if (p === '/v1/chat/completions' && body.includes('UTF8_SPLIT_MARKER')) {
      // 把 SSE 字节流切在多字节字符「中间」（UTF-8 续字节之前），每段之间留空隙，确保归档器分块收到的是残缺字符
      res.writeHead(200, { 'content-type': 'text/event-stream', ...hdrs });
      const full = Buffer.from(
        ['你好，世界', '🚀汉字', '。'].map((t) => `data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: t } }] })}\n\n`).join('') + 'data: [DONE]\n\n',
        'utf8',
      );
      let from = 0;
      for (let i = 1; i < full.length; i++) {
        if ((full[i] & 0xc0) === 0x80) { // 续字节：在它前面切，前一段必然以不完整的字符结尾
          res.write(full.subarray(from, i));
          from = i;
          await new Promise((r) => setTimeout(r, 4));
        }
      }
      return res.end(full.subarray(from));
    }
    if (p === '/v1/chat/completions') {
      res.writeHead(200, { 'content-type': 'text/event-stream', ...hdrs });
      const w = (d) => res.write(`data: ${JSON.stringify(d)}\n\n`);
      w({ choices: [{ index: 0, delta: { role: 'assistant', content: '看' } }] });
      w({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, id: 'call_1', type: 'function', function: { name: 'get_weather', arguments: '{"ci' } }] } }] });
      w({ choices: [{ index: 0, delta: { tool_calls: [{ index: 0, function: { arguments: 'ty":"SF"}' } }] } }] });
      w({ choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }] });
      return res.write('data: [DONE]\n\n'), res.end();
    }
    if (p === '/v1/messages') {
      res.writeHead(200, { 'content-type': 'application/json', ...hdrs });
      return res.end(JSON.stringify({ id: 'msg_2', content: [{ type: 'text', text: 'non-stream reply' }], stop_reason: 'end_turn', usage: { input_tokens: 3, output_tokens: 4 } }));
    }
    res.writeHead(404, hdrs).end('{"error":"no route"}');
  });
});
await new Promise((r) => fake.listen(FAKE_PORT, '127.0.0.1', r));

// ── archiver ───────────────────────────────────────────────────────────────
function startArchiver(env) {
  const p = spawn(process.execPath, [path.join(ROOT, 'archiver.mjs')], {
    env: {
      ...process.env,
      ARCHIVER_LISTEN_PORT: String(ARCH_PORT),
      ARCHIVER_SPOOL_DIR: SPOOL,
      ARCHIVER_DRY_RUN: 'true',
      ARCHIVER_UPSTREAM_URL: '',
      // 必须显式指到假日志：这台机器真有 /root/sub2api/deploy/data/logs/sub2api.log，
      // 让自动探测命中它会让测试读到线上流量，结果就不确定了
      ARCHIVER_SUB2API_LOG: LOGF,
      ARCHIVER_IDENTITY_POLL_MS: '20',
      ...env,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  p.log = '';
  p.stdout.on('data', (c) => (p.log += c));
  p.stderr.on('data', (c) => (p.log += c));
  return p;
}
async function stop(p) {
  if (!p || p.exitCode !== null) return;
  p.kill('SIGTERM');
  for (let i = 0; i < 40 && p.exitCode === null; i++) await new Promise((r) => setTimeout(r, 50));
  if (p.exitCode === null) p.kill('SIGKILL');
  await new Promise((r) => setTimeout(r, 250)); // 让端口真正还回来
}
async function waitUp(ar) {
  for (let i = 0; i < 60; i++) {
    if (ar.killed || ar.exitCode) throw new Error('archiver 进程退了:\n' + ar.log);
    if (/FATAL/.test(ar.log)) throw new Error('archiver FATAL:\n' + ar.log);
    try { const r = await fetch(`http://127.0.0.1:${ARCH_PORT}/__archiver/info`); if (r.ok) return r.json(); } catch {}
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error('archiver 没起来:\n' + ar.log);
}
const req = (port, opts, body) => fetch(`http://127.0.0.1:${port}${opts.path}`, {
  method: opts.method || 'POST',
  headers: { 'content-type': 'application/json', ...(opts.headers || {}) },
  body,
  duplex: 'half',
}).then(async (r) => ({ status: r.status, text: await r.text(), ct: r.headers.get('content-type'), hdrs: Object.fromEntries(r.headers) }));

const IMG_NAME_RE = /^\d{8}_[^_]+_img_([0-9a-f]{64})\.([a-z0-9]{1,8})$/;
const pendDir = () => path.join(SPOOL, 'pending');
const pendNames = () => (fs.existsSync(pendDir()) ? fs.readdirSync(pendDir()) : []);
// 只解析文本记录：pending/ 里现在还有图片对象，gunzip 它会直接抛
const records = () => pendNames().filter((f) => f.endsWith('.json.gz')).map((f) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(pendDir(), f))).toString('utf8')));
const imageObjects = () => pendNames().filter((f) => IMG_NAME_RE.test(f)).map((f) => ({ name: f, sha: IMG_NAME_RE.exec(f)[1], bytes: fs.readFileSync(path.join(pendDir(), f)) }));
const waitRecords = async (n) => { for (let i = 0; i < 60; i++) { const r = records(); if (r.length >= n) return r; await new Promise((x) => setTimeout(x, 100)); } return records(); };
const waitImages = async (n) => { for (let i = 0; i < 40; i++) { const r = imageObjects(); if (r.length >= n) return r; await new Promise((x) => setTimeout(x, 100)); } return imageObjects(); };

// 一张能过尺寸嗅探的假 PNG（sniffImageDims 只读 IHDR，签名 + 头 + 填充 + IEND 就够）
function png(w = 8, h = 8, filler = 40000) {
  const sig = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const ihdr = Buffer.alloc(25);
  ihdr.writeUInt32BE(13, 0);
  ihdr.write('IHDR', 4);
  ihdr.writeUInt32BE(w, 8);
  ihdr.writeUInt32BE(h, 12);
  ihdr[16] = 8;
  ihdr[17] = 6;
  const idat = Buffer.concat([Buffer.alloc(4), Buffer.from('IDAT'), Buffer.alloc(filler, 0x61)]);
  const iend = Buffer.from([0, 0, 0, 0, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82]);
  return Buffer.concat([sig, ihdr, Buffer.alloc(4), idat.subarray(4), iend]);
}
const imgBlock = (buf, mime = 'image/png') => ({ type: 'image', source: { type: 'base64', media_type: mime, data: buf.toString('base64') } });
// Anthropic 的 source.data 是裸 base64（没有 data: 前缀），所以「有没有图」只能比正文里那串载荷本身
const b64head = (buf) => buf.toString('base64').slice(0, 48);
const hasB64 = (obj, buf) => JSON.stringify(obj).includes(b64head(buf));
const TEXT_MSG = (txt) => [{ role: 'user', content: txt }];
const msgBody = (content, extra = {}) => JSON.stringify({ model: 'claude-sonnet-5', max_tokens: 16, messages: [{ role: 'user', content }], ...extra });

// ── A. 主链路（两种上游解析模式）+ 身份 / 顶层字段 ─────────────────────────
for (const mode of ['explicit', 'autodetect']) {
  console.log(`\n=== 模式: ${mode === 'explicit' ? '显式 ARCHIVER_UPSTREAM_URL' : '留空 → 启动时自动探测'} ===`);
  fs.rmSync(SPOOL, { recursive: true, force: true });
  fs.writeFileSync(LOGF, '');
  const ar = startArchiver(mode === 'explicit' ? { ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` } : { ARCHIVER_UPSTREAM_CANDIDATES: `127.0.0.1:${FAKE_PORT}` });
  const info = await waitUp(ar);
  check(`${mode}: 上游解析正确`, info.upstream === `127.0.0.1:${FAKE_PORT}` || info.upstream === `http://127.0.0.1:${FAKE_PORT}`, info.upstream);
  check(`${mode}: info 带版本号`, typeof info.version === 'string' && info.version.length > 3, info.version);
  check(`${mode}: info 暴露 identity/images 状态`, info.stats?.identity?.state && info.stats?.images?.store === 'extract', JSON.stringify(info.stats?.identity));

  const sse = await req(ARCH_PORT, {
    path: '/v1/messages',
    headers: {
      'x-api-key': 'sk-test-12345', authorization: 'Bearer tok-secret-abc',
      'user-agent': 'claude-cli/2.1.260 (external, cli)', 'x-app': 'cli-bg',
      'anthropic-version': '2023-06-01',
    },
  }, JSON.stringify({ model: 'claude-sonnet-5', max_tokens: 64, stream: true, messages: TEXT_MSG('测试一下'), system: '你是助手' }));
  check(`${mode}: Anthropic SSE 透传`, sse.status === 200 && sse.text.includes('event: message_stop'), sse.text.slice(0, 80));
  check(`${mode}: 注入了 x-request-id`, /^[0-9a-f-]{36}$/.test(sse.hdrs['x-echo-xrequestid'] || ''), sse.hdrs['x-echo-xrequestid']);

  const oai = await req(ARCH_PORT, { path: '/v1/chat/completions', headers: { 'user-agent': 'python-requests/2.31' } }, JSON.stringify({ model: 'gpt-x', stream: true, messages: TEXT_MSG('weather?') }));
  check(`${mode}: OpenAI 流式透传`, oai.status === 200 && oai.text.includes('[DONE]'));

  const ns = await req(ARCH_PORT, { path: '/v1/messages' }, JSON.stringify({ model: 'claude-sonnet-5', max_tokens: 16, messages: TEXT_MSG('plain') }));
  check(`${mode}: 非流式 JSON 透传`, ns.status === 200 && ns.text.includes('non-stream reply'));

  const admin = await req(ARCH_PORT, { path: '/api/auth/login', method: 'POST' }, JSON.stringify({ email: 'secret@x.com', password: 'hunter2' }));
  check(`${mode}: 管理路径仍透传`, admin.status === 200);

  const recs = await waitRecords(3);
  if (recs.length < 3) {
    console.log('  [debug] spool 树:', pendNames().join(' ') || '(空)');
    console.log('  [debug] archiver 日志尾:\n' + ar.log.split('\n').slice(-12).map((l) => '    ' + l).join('\n'));
  }
  check(`${mode}: 只归档了 3 条网关请求`, recs.length === 3, `实际 ${recs.length}`);
  check(`${mode}: 无图流量不产生图片对象`, imageObjects().length === 0, imageObjects().map((o) => o.name).join(','));
  const anthropic = recs.find((r) => r.request.path === '/v1/messages' && r.response.is_stream);
  const nonstream = recs.find((r) => r.request.path === '/v1/messages' && !r.response.is_stream);
  check(`${mode}: 非流式记录也在`, nonstream && nonstream.reply.content[0].text === 'non-stream reply', JSON.stringify(nonstream?.reply?.content));
  check(`${mode}: SSE 重组出完整文本`, anthropic && anthropic.reply.content[0].text === '你好，世界', JSON.stringify(anthropic?.reply?.content));
  check(`${mode}: 记录了 usage / stop_reason`, anthropic && anthropic.reply.stop_reason === 'end_turn' && anthropic.reply.usage && anthropic.reply.usage.output_tokens === 7);
  check(`${mode}: summary 有 system/最后一条 user`, anthropic && anthropic.summary.system_preview && anthropic.summary.last_user_preview);
  check(`${mode}: header 打码`, anthropic && JSON.stringify(anthropic?.request?.headers).includes('redacted:sha256:'), JSON.stringify(anthropic.request.headers));
  check(`${mode}: 明文密钥不落盘`, !JSON.stringify(recs).includes('hunter2') && !JSON.stringify(recs).includes('sk-test-12345'));
  const oa = recs.find((r) => r.request.path === '/v1/chat/completions');
  const tu = oa && (oa.reply.content || []).filter((c) => c.type === 'tool_use');
  check(`${mode}: OpenAI 工具调用参数增量拼完整`, tu && tu.length === 1 && tu[0].input && tu[0].input.city === 'SF' && tu[0].name === 'get_weather', JSON.stringify(oa?.reply?.content));
  check(`${mode}: 流式标记 is_stream`, anthropic && anthropic.response.is_stream === true);
  check(`${mode}: 版本写进记录`, anthropic && typeof anthropic.archiver_version === 'string');

  // v2：顶层上下文字段
  check(`${mode}: schema_version=2`, recs.every((r) => r.schema_version === 2), JSON.stringify(recs.map((r) => r.schema_version)));
  const TOP_FIELDS = ['created_at', 'user_id', 'session_id', 'model', 'provider', 'source', 'request_type', 'endpoint', 'sub2api_request_type'];
  check(`${mode}: 9 个顶层字段齐全`, TOP_FIELDS.every((k) => k in anthropic), JSON.stringify(Object.keys(anthropic).slice(0, 16)));
  check(`${mode}: created_at === ts`, anthropic && anthropic.created_at === anthropic.ts, JSON.stringify([anthropic?.created_at, anthropic?.ts]));
  check(`${mode}: user_id 来自日志`, anthropic?.user_id === USER_ID, JSON.stringify(anthropic?.user_id));
  check(`${mode}: matched_on=injected_request_id（跨机器确定的那条路）`, anthropic?.identity?.matched_on === 'injected_request_id', JSON.stringify(anthropic?.identity?.matched_on));
  check(`${mode}: 注入标记写进 identity`, anthropic?.identity?.request_id_injected === true);
  check(`${mode}: 跨行合并出 status_code/latency_ms`, anthropic?.identity?.sub2api?.status_code === 200 && anthropic?.identity?.sub2api?.latency_ms === 1234, JSON.stringify(anthropic?.identity?.sub2api));
  check(`${mode}: 响应头的 x-client-request-id 也进了记录`, anthropic?.client_request_id === anthropic?.identity?.matched?.resp_client_request_id, JSON.stringify([anthropic?.client_request_id, anthropic?.identity?.matched]));
  check(`${mode}: provider 取日志 platform`, anthropic?.provider === 'anthropic' && oa?.provider === 'openai', JSON.stringify([anthropic?.provider, oa?.provider]));
  check(`${mode}: 真正答的模型优先于日志里的模型`, anthropic?.model === 'claude-sonnet-5', JSON.stringify(anthropic?.model));
  check(`${mode}: 非流式没有 reply.model 时退回日志模型`, nonstream?.model === 'claude-log', JSON.stringify(nonstream?.model));
  check(`${mode}: endpoint 规范化对得上 sub2api`, anthropic?.endpoint === '/v1/messages' && oa?.endpoint === '/v1/chat/completions', JSON.stringify([anthropic?.endpoint, oa?.endpoint]));
  check(`${mode}: request_type / sub2api_request_type 是两个域`, anthropic?.request_type === 'chat' && anthropic?.sub2api_request_type === 'stream' && nonstream?.sub2api_request_type === 'sync', JSON.stringify([anthropic?.request_type, anthropic?.sub2api_request_type, nonstream?.sub2api_request_type]));
  check(`${mode}: source 由 UA/x-app 判成 Agent`, anthropic?.source === 'Agent' && oa?.source === 'API', JSON.stringify([anthropic?.source, anthropic?.identity?.source_signal, oa?.source, oa?.identity?.source_signal]));
  check(`${mode}: 日志 session_key 优先于自报值`, anthropic?.session_id === 'sess-log-1' && anthropic?.identity?.session_id_source === 'log_session_hash', JSON.stringify([anthropic?.session_id, anthropic?.identity?.session_id_source]));
  check(`${mode}: identity 块记录了日志路径与状态`, anthropic?.identity?.log?.path === LOGF && anthropic?.identity?.log?.state === 'tailing', JSON.stringify(anthropic?.identity?.log));
  check(`${mode}: images 块存在且这台流量为 0 图`, anthropic?.images?.count === 0 && anthropic?.images?.mode === 'structured' && anthropic?.images?.store === 'extract', JSON.stringify(anthropic?.images));

  await stop(ar);
}

// ── B. 关联优先级 / 降级 ───────────────────────────────────────────────────
console.log('\n=== 身份: 关掉注入后走响应头，且转发头逐字节不变 ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
fs.writeFileSync(LOGF, '');
{
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_IDENTITY_REQUEST_ID: 'off' });
  await waitUp(ar);
  const r1 = await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('no inject'));
  check('注入关闭：上游没收到 x-request-id', r1.status === 200 && !r1.hdrs['x-echo-xrequestid'], JSON.stringify(r1.hdrs['x-echo-xrequestid']));
  const [rec] = await waitRecords(1);
  check('注入关闭：仍能靠响应头 join', rec?.identity?.matched_on === 'resp_client_request_id' && rec?.user_id === USER_ID, JSON.stringify([rec?.identity?.matched_on, rec?.user_id]));
  check('注入关闭：不打 injected 标记', rec?.identity?.request_id_injected === undefined);
  await stop(ar);
}

console.log('\n=== 身份: 客户端自带 x-request-id 时不覆盖 ===');
{
  fs.rmSync(SPOOL, { recursive: true, force: true });
  fs.writeFileSync(LOGF, '');
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar);
  const mine = 'client-owned-request-id-1';
  const r1 = await req(ARCH_PORT, { path: '/v1/messages', headers: { 'x-request-id': mine } }, msgBody('keep mine'));
  check('only_if_absent 不覆盖客户端的值', r1.hdrs['x-echo-xrequestid'] === mine, r1.hdrs['x-echo-xrequestid']);
  const [rec] = await waitRecords(1);
  check('仍能 join（靠 req_request_id）', rec?.user_id === USER_ID && ['req_request_id', 'resp_client_request_id', 'resp_request_id'].includes(rec?.identity?.matched_on), JSON.stringify(rec?.identity?.matched_on));
  await stop(ar);
}

console.log('\n=== 身份: 日志里本来就没有身份行（count_tokens） ===');
{
  fs.rmSync(SPOOL, { recursive: true, force: true });
  fs.writeFileSync(LOGF, '');
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar);
  const r1 = await req(ARCH_PORT, { path: '/v1/messages/count_tokens' }, JSON.stringify({ model: 'claude-sonnet-5', messages: TEXT_MSG('hi') }));
  check('count_tokens 照常 200', r1.status === 200);
  const [rec] = await waitRecords(1);
  check('resolution=no_identity_line 且 user_id=null', rec?.identity?.resolution === 'no_identity_line' && rec?.user_id === null, JSON.stringify([rec?.identity?.resolution, rec?.user_id]));
  check('request_type 区分出 count_tokens', rec?.request_type === 'count_tokens' && rec?.endpoint === '/v1/messages', JSON.stringify([rec?.request_type, rec?.endpoint]));
  check('没有 user_id 也有 user_key 可分人', typeof rec?.identity?.user_key === 'string' && rec.identity.user_key.length > 4, JSON.stringify(rec?.identity?.user_key));
  await stop(ar);
}

console.log('\n=== 身份: 关联整体关闭 / 日志不存在 ===');
{
  fs.rmSync(SPOOL, { recursive: true, force: true });
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_IDENTITY_ENABLED: 'false' });
  await waitUp(ar);
  const r1 = await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('identity off'));
  check('关闭后流量不受影响', r1.status === 200 && r1.text.includes('non-stream reply'));
  const [rec] = await waitRecords(1);
  check('关闭后不注入 x-request-id', !r1.hdrs['x-echo-xrequestid'] || r1.hdrs['x-echo-xrequestid'] === rec.request_id, JSON.stringify(r1.hdrs['x-echo-xrequestid']));
  check('resolution=resolver_disabled 且 user_id=null', rec?.identity?.resolution === 'resolver_disabled' && rec?.user_id === null, JSON.stringify([rec?.identity?.resolution, rec?.user_id]));
  check('关闭身份仍能出 session（派生）', typeof rec?.session_id === 'string' && rec.session_id.startsWith('derived:'), JSON.stringify(rec?.session_id));
  await stop(ar);

  fs.rmSync(SPOOL, { recursive: true, force: true });
  const ar2 = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_SUB2API_LOG: MISSING_LOG });
  const info = await waitUp(ar2);
  const r2 = await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('log missing'));
  check('日志不存在时流量照常 200', r2.status === 200);
  const [rec2] = await waitRecords(1);
  check('resolution=log_missing', rec2?.identity?.resolution === 'log_missing', JSON.stringify(rec2?.identity?.resolution));
  check('显式路径不存在时给了可操作的 warn', /identity_log_(not_found|missing|unreadable)/.test(ar2.log), ar2.log.slice(-300));
  check('info 里能看到日志状态', info.stats?.identity?.enabled === true && info.stats?.identity?.path === MISSING_LOG, JSON.stringify(info.stats?.identity));
  await stop(ar2);
}

console.log('\n=== 身份: 日志轮转 / 超长坏行 之后仍能 join ===');
{
  fs.rmSync(SPOOL, { recursive: true, force: true });
  fs.writeFileSync(LOGF, '');
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar);
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('before rotation'));
  const [ra] = await waitRecords(1);
  check('轮转前能 join', ra?.user_id === USER_ID, JSON.stringify(ra?.user_id));
  // lumberjack 式轮转：rename 走 + 新建同名文件（inode 变了，必须按 path 重开）
  fs.renameSync(LOGF, LOGF + '.1');
  fs.writeFileSync(LOGF, '');
  await new Promise((r) => setTimeout(r, 150));
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('after rotation'));
  const recs = await waitRecords(2);
  const rb = recs.find((r) => r.request_id !== ra.request_id);
  check('rename 轮转后仍能 join', rb?.user_id === USER_ID, JSON.stringify([rb?.identity?.resolution, rb?.user_id]));
  // 原地 truncate（size < offset → 归零重开），中间塞一条 3MB 的超长行和一条垃圾行：
  // 都必须被静默丢掉，后面的真行照样索引 —— 这条链路上任何异常都不该冒到请求路径
  fs.writeFileSync(LOGF, 'A'.repeat(3 * 1024 * 1024) + '\n' + zapLine('nonsense', [['service', 'sub2api'], ['component', 'http'], ['user_id', 999], ['request_id', 'garbage-line']]) + '\n');
  await new Promise((r) => setTimeout(r, 250));
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('after truncate+garbage'));
  const recs2 = await waitRecords(3);
  const rc = recs2.find((r) => r.request_id !== ra.request_id && r.request_id !== rb?.request_id);
  check('原地 truncate + 超长/坏行之后仍能 join', rc?.user_id === USER_ID, JSON.stringify([rc?.identity?.resolution, rc?.user_id]));
  check('垃圾行的 user_id 没被当成真身份（只有 42）', recs2.every((r) => r.user_id === null || r.user_id === USER_ID), JSON.stringify(recs2.map((r) => r.user_id)));
  const stInfo = await (await fetch(`http://127.0.0.1:${ARCH_PORT}/__archiver/info`)).json();
  check('超长行被计入 bad_lines（丢弃而非撑爆内存）', stInfo.stats?.identity?.bad_lines >= 1, JSON.stringify(stInfo.stats?.identity));
  check('超长行之后索引仍在长（lines 有增量）', stInfo.stats?.identity?.lines >= 5, JSON.stringify(stInfo.stats?.identity));
  await stop(ar);
}

// ── C. 截断 & 预算 ─────────────────────────────────────────────────────────
console.log('\n=== 边界: 大 body 截断 ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
fs.writeFileSync(LOGF, '');
{
  const ar2 = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_MAX_BODY_BYTES: '2048' });
  await waitUp(ar2);
  const big = JSON.stringify({ model: 'claude-sonnet-5', max_tokens: 8, messages: [{ role: 'user', content: 'x'.repeat(100000) }] });
  const r2 = await req(ARCH_PORT, { path: '/v1/messages' }, big);
  check('大请求体不被代理拒绝', r2.status === 200, String(r2.status));
  const [rec] = await waitRecords(1);
  check('请求体标 truncated', rec && rec.request.truncated === true, JSON.stringify({ tb: rec && rec.request.body_bytes, tr: rec && rec.request.truncated }));
  check('截断后保留前缀（不是整块丢弃）', rec && typeof rec.request.body === 'string' && rec.request.body.length > 100 && rec.request.body.length <= 2048, String(rec && rec.request.body && rec.request.body.length));
  check('上限按方向算：请求截断了响应仍完整', rec && !rec.response.truncated && rec.response.body && rec.response.body.content, JSON.stringify({ rt: rec && rec.request.truncated, st: rec && rec.response.truncated, rb: rec && rec.response.body_bytes_raw }));
  await stop(ar2);
}

console.log('\n=== 边界: 请求截断不影响响应重组 ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
{
  const ar3 = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_MAX_BODY_BYTES: '2048' });
  await waitUp(ar3);
  const sseBig = await req(ARCH_PORT, { path: '/v1/messages', headers: { 'x-api-key': 'sk-zzz' } }, JSON.stringify({ model: 'claude-sonnet-5', max_tokens: 64, stream: true, messages: [{ role: 'user', content: 'y'.repeat(60000) }] }));
  check('请求体超上限+流式：仍透传', sseBig.status === 200 && sseBig.text.includes('message_stop'));
  const [rec3] = await waitRecords(1);
  check('请求标 truncated', rec3 && rec3.request.truncated === true, JSON.stringify({ tr: rec3 && rec3.request.truncated }));
  check('流式重组没被请求侧配额连累', rec3 && rec3.reply.content[0].text === '你好，世界' && rec3.reply.usage.output_tokens === 7, JSON.stringify(rec3 && rec3.reply && rec3.reply.content));
  await stop(ar3);
}

// ── D. 图片 ────────────────────────────────────────────────────────────────
console.log('\n=== 图片: 抽出 / 去重 / 打桩 ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
fs.writeFileSync(LOGF, '');
{
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar);
  const P = png(8, 8, 40000);
  const P2 = png(16, 12, 40000);
  const one = await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([imgBlock(P), imgBlock(P2), { type: 'text', text: '这两张图' }]));
  check('带图请求照常 200', one.status === 200);
  const [rec] = await waitRecords(1);
  const objs = await waitImages(2);
  const shas = (rec?.images?.refs || []).map((r) => r.sha256).filter(Boolean);
  check('两张图各成一个对象', objs.length === 2, objs.map((o) => o.name).join(','));
  check('对象字节 = 解出来的 PNG 长度', objs.some((o) => o.bytes.length === P.length) && objs.some((o) => o.bytes.length === P2.length), objs.map((o) => o.bytes.length).join(','));
  check('对象名里 sha 与内容一致（内容寻址）', objs.every((o) => o.sha === crypto.createHash('sha256').update(o.bytes).digest('hex')), JSON.stringify(objs.map((o) => o.sha)));
  check('两个对象的 sha 就是 refs 里那两张图的 sha', new Set(objs.map((o) => o.sha)).size === 2 && objs.every((o) => shas.includes(o.sha)), JSON.stringify([shas.map((s) => s.slice(0, 8)), objs.map((o) => o.sha.slice(0, 8))]));
  check('对象 key = <prefix>images/年/月/日/sha前2位/sha.ext', rec?.images?.refs?.length === 2 && rec.images.refs.every((r) => new RegExp('^sub2api-archiver/images/\\d{4}/\\d{2}/\\d{2}/[0-9a-f]{2}/' + r.sha256 + '\\.png$').test(r.key || '')), JSON.stringify(rec?.images?.refs?.map((r) => r.key)));
  check('images 统计：2 张 / mode structured', rec?.images?.count === 2 && rec.images.mode === 'structured' && rec.images.image_count === 2, JSON.stringify(rec?.images?.count));
  check('spilled 与 inline 分得清', rec?.images?.spilled?.count === 2 && rec.images.inline.count === 0 && rec.images.bytes === P.length + P2.length, JSON.stringify(rec?.images?.spilled));
  check('by_mime 汇总', rec?.images?.request?.by_mime?.['image/png']?.count === 2, JSON.stringify(rec?.images?.request));
  check('refs 带 key/mime/宽高/field', rec?.images?.refs?.[0]?.key?.startsWith('sub2api-archiver/images/') && rec.images.refs[0].mime === 'image/png' && rec.images.refs[0].width === 8 && rec.images.refs[0].field === 'messages[0].content[0].source.data', JSON.stringify(rec?.images?.refs?.[0]));
  const bodyStr = JSON.stringify(rec.request.body);
  check('正文里 base64 被换成 URN 桩', !hasB64(rec.request.body, P) && !hasB64(rec.request.body, P2) && bodyStr.includes('urn:archiver:image:sha256:' + objs[0].sha) && bodyStr.includes('urn:archiver:image:sha256:' + objs[1].sha), bodyStr.slice(0, 220));
  check('桩仍是字符串（不改变 JSON 形状）', typeof rec.request.body.messages[0].content[0].source.data === 'string');
  check('stubbed 标了 true', rec?.images?.refs?.every((r) => r.stubbed === true));
  check('记录体积明显小于原请求', rec.request.body_bytes > 100000 && JSON.stringify(rec).length < 30000, JSON.stringify([rec.request.body_bytes, JSON.stringify(rec).length]));
  check('body_bytes 仍是真实上行字节数', rec.request.body_bytes_raw === Buffer.byteLength(msgBody([imgBlock(P), imgBlock(P2), { type: 'text', text: '这两张图' }])));

  // 第二轮重复发同一张图 → 命中进程内去重，桶里不新增对象
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([imgBlock(P), { type: 'text', text: '又发一次' }]));
  const recs = await waitRecords(2);
  const r2 = recs.find((r) => r.request_id !== rec.request_id);
  check('同图第二轮 → dedup', r2?.images?.spilled?.dedup === 1 && r2?.images?.refs?.[0]?.dedup === true && r2.images.refs[0].key === rec.images.refs[0].key, JSON.stringify(r2?.images?.spilled));
  await new Promise((r) => setTimeout(r, 250));
  check('去重没有多写对象（仍是 2 个）', imageObjects().length === 2, imageObjects().map((o) => o.name).join(','));
  check('image_size 取到真实宽高', r2?.images?.image_size === '8x8', JSON.stringify(r2?.images?.image_size));

  // 小图不抽（省对象数）
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([imgBlock(Buffer.alloc(64, 1)), { type: 'text', text: '小图' }]));
  const recs3 = await waitRecords(3);
  const r3 = recs3.find((r) => r.request_id !== rec.request_id && r.request_id !== r2.request_id);
  const SMALL = Buffer.alloc(64, 1);
  check('小于 inline_limit 的图留在内联', r3?.images?.inline?.count === 1 && r3.images.spilled.count === 0 && hasB64(r3.request.body, SMALL), JSON.stringify(r3?.images));
  check('内联图也计数', r3?.images?.count === 1 && r3.images.refs[0].spilled === undefined);
  await stop(ar);
}

console.log('\n=== 图片: 截断 body → 原始字节普查（不打桩、不丢数据） ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
{
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_MAX_BODY_BYTES: '4096' });
  await waitUp(ar);
  // 图片放在开头，保证 4096 字节的前缀里真的含 base64
  const TRUNC_IMG = png(4, 4, 60000);
  const r1 = await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([imgBlock(TRUNC_IMG), { type: 'text', text: 'z'.repeat(60000) }]));
  check('带大图的截断请求仍 200', r1.status === 200);
  const [rec] = await waitRecords(1);
  check('截断 → mode raw_scan', rec?.images?.mode === 'raw_scan', JSON.stringify([rec?.images?.mode, rec?.request?.truncated]));
  check('raw_scan 仍数出图', rec?.images?.count >= 1 && rec.images.bytes > 1000, JSON.stringify([rec?.images?.count, rec?.images?.bytes]));
  check('raw_scan 不打桩（截断前缀改不得）', rec?.images?.refs?.every((x) => x.stubbed === false) && hasB64(rec.request.body, TRUNC_IMG), JSON.stringify([rec?.images?.refs, String(rec?.request?.body).slice(0, 80)]));
  check('raw_scan 不算 sha（不为半张图付 CPU）', rec?.images?.refs?.every((x) => !x.sha256));
  check('不落任何图片对象', imageObjects().length === 0);
  check('raw_scan 也从字节前缀嗅出尺寸', rec?.images?.refs?.[0]?.width === 4 && rec.images.image_size === '4x4', JSON.stringify(rec?.images?.refs?.[0]));
  await stop(ar);
}

console.log('\n=== 图片: 上限 / 关闭 / 合规模式 ===');
{
  fs.rmSync(SPOOL, { recursive: true, force: true });
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_IMAGE_MAX_BYTES: '1' });
  await waitUp(ar);
  const OVER_LIMIT = png(8, 8, 40000);
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([imgBlock(OVER_LIMIT)]));
  const [rec] = await waitRecords(1);
  check('超单图上限 → skipped too_large', rec?.images?.skipped?.reason === 'too_large' && rec.images.skipped.count === 1, JSON.stringify(rec?.images?.skipped));
  check('被跳过的图保留内联、记录照旧', imageObjects().length === 0 && hasB64(rec.request.body, OVER_LIMIT));
  await stop(ar);

  fs.rmSync(SPOOL, { recursive: true, force: true });
  const ar2 = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_STORE_RAW: 'false', ARCHIVER_IMAGE_STORE: 'extract' });
  await waitUp(ar2);
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([imgBlock(png(8, 8, 40000))]));
  const [rec2] = await waitRecords(1);
  check('不存正文时强制 census（自相矛盾的组合）', rec2?.images?.store === 'census' && rec2.images.spilled.count === 0, JSON.stringify([rec2?.images?.store, rec2?.images?.spilled]));
  check('强制 census 只告警一次', (ar2.log.match(/images_store_forced_census/g) || []).length === 1, String((ar2.log.match(/images_store_forced_census/g) || []).length));
  check('census 下不落图片对象', imageObjects().length === 0);
  check('census 下正文字段本来就没有', rec2.request.body === undefined);
  await stop(ar2);

  fs.rmSync(SPOOL, { recursive: true, force: true });
  const ar3 = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_IMAGES_ENABLED: 'false' });
  await waitUp(ar3);
  const OFF_IMG = png(8, 8, 40000);
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([imgBlock(OFF_IMG)]));
  const [rec3] = await waitRecords(1);
  check('ARCHIVER_IMAGES_ENABLED=false → mode off 且说明原因', rec3?.images?.mode === 'off' && rec3.images.reason === 'images_disabled' && rec3.images.count === 0 && rec3.images.refs.length === 0, JSON.stringify(rec3?.images));
  check('关掉图片后正文原样保留 base64', hasB64(rec3.request.body, OFF_IMG) && imageObjects().length === 0);
  check('关掉图片时启动打一次 warn', /images_disabled/.test(ar3.log), ar3.log.slice(-200));
  await stop(ar3);
}

console.log('\n=== 图片: 响应侧只普查 / 占位串不误报 ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
{
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar);
  const r1 = await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([{ type: 'text', text: '画一只猫' }], { want_sse_image: true, stream: true }));
  check('SSE 图片事件透传', r1.status === 200 && r1.text.includes('image_generation.completed'));
  const [rec] = await waitRecords(1);
  check('SSE 响应里的 b64_json 被数到', rec?.images?.response?.count === 1 && rec.images.response.bytes > 40, JSON.stringify(rec?.images?.response));
  check('响应图尺寸从原始字节嗅出', rec?.images?.response?.image_size === '60x60' || rec?.images?.image_size === '60x60', JSON.stringify(rec?.images?.image_size));
  check('响应侧不抽对象（一次性内容）', imageObjects().length === 0);

  // 提示词/工具 schema 里的字面占位串不是图
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([{ type: 'text', text: '示例：data:image/...;base64,<P> 以及 {"type":"image_url","image_url":{"url":"data:image/...;base64,"}} 这样写' }]));
  const recs2 = await waitRecords(2);
  const r2 = recs2.find((r) => r.request_id !== rec.request_id);
  check('data:image/...;base64, 占位串不误报', r2?.images?.count === 0 && r2.images.mode === 'structured', JSON.stringify(r2?.images));
  await stop(ar);
}

console.log('\n=== 图片: multipart 只出 part 清单，不被 utf8 解码成乱码 ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
{
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar);
  const bnd = 'TESTBOUNDARY777';
  const file = png(8, 8, 5000);
  const mp = Buffer.concat([
    Buffer.from(`--${bnd}\r\nContent-Disposition: form-data; name="model"\r\n\r\ngpt-image-1\r\n`),
    Buffer.from(`--${bnd}\r\nContent-Disposition: form-data; name="prompt"\r\n\r\na cat\r\n`),
    Buffer.from(`--${bnd}\r\nContent-Disposition: form-data; name="image[]"; filename="a.png"\r\nContent-Type: image/png\r\n\r\n`),
    file,
    Buffer.from(`\r\n--${bnd}\r\nContent-Disposition: form-data; name="mask"; filename="m.png"\r\nContent-Type: image/png\r\n\r\n`),
    file,
    Buffer.from(`\r\n--${bnd}--\r\n`),
  ]);
  const r1 = await req(ARCH_PORT, { path: '/v1/images/edits', headers: { 'content-type': `multipart/form-data; boundary=${bnd}` } }, mp);
  check('multipart 请求照常 200', r1.status === 200 && r1.text.includes('b64_json'), String(r1.status));
  const [rec] = await waitRecords(1);
  check('标记为 multipart', rec?.request?.body_is_multipart === true && rec.request.body === undefined, JSON.stringify(Object.keys(rec?.request || {})));
  check('part 清单齐全（image[]/mask/model/prompt）', rec?.images?.multipart?.parts?.length === 4 && rec.images.multipart.parts.some((p) => p.name === 'image[]' && p.filename === 'a.png' && p.bytes === file.length) && rec.images.multipart.parts.some((p) => p.name === 'mask'), JSON.stringify(rec?.images?.multipart?.parts));
  check('文件 part 标了 image', rec?.images?.multipart?.parts?.filter((p) => p.image).length === 2);
  check('非文件字段按白名单留值', rec?.images?.multipart?.parts?.some((p) => p.name === 'model' && p.value === 'gpt-image-1'), JSON.stringify(rec?.images?.multipart?.parts?.slice(0, 2)));
  check('没有 U+FFFD 乱码', !JSON.stringify(rec).includes(String.fromCharCode(0xfffd)));
  check('request_type=image 且端点规范化', rec?.request_type === 'image' && rec?.endpoint === '/v1/images/edits', JSON.stringify([rec?.request_type, rec?.endpoint]));
  check('multipart 不落图片字节', imageObjects().length === 0);
  await stop(ar);
}

// ── E. 会话派生 ────────────────────────────────────────────────────────────
console.log('\n=== 会话: 无信号时按首轮 user 文本派生，且两轮一致 ===');
fs.rmSync(SPOOL, { recursive: true, force: true });
fs.writeFileSync(LOGF, '');
{
  // 关掉身份 → 没有日志 session_hash，也不该被任何自报值污染
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_IDENTITY_ENABLED: 'false' });
  await waitUp(ar);
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('同一个问题的第一轮'));
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody([{ type: 'text', text: '同一个问题的第一轮' }])); // 字符串 vs 块数组，规范化后应相同
  await req(ARCH_PORT, { path: '/v1/messages' }, msgBody('完全不同的另一件事'));
  const recs = await waitRecords(3);
  const [a, b, c] = ['同一个问题的第一轮', '同一个问题的第一轮', '完全不同的另一件事'].map((t) => recs.find((r) => JSON.stringify(r.request.body?.messages || '').includes(t))).filter(Boolean);
  check('两轮同文本得到同一个 derived:', a && b && a.session_id === b.session_id && a.session_id.startsWith('derived:'), JSON.stringify([a?.session_id, b?.session_id]));
  check('不同文本派生出不同会话', c && c.session_id !== a.session_id, JSON.stringify([a?.session_id, c?.session_id]));
  check('派生来源写进 identity', a?.identity?.session_id_source === 'derived_first_user');
  await stop(ar);

  fs.rmSync(SPOOL, { recursive: true, force: true });
  const ar2 = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar2);
  const sid = 'claude-session-abc-123';
  await req(ARCH_PORT, { path: '/v1/messages', headers: { 'x-claude-code-session-id': sid, 'user-agent': 'claude-cli/2.1.260 (external, cli)' } }, msgBody('带自报会话'));
  const [rec] = await waitRecords(1);
  check('有日志 session 时自报值让位', rec?.session_id === 'sess-log-1' && rec?.identity?.session_client_declared !== true, JSON.stringify([rec?.session_id, rec?.identity?.session_id_source]));
  await stop(ar2);

  fs.rmSync(SPOOL, { recursive: true, force: true });
  const ar3 = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`, ARCHIVER_IDENTITY_ENABLED: 'false', ARCHIVER_SESSION_DERIVE: 'false' });
  await waitUp(ar3);
  await req(ARCH_PORT, { path: '/v1/messages', headers: { 'x-claude-code-session-id': sid } }, msgBody('关派生只留自报'));
  const [rec3] = await waitRecords(1);
  check('关派生后自报会话仍可用且标记不可信', rec3?.session_id === sid && rec3.identity.session_client_declared === true, JSON.stringify([rec3?.session_id, rec3?.identity?.session_client_declared]));
  await stop(ar3);
}

// ── F. 上传聚合（容器格式 / 分组 / 上限 / 失败不丢数据）─────────────────────
// 这一段需要真上传，所以起了一个假桶：只认 PUT，把 key 和 body 记下来供断言。
const SPOOL_B = path.join(BASE, 'spool-b');
const BUCKET_PORT = await freePort();
let puts = [];
const bucketDown = { on: false };
const bucketSrv = http.createServer((req, res) => {
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => {
    if (req.method === 'PUT' && bucketDown.on) {
      res.writeHead(500, { 'content-type': 'application/xml' });
      return res.end('<Error><Code>InternalError</Code></Error>');
    }
    puts.push({ method: req.method, key: decodeURIComponent(req.url.split('/').slice(2).join('/')), body: Buffer.concat(chunks) });
    res.writeHead(200, { etag: '"fake-etag"' });
    res.end();
  });
});
await new Promise((r) => bucketSrv.listen(BUCKET_PORT, '127.0.0.1', r));

const BUCKET_ENV = {
  ARCHIVER_DRY_RUN: 'false',
  ARCHIVER_SPOOL_DIR: SPOOL_B,
  ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}`,
  ARCHIVER_BUCKET_ENDPOINT: `http://127.0.0.1:${BUCKET_PORT}`,
  ARCHIVER_BUCKET_REGION: 'us-east-1',
  ARCHIVER_BUCKET_NAME: 'fakebucket-1250000000',
  ARCHIVER_BUCKET_PREFIX: 'ar-test/',
  ARCHIVER_BUCKET_ACCESS_KEY: 'AKIDFAKE TEST',
  ARCHIVER_BUCKET_SECRET_KEY: 'SECRETFAKE',
  ARCHIVER_BUCKET_PATH_STYLE: 'true',
};
const pendB = () => (fs.existsSync(path.join(SPOOL_B, 'pending')) ? fs.readdirSync(path.join(SPOOL_B, 'pending')) : []);
const containers = () => puts.filter((p) => p.key.endsWith('.jsonl.gz'));
const singles = () => puts.filter((p) => p.key.endsWith('.json.gz'));
const imgKeys = () => puts.filter((p) => /\/images\//.test(p.key)).map((p) => p.key);
// 容器 = JSONL 再 gzip 的单个流：一行一条记录，逐行 parse 就是原来那条记录
const linesOf = (p) => zlib.gunzipSync(p.body).toString('utf8').split('\n').filter((l) => l.trim());
const recsOf = (p) => linesOf(p).map((l) => JSON.parse(l));
const wait = async (fn, ms = 8000) => {
  for (let i = 0; i < Math.ceil(ms / 100); i++) {
    const v = fn();
    if (v) return v;
    await new Promise((r) => setTimeout(r, 100));
  }
  return null;
};
const resetB = () => {
  puts = [];
  bucketDown.on = false;
  fs.rmSync(SPOOL_B, { recursive: true, force: true });
  fs.writeFileSync(LOGF, '');
};
// 会话由 header 决定（关掉身份 → 日志那条 sess-log-1 不参与），分组结果才可预测
const SESS_ENV = { ARCHIVER_IDENTITY_ENABLED: 'false' };
const sessReq = (sid, text) =>
  req(ARCH_PORT, { path: '/v1/messages', headers: sid ? { 'x-claude-code-session-id': sid } : {} }, msgBody(text));

// 一段「每条记录里都近似重复、但记录内部并不重复」的历史 —— agent 客户端就是这样的形状，
// 用它才能把「容器比各条单独 gzip 再相加更省」从说法变成断言
const HIST = Array.from({ length: 800 }, (_, i) => `m${i}:${((i * 2654435761) % 4294967291).toString(36)}`).join(' ');

console.log('\n=== 聚合: session 模式把同会话的若干条打成一个 JSONL 容器 ===');
resetB();
{
  // 这个块断言「A 三条 / B 两个容器」，所以必须等 5 条都进 pending 才许 flush。
  // 只有 age 能同时触发两个组（组里都凑不满 max_records），于是把 age 放到远大于发请求的耗时
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_AGE_MS: '3000' });
  const info = await waitUp(ar);
  check('聚合配置进 /__archiver/info', info.stats.batch?.mode === 'session' && info.stats.batch?.max_age_ms === 3000, JSON.stringify(info.stats.batch));
  for (const t of ['A1', 'A2', 'A3']) await sessReq('sess-A', t);
  for (const t of ['B1', 'B2']) await sessReq('sess-B', t);
  const cs = await wait(() => (containers().length >= 2 ? containers() : null));
  check('5 条记录聚合成 2 个容器（PUT 次数少于记录数）', !!cs && cs.length === 2, cs ? cs.length + ' 个' : pendB().join(','));
  if (cs) {
    const all = cs.flatMap(recsOf);
    check('每条记录都进了桶，且不重复', all.length === 5 && new Set(all.map((r) => r.request_id)).size === 5, JSON.stringify(all.map((r) => [r.session_id, r.request_id?.slice(0, 8)])));
    check('容器不混装会话', cs.every((p) => new Set(recsOf(p).map((r) => r.session_id)).size === 1), cs.map((p) => recsOf(p).map((r) => r.session_id).join('+')).join(' | '));
    check('按会话分组：A 三条 / B 两条', cs.map((p) => recsOf(p).length).sort().join(',') === '2,3', cs.map((p) => recsOf(p).length).join(','));
    check('容器 key 在 batches/ 且按日期分区', cs.every((p) => /^ar-test\/batches\/\d{4}\/\d{2}\/\d{2}\/[^/]+\.jsonl\.gz$/.test(p.key)), cs[0]?.key);
    check('容器名对同一组成员是确定的（时间戳+主机+b16）', cs.every((p) => /^\d{8}T\d{6}Z_[^_]+_b[0-9a-f]{16}\.jsonl\.gz$/.test(p.key.split('/').pop())), cs[0]?.key.split('/').pop());
    check('开聚合后不再有单记录对象', singles().length === 0, singles().map((p) => p.key).join(','));
    check('容器里每行仍是完整记录', all.every((r) => r.schema_version === 2 && r.ts && r.request && r.response && r.summary), JSON.stringify(Object.keys(all[0] || {}).slice(0, 6)));
    check('容器整体再 gzip 确有压缩', cs.every((p) => p.body.length < linesOf(p).join('').length + 1), cs.map((p) => `${p.body.length}/${linesOf(p).join('').length}`).join(','));
    // 容器日志行是 PUT 成功后才打的，比 puts 慢一拍；而且哪个会话先 flush 取决于扫描顺序，
    // 所以这里只等「行数对上容器数」，再断言每行字段齐全、records 加起来等于记录总数
    const bu = await wait(() => {
      const m = ar.log.match(/batch_uploaded[^\n]*/g);
      return m && m.length >= cs.length ? m : null;
    });
    check(
      'batch_uploaded 事件带 records/raw_bytes/bytes，且 records 加起来 = 记录数',
      !!bu && bu.length === cs.length && bu.every((l) => / key=\S+\.jsonl\.gz records=\d+ raw_bytes=\d+ bytes=\d+/.test(l)) && bu.reduce((s, l) => s + Number(/records=(\d+)/.exec(l)[1]), 0) === 5,
      (bu || ['（没有 batch_uploaded 行）']).join(' | ')
    );
    const byKey = cs.find((p) => recsOf(p)[0].session_id === 'sess-A');
    check('会话内顺序 = 时间顺序', byKey && JSON.stringify(recsOf(byKey).map((r) => r.request.body.messages[0].content)) === JSON.stringify(['A1', 'A2', 'A3']), byKey && recsOf(byKey).map((r) => r.request.body.messages[0].content).join(','));
  }
  await stop(ar);
}

console.log('\n=== 聚合: 重复的历史被同一个 deflate 窗口吃掉（容器 < 各条单独 gzip 之和）===');
resetB();
{
  // 按「凑满 3 条」flush，而不是等时间：age 触发会在第三条请求还没落地时就把前两条传走，
  // 于是容器里是 2 条而不是 3 条（断言变成和机器速度赛跑）。count 触发只可能在全到齐后发生
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_RECORDS: '3', ARCHIVER_BATCH_MAX_AGE_MS: '600000' });
  await waitUp(ar);
  for (const t of ['第一轮', '第二轮', '第三轮']) await sessReq('sess-H', HIST + ' ' + t);
  const cs = await wait(() => (containers().length ? containers() : null));
  const p = cs && cs[0];
  const each = p ? linesOf(p).map((l) => zlib.gzipSync(Buffer.from(l), { level: 6 }).length) : [];
  const sum = each.reduce((a, b) => a + b, 0);
  check('三条各带一份完整历史的记录聚合成一个容器', !!p && recsOf(p).length === 3, p ? `${cs.length}个容器/${recsOf(p).length}条` : pendB().join(','));
  check('容器比「每条单独 gzip 再相加」更省字节', !!p && p.body.length < sum, p ? `容器 ${p.body.length}B vs 分开 ${sum}B` : '');
  check('省下来的一半以上来自重复历史', !!p && p.body.length * 2 < sum, p ? `容器 ${p.body.length}B vs 分开 ${sum}B（每条 ${each.join('/')}B）` : '');
  check('容器里的三条记录本身没被打折（各自 body 完整）', !!p && recsOf(p).every((r) => (r.request.body.messages[0].content || '').length > 5000), p ? String(recsOf(p).map((r) => r.request.body_bytes).join('/')) : '');
  await stop(ar);
}

console.log('\n=== 聚合: BATCH_MODE=off 回到逐个对象（key 布局与 v1.2 相同）===');
resetB();
{
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'off' });
  await waitUp(ar);
  await sessReq('sess-A', 'off1');
  await sessReq('sess-A', 'off2');
  const s = await wait(() => (singles().length >= 2 ? singles() : null));
  check('off 模式一条记录一个对象', !!s && s.length === 2, s ? s.length : pendB().join(','));
  check('off 模式 key 仍是 <前缀>YYYY/MM/DD/<文件名>.json.gz', s && s.every((p) => /^ar-test\/\d{4}\/\d{2}\/\d{2}\/\d{8}T\d{6}Z_[^/]+\.json\.gz$/.test(p.key)), s?.[0]?.key);
  check('off 模式对象本身就是那条记录', s && JSON.parse(zlib.gunzipSync(s[0].body).toString('utf8')).request.body.messages[0].content.length > 0);
  check('off 模式 batches/ 下没有东西', containers().length === 0, containers().map((p) => p.key).join(','));
  await stop(ar);
}

console.log('\n=== 聚合: 上限（条数 / 字节）与不认识的记录不空等 ===');
resetB();
{
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_RECORDS: '2', ARCHIVER_BATCH_MAX_AGE_MS: '800' });
  await waitUp(ar);
  for (const t of ['C1', 'C2', 'C3', 'C4']) await sessReq('sess-C', t);
  const cs = await wait(() => (containers().length >= 2 && pendB().filter((n) => n.endsWith('.json.gz')).length === 0 ? containers() : null));
  check('MAX_RECORDS=2 时每个容器最多 2 条', !!cs && cs.every((p) => recsOf(p).length <= 2), cs ? cs.map((p) => recsOf(p).length).join(',') : pendB().join(','));
  check('4 条记录分装箱后一条不丢', cs && cs.flatMap(recsOf).length === 4, cs && String(cs.flatMap(recsOf).length));
  const st = await fetch(`http://127.0.0.1:${ARCH_PORT}/__archiver/info`).then((r) => r.json());
  check('容器数/记录数进 stats 计数', st.stats.batchContainers === 2 && st.stats.batchRecords === 4 && st.stats.batch.records === 4, JSON.stringify(st.stats.batch));
  await stop(ar);

  resetB();
  const ar2 = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_BYTES: '65536', ARCHIVER_BATCH_MAX_AGE_MS: '600', ARCHIVER_BATCH_MAX_RECORDS: '50' });
  await waitUp(ar2);
  const big = 'x'.repeat(60000);
  await sessReq('sess-D', big);
  await sessReq('sess-D', big);
  const cs2 = await wait(() => (containers().length >= 2 ? containers() : null));
  check('超过 MAX_BYTES 就在下一条前切断', !!cs2 && cs2.every((p) => linesOf(p).join('').length <= 65536 + 1), cs2 ? cs2.map((p) => linesOf(p).join('').length).join(',') : pendB().join(','));
  check('切剩下的下一轮照传（不丢）', cs2 && cs2.flatMap(linesOf).length === 2, cs2 && String(cs2.flatMap(linesOf).length));
  await stop(ar2);

  resetB();
  const ar3 = startArchiver({ ...BUCKET_ENV, ARCHIVER_IDENTITY_ENABLED: 'false', ARCHIVER_SESSION_DERIVE: 'false', ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_AGE_MS: '600000' });
  await waitUp(ar3);
  const t0 = Date.now();
  await sessReq(null, '没有任何身份线索');
  const cs3 = await wait(() => (containers().length ? containers() : null), 5000);
  check('谁都不认识的记录不空等 max_age，立刻单独成容器', !!cs3 && Date.now() - t0 < 5000 && recsOf(cs3[0]).length === 1, cs3 ? `${Date.now() - t0}ms/${recsOf(cs3[0]).length}条` : pendB().join(','));
  await stop(ar3);
}

console.log('\n=== 聚合: 图片永远不进容器（key 仍可单独 GET）===');
resetB();
{
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_AGE_MS: '700' });
  await waitUp(ar);
  const buf = png(200, 100, 60000);
  await req(ARCH_PORT, { path: '/v1/messages', headers: { 'x-claude-code-session-id': 'sess-img' } }, msgBody([{ type: 'text', text: '看图' }, imgBlock(buf)]));
  const cs = await wait(() => (containers().length ? containers() : null));
  const rec = cs && recsOf(cs[0])[0];
  check('图片对象单独 PUT 到 images/', imgKeys().length >= 1 && /\/images\/\d{4}\/\d{2}\/\d{2}\/[0-9a-f]{2}\/[0-9a-f]{64}\.png$/.test(imgKeys()[0]), imgKeys().join(','));
  check('容器里那条记录的 refs 指向桶里的图片对象', !!rec && rec.images.refs.length >= 1 && puts.some((p) => p.key === rec.images.refs[0].key), rec && JSON.stringify(rec.images.refs?.[0]?.key));
  check('容器内容纳的是打了桩的记录（不含 base64）', !!rec && !linesOf(cs[0])[0].includes('base64,') && rec.images.spilled.count >= 1, rec && String(rec.images.spilled.count));
  check('聚合模式下没有单记录对象', singles().length === 0, singles().map((p) => p.key).join(','));
  await stop(ar);
}

console.log('\n=== 聚合: 桶 500 时成员留在 pending，恢复后照传 ===');
resetB();
{
  bucketDown.on = true;
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_RECORDS: '2', ARCHIVER_BATCH_MAX_AGE_MS: '600000' });
  await waitUp(ar);
  await sessReq('sess-E', '桶挂了1');
  await sessReq('sess-E', '桶挂了2');
  const stuck = await wait(() => (/upload_retry/.test(ar.log) && pendB().filter((n) => n.endsWith('.json.gz')).length === 2 ? true : null));
  check('PUT 失败时成员不删（退避记在组上）', !!stuck && containers().length === 0, (ar.log.match(/upload_retry[^\n]*/) || [''])[0]);
  bucketDown.on = false;
  const cs = await wait(() => (containers().length ? containers() : null), 15000);
  check('桶恢复后同一个容器传成功，两条都在', !!cs && recsOf(cs[0]).length === 2, cs ? recsOf(cs[0]).length : '没传');
  check('恢复后 pending 清空', (await wait(() => (pendB().filter((n) => n.endsWith('.json.gz')).length === 0 ? true : null), 5000)) === true, pendB().join(','));
  check('退避记在组键上（group=s:sess-E）', /upload_retry group=s:sess-E records=2 attempts=1 err=\S+ retry_in_ms=\d+/.test(ar.log), (ar.log.match(/upload_retry[^\n]*/) || [''])[0].slice(0, 160));
  await stop(ar);
}

console.log('\n=== 聚合: window 模式跨会话混装 / --unwrap 还原 ===');
resetB();
{
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'window', ARCHIVER_BATCH_MAX_RECORDS: '3', ARCHIVER_BATCH_MAX_AGE_MS: '600000' });
  await waitUp(ar);
  await sessReq('sess-W1', 'w1');
  await sessReq('sess-W2', 'w2');
  await sessReq('sess-W3', 'w3');
  const cs = await wait(() => (containers().length ? containers() : null));
  check('window 模式不同会话也进同一个容器', !!cs && cs.length === 1 && recsOf(cs[0]).length === 3, cs ? `${cs.length}个/${recsOf(cs[0]).length}条` : pendB().join(','));
  if (cs) {
    const f = path.join(BASE, 'unwrap-me.jsonl.gz');
    fs.writeFileSync(f, cs[0].body);
    const out = await new Promise((resolve) => {
      const p = spawn(process.execPath, [path.join(ROOT, 'archiver.mjs'), '--unwrap', f], { env: { ...process.env, ARCHIVER_SPOOL_DIR: path.join(BASE, 'no-spool') } });
      let so = '';
      p.stdout.on('data', (c) => (so += c));
      p.stderr.on('data', () => {});
      p.on('exit', () => resolve(so));
    });
    const ulines = out.split('\n').filter((l) => l.trim());
    check('--unwrap 打出一行一条 JSON', ulines.length === 3 && ulines.every((l) => JSON.parse(l).schema_version === 2), String(ulines.length));
    const piped = await new Promise((resolve) => {
      const p = spawn(process.execPath, [path.join(ROOT, 'archiver.mjs'), '--unwrap', '-'], { stdio: ['pipe', 'pipe', 'ignore'] });
      let so = '';
      p.stdout.on('data', (c) => (so += c));
      p.stdin.end(cs[0].body);
      p.on('exit', () => resolve(so));
    });
    check('--unwrap - 从 stdin 读（curl 管道可用）', piped.split('\n').filter((l) => l.trim()).length === 3);
  }
  await stop(ar);
}

console.log('\n=== 聚合: 坏文件不拖累别人 ===');
resetB();
{
  fs.mkdirSync(path.join(SPOOL_B, 'pending'), { recursive: true });
  fs.writeFileSync(path.join(SPOOL_B, 'pending', '20260101T000000Z_badhost_deadbeef-0000-0000-0000-000000000000.json.gz'), Buffer.from('这不是 gzip'));
  const ar = startArchiver({ ...BUCKET_ENV, ...SESS_ENV, ARCHIVER_BATCH_MODE: 'session', ARCHIVER_BATCH_MAX_AGE_MS: '500' });
  await waitUp(ar);
  await sessReq('sess-F', '正常记录');
  const cs = await wait(() => (containers().length ? containers() : null));
  const bad = await wait(() => (singles().length ? singles() : null));
  check('解析不了的 pending 文件单独走逐个 PUT', !!bad && bad[0].key.endsWith('deadbeef-0000-0000-0000-000000000000.json.gz'), bad ? bad[0].key : pendB().join(','));
  check('坏文件不影响同会话正常记录进容器', !!cs && recsOf(cs[0])[0].session_id === 'sess-F', cs && JSON.stringify(cs.map((p) => recsOf(p).length)));
  await stop(ar);
}

console.log('\n=== SSE 流式重组：多字节字符被切在两个网络分块之间不能变成 U+FFFD ===');
{
  fs.rmSync(SPOOL, { recursive: true, force: true });
  fs.writeFileSync(LOGF, '');
  const ar = startArchiver({ ARCHIVER_UPSTREAM_URL: `http://127.0.0.1:${FAKE_PORT}` });
  await waitUp(ar);
  const r1 = await req(ARCH_PORT, { path: '/v1/chat/completions' }, JSON.stringify({ model: 'gpt-x', stream: true, messages: [{ role: 'user', content: 'UTF8_SPLIT_MARKER' }] }));
  check('切断字符的流式响应：客户端拿到完整原文', r1.status === 200 && r1.text.includes('你好，世界') && r1.text.includes('🚀汉字') && r1.text.includes('[DONE]'), r1.text.slice(0, 120));
  const [rec] = await waitRecords(1);
  const txt = (rec?.reply?.content || []).filter((c) => c.type === 'text').map((c) => c.text).join('');
  check('切断字符：reply 与上游发出的文本逐字相同（含 4 字节 emoji）', txt === '你好，世界🚀汉字。', JSON.stringify(txt));
  check('切断字符：整条记录里没有 U+FFFD 替换字符', !JSON.stringify(rec).includes('\uFFFD') && !JSON.stringify(rec).includes('\ufffd'));
  check('切断字符：response.body 原文与客户端收到的一致', rec?.response?.body === r1.text, JSON.stringify([rec?.response?.body?.length, r1.text.length]));
  await stop(ar);
}

fake.close();
await new Promise((r) => setTimeout(r, 200));
if (!process.env.KEEP_SPOOL && !fail) fs.rmSync(BASE, { recursive: true, force: true });

console.log(`\n结果: ${pass} 通过, ${fail} 失败${fail ? `  spool 留在 ${SPOOL} 可查` : ''}`);
process.exit(fail ? 1 : 0);
