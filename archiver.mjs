#!/usr/bin/env node
/**
 * sub2api request archiver
 *
 * 一个独立的 tee 反向代理：Caddy -> archiver -> sub2api。
 * 完整记录用户请求体、模型回复（含 SSE 流式重组出的文本/思考/工具调用）、
 * 元数据，先落本地 spool（不阻塞请求路径），再由后台循环异步上传到 S3 兼容桶。
 *
 * 不依赖任何 npm 包，只需要 Node >= 20，因此整目录拷到别的服务器上
 * 执行 install.sh 就能迁移（见同目录 README.md）。
 *
 *   node archiver.mjs --check            检查配置 / 打印生效配置
 *   node archiver.mjs --verify-bucket    往桶里写一个测试对象并读回
 *   node archiver.mjs --check-identity   诊断 user_id 为什么是 null（日志路径/可读性/索引样本）
 *   node archiver.mjs --stats            打印 spool 与运行统计
 *   node archiver.mjs --version          打印版本
 *
 * ARCHIVER_UPSTREAM_URL 留空时会自动探测本机哪个端口是 sub2api
 * （候选见 ARCHIVER_UPSTREAM_CANDIDATES），换机器时少填一项。
 */

import http from 'node:http';
import net from 'node:net';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import zlib from 'node:zlib';
import crypto from 'node:crypto';
import { promisify } from 'node:util';
import { StringDecoder } from 'node:string_decoder';

const gzipAsync = promisify(zlib.gzip);
const gunzipAsync = promisify(zlib.gunzip);
const inflateAsync = promisify(zlib.inflate);
const brotliDecompressAsync = promisify(zlib.brotliDecompress);
const zstdDecompressAsync = promisify(zlib.zstdDecompress);

// ---------------------------------------------------------------------------
// 配置
// ---------------------------------------------------------------------------

const env = (name, def = '') => (process.env[name] !== undefined && process.env[name] !== '' ? process.env[name] : def);
const envInt = (name, def) => {
  const v = env(name, '');
  if (v === '') return def;
  const n = Number(v);
  return Number.isFinite(n) ? n : def;
};
const envBool = (name, def) => {
  const v = env(name, '').toLowerCase();
  if (v === '') return def;
  return v === '1' || v === 'true' || v === 'yes' || v === 'on';
};

const normEndpoint = (v) => {
  const s = String(v || '').trim().replace(/\/+$/, '');
  if (!s) return '';
  return /^https?:\/\//i.test(s) ? s : `https://${s}`;
};

const VERSION = '1.3.0';

// 所有可调项都是 ARCHIVER_* 环境变量：同一份代码可以跑在不同机器 / 不同 sub2api 部署形态上。
const CFG = {
  version: VERSION,
  listenHost: env('ARCHIVER_LISTEN_HOST', '127.0.0.1'),
  listenPort: envInt('ARCHIVER_LISTEN_PORT', 3010),
  // 留空 = 启动时自动探测（见 detectUpstream），显式配置则完全不探测
  upstream: env('ARCHIVER_UPSTREAM_URL'),
  upstreamCandidates: env('ARCHIVER_UPSTREAM_CANDIDATES', '127.0.0.1:3000,127.0.0.1:8080,127.0.0.1:8000,127.0.0.1:3001'),
  spoolDir: env('ARCHIVER_SPOOL_DIR', '/var/lib/sub2api-archiver/spool'),
  hostname: env('ARCHIVER_HOSTNAME', os.hostname()),
  // 只归档模型网关路径，管理后台/登录/静态资源一律不记录请求体
  capturePaths: new RegExp(
    env(
      'ARCHIVER_CAPTURE_PATHS',
      '^/(v1|v1beta|antigravity/v1|antigravity/v1beta|backend-api/codex|responses|chat/completions|images/|api/event_logging)(/|\\?|$)',
    ),
  ),
  skipPaths: new RegExp(env('ARCHIVER_SKIP_PATHS', '^/(v1|v1beta|antigravity/v1|antigravity/v1beta)/models(\\?|$)|^/v1/usage$|^/health$|/__archiver/')),
  maxBodyBytes: envInt('ARCHIVER_MAX_BODY_BYTES', 8 * 1024 * 1024),
  // 归档用的内存上限（默认约等于内存的 3%，32MB~256MB）：超限时该请求只存元数据，代理本身不受影响
  captureBudgetBytes: envInt('ARCHIVER_CAPTURE_BUDGET_BYTES', Math.min(256 * 1024 * 1024, Math.max(32 * 1024 * 1024, Math.round(os.totalmem() * 0.03)))),
  archiveConcurrency: envInt('ARCHIVER_ARCHIVE_CONCURRENCY', 4),
  storeRaw: envBool('ARCHIVER_STORE_RAW', true),
  redactHeaders: env('ARCHIVER_REDACT_HEADERS', 'authorization,x-api-key,x-goog-api-key,openai-authorization,proxy-authorization,cookie,set-cookie,anthropic-auth-token').toLowerCase(),
  noRedact: envBool('ARCHIVER_NO_REDACT', false),
  flushIntervalMs: envInt('ARCHIVER_FLUSH_INTERVAL_MS', 1000),
  uploadConcurrency: envInt('ARCHIVER_UPLOAD_CONCURRENCY', 3),
  uploadTimeoutMs: envInt('ARCHIVER_UPLOAD_TIMEOUT_MS', 60000),
  maxSpoolBytes: envInt('ARCHIVER_MAX_SPOOL_BYTES', 20 * 1024 * 1024 * 1024),
  dryRun: envBool('ARCHIVER_DRY_RUN', false),
  // ---- 身份：只读 sub2api 日志换 user_id / session / provider ----
  identityEnabled: envBool('ARCHIVER_IDENTITY_ENABLED', true),
  sub2ApiLog: env('ARCHIVER_SUB2API_LOG'), // 空=自动探测；'off'=关闭关联（user_id 恒为 null）
  requestIdInject: env('ARCHIVER_IDENTITY_REQUEST_ID', 'only_if_absent').toLowerCase(), // off=不注入
  identityIndexBytes: envInt('ARCHIVER_IDENTITY_INDEX_BYTES', 32 * 1024 * 1024),
  sessionDerive: envBool('ARCHIVER_SESSION_DERIVE', true),
  // ---- 图片：普查 + 抽成独立对象去重 ----
  imagesEnabled: envBool('ARCHIVER_IMAGES_ENABLED', true),
  imageStore: env('ARCHIVER_IMAGE_STORE', 'extract').toLowerCase(), // extract|census|off
  imageInlineLimit: envInt('ARCHIVER_IMAGE_INLINE_LIMIT', 32 * 1024),
  imageMaxBytes: envInt('ARCHIVER_IMAGE_MAX_BYTES', 8 * 1024 * 1024),
  imageMaxPerRecord: envInt('ARCHIVER_IMAGE_MAX_PER_RECORD', 32),
  imageDedup: env('ARCHIVER_IMAGE_DEDUP', 'memory').toLowerCase(), // memory|off|head
  // ---- 上传聚合：只在上传侧把同一会话的多条记录打成一个容器对象，请求路径与落盘不变 ----
  batchMode: env('ARCHIVER_BATCH_MODE', 'session').toLowerCase(), // off|session|window
  batchMaxRecords: Math.max(1, envInt('ARCHIVER_BATCH_MAX_RECORDS', 100)),
  batchMaxBytes: Math.max(64 * 1024, envInt('ARCHIVER_BATCH_MAX_BYTES', 4 * 1024 * 1024)),
  batchMaxAgeMs: Math.max(0, envInt('ARCHIVER_BATCH_MAX_AGE_MS', 120000)),
  batchGzipLevel: Math.min(9, Math.max(1, envInt('ARCHIVER_BATCH_GZIP_LEVEL', 6))), // 容器 gzip 级别：6 压得最小，3 约快 3 倍、体积大 ~20%（128MB 容器实测 5.4s→1.9s CPU）
  shutdownGraceMs: Math.max(1000, envInt('ARCHIVER_SHUTDOWN_GRACE_MS', 20000)), // 收到 SIGTERM 后最多等多久让在途请求与记录落盘（容器的 stop_grace_period 要大于它）
  batchScanLimit: Math.max(1, envInt('ARCHIVER_BATCH_SCAN_LIMIT', 300)), // 每轮最多读多少个 pending 文件来决定分组
  bucket: {
    // endpoint 漏写 scheme 是最常见的填法错误，会让后面 new URL() 直接抛
    endpoint: normEndpoint(env('ARCHIVER_BUCKET_ENDPOINT')),
    region: env('ARCHIVER_BUCKET_REGION', 'us-east-1'),
    name: env('ARCHIVER_BUCKET_NAME'),
    prefix: env('ARCHIVER_BUCKET_PREFIX', 'sub2api-archiver/'),
    accessKey: env('ARCHIVER_BUCKET_ACCESS_KEY'),
    secretKey: env('ARCHIVER_BUCKET_SECRET_KEY'),
    sessionToken: env('ARCHIVER_BUCKET_SESSION_TOKEN'),
    pathStyle: envBool('ARCHIVER_BUCKET_PATH_STYLE', false),
  },
};

CFG.bucket.prefix = CFG.bucket.prefix.replace(/^\/+/, '').replace(/([^/])$/, '$1/');

// 枚举写错就退回安全值：否则一个拼写错误会退化成「静默关掉某个功能」，最难查
const oneOf = (v, allowed, def) => (allowed.includes(v) ? v : def);
CFG.requestIdInject = oneOf(CFG.requestIdInject, ['only_if_absent', 'off'], 'only_if_absent');
CFG.imageStore = oneOf(CFG.imageStore, ['extract', 'census', 'off'], 'extract');
CFG.imageDedup = oneOf(CFG.imageDedup, ['memory', 'off', 'head'], 'memory');
CFG.batchMode = oneOf(CFG.batchMode, ['off', 'session', 'window'], 'session');

// 模板里的 REPLACE-xxx 占位不算已配置：否则一上来就对着一个不存在的桶疯狂重试上传
const notFilled = (v) => !v || /REPLACE/i.test(v);
const bucketConfigured = !notFilled(CFG.bucket.endpoint) && !notFilled(CFG.bucket.name) && !notFilled(CFG.bucket.accessKey) && !notFilled(CFG.bucket.secretKey);

// ---------------------------------------------------------------------------
// 日志与统计
// ---------------------------------------------------------------------------

const STATS = {
  startedAt: Date.now(),
  proxied: 0,
  captured: 0,
  captureSkippedBudget: 0,
  spoolWrites: 0,
  spoolWriteErrors: 0,
  uploads: 0,
  uploadErrors: 0,
  uploadsBytes: 0,
  lastUploadError: null,
  lastUploadOkAt: null,
  prunedFiles: 0,
  inFlightCaptures: 0,
  inFlightProxied: 0,
  identityHits: 0,
  identityMisses: 0,
  identityResynced: 0,
  identityBadLines: 0,
  imageSpills: 0,
  imageSpillBytes: 0,
  imageDedupSkips: 0,
  imageSpillErrors: 0,
  batchContainers: 0,
  batchRecords: 0,
};

const log = (level, msg, fields = {}) => {
  const parts = [];
  for (const [k, v] of Object.entries(fields)) {
    if (v === undefined || v === null) continue;
    parts.push(`${k}=${typeof v === 'object' ? JSON.stringify(v) : String(v).replace(/\s+/g, '_')}`);
  }
  process.stdout.write(`${new Date().toISOString()} ${level.toUpperCase().padEnd(5)} ${msg}${parts.length ? ' ' + parts.join(' ') : ''}\n`);
};

// 全局内存预算：超预算时降级为「只存元数据」，保证代理本身永不被归档拖垮
const budget = {
  used: 0,
  reserve(n) {
    if (this.used + n > CFG.captureBudgetBytes) return false;
    this.used += n;
    return true;
  },
  release(n) {
    this.used = Math.max(0, this.used - n);
  },
};

// ---------------------------------------------------------------------------
// 工具函数
// ---------------------------------------------------------------------------

const sha256hex = (buf) => crypto.createHash('sha256').update(buf).digest('hex');
const HOP_BY_HOP = new Set(['connection', 'keep-alive', 'proxy-connection', 'te', 'trailer', 'transfer-encoding', 'upgrade', 'proxy-authenticate']);

function fmtTs(d = new Date()) {
  return d.toISOString().replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');
}

function safeId(s) {
  return String(s || '').replace(/[^A-Za-z0-9_.-]/g, '').slice(0, 64);
}

function headerValue(v) {
  return Array.isArray(v) ? v.join(', ') : v;
}

function filterHeaders(raw, { extraRedact = [] } = {}) {
  const out = {};
  const redactList = CFG.noRedact ? [] : new Set([...CFG.redactHeaders.split(',').map((s) => s.trim()).filter(Boolean), ...extraRedact]);
  for (const [k, v] of Object.entries(raw)) {
    const lk = k.toLowerCase();
    let val = headerValue(v);
    if (redactList.has(lk)) {
      const h = crypto.createHash('sha256').update(String(val)).digest('hex').slice(0, 16);
      val = `redacted:sha256:${h}:len=${String(val).length}`;
    }
    out[lk] = val;
  }
  return out;
}

function sniffText(buf, contentType) {
  if (!buf || !buf.length) return { kind: 'empty' };
  const ct = String(contentType || '').toLowerCase();
  // multipart 的 preamble 全是可打印 ASCII，只看头 32 字节会判成 text，随后 utf8 解码
  // 会把图片字节变成带 U+FFFD 的乱码（有损、且比原来更大）→ 先按 content-type 判掉
  if (ct.startsWith('multipart/')) {
    const m = /boundary\s*=\s*("?)([^";]+)\1/i.exec(ct);
    return { kind: 'multipart', boundary: m ? m[2] : null };
  }
  const head = buf.subarray(0, 32);
  for (const b of head) if (b < 9 || (b > 13 && b < 32)) return { kind: 'binary' };
  return { kind: 'text' };
}

// ---------------------------------------------------------------------------
// SSE 解析与流式回复重组
// ---------------------------------------------------------------------------

class SseParser {
  constructor(onEvent) {
    this.onEvent = onEvent;
    this.rest = '';
  }
  push(str) {
    this.rest += str;
    let nl;
    while ((nl = this.rest.indexOf('\n')) !== -1) {
      const line = this.rest.slice(0, nl).replace(/\r$/, '');
      this.rest = this.rest.slice(nl + 1);
      this.#handleLine(line);
    }
  }
  end() {
    if (this.rest) this.#handleLine(this.rest);
    this.#dispatch();
  }
  #data = [];
  #event = '';
  #handleLine(line) {
    if (line === '') return this.#dispatch();
    if (line.startsWith(':')) return; // 注释 / ping
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? '' : line.slice(colon + 1);
    if (value.startsWith(' ')) value = value.slice(1);
    if (field === 'event') this.#event = value;
    else if (field === 'data') this.#data.push(value);
  }
  #dispatch() {
    if (!this.#data.length && !this.#event) return;
    const data = this.#data.join('\n');
    const event = this.#event || (data ? 'message' : '');
    this.#data = [];
    this.#event = '';
    if (!data && !event) return;
    let parsed = null;
    const trimmed = data.trim();
    if (trimmed && trimmed !== '[DONE]') {
      try {
        parsed = JSON.parse(trimmed);
      } catch {
        parsed = null;
      }
    }
    try {
      this.onEvent({ event, data: trimmed, json: parsed });
    } catch {
      /* 重组失败不影响代理 */
    }
  }
}

/** 把流式事件重组成一次完整的 assistant 回复 */
class ReplyReassembler {
  constructor() {
    this.kind = null; // anthropic | openai_chat | openai_responses | gemini | unknown
    this.blocks = new Map(); // index -> {type, text, thinking, signature, partial_json, id, name}
    this.meta = {};
    this.doneEvents = [];
    this.usage = null;
    this.stopReason = null;
    this.model = null;
    this.errorText = null;
  }

  feed(evt) {
    if (this.kind === null) this.#detect(evt);
    try {
      if (this.kind === 'anthropic') this.#anthropic(evt);
      else if (this.kind === 'openai_chat') this.#openaiChat(evt);
      else if (this.kind === 'openai_responses') this.#openaiResponses(evt);
      else if (this.kind === 'gemini') this.#gemini(evt);
    } catch {
      /* ignore */
    }
  }

  #detect(evt) {
    const name = evt.event || evt.json?.type;
    if (name === 'message_start' || name === 'content_block_delta' || name === 'content_block_start' || name === 'message_stop') return (this.kind = 'anthropic');
    const obj = evt.json?.object;
    if (obj === 'chat.completion.chunk') return (this.kind = 'openai_chat');
    if (typeof name === 'string' && (name.startsWith('response.') || name.startsWith('reasoning.') || name.startsWith('output_item.') || name.startsWith('chatcmpl'))) return (this.kind = 'openai_responses');
    // 不少网关/中转会省掉 "object":"chat.completion.chunk"，靠结构兜底
    if (Array.isArray(evt.json?.choices)) return (this.kind = 'openai_chat');
    if (Array.isArray(evt.json?.candidates)) return (this.kind = 'gemini');
    if (obj === 'message' && Array.isArray(evt.json?.content)) return (this.kind = 'anthropic');
    return null;
  }

  #block(i) {
    if (!this.blocks.has(i)) this.blocks.set(i, { type: 'text', text: '' });
    return this.blocks.get(i);
  }

  #anthropic(evt) {
    const j = evt.json;
    if (!j) return;
    if (j.type === 'message_start' && j.message) {
      this.model = j.message.model || this.model;
      this.meta.id = j.message.id;
      this.usage = j.message.usage || this.usage;
      for (const [i, c] of (j.message.content || []).entries()) {
        const b = this.#block(i);
        b.type = c.type;
        if (c.text) b.text = c.text;
        if (c.thinking) b.thinking = c.thinking;
        if (c.id) b.id = c.id;
        if (c.name) b.name = c.name;
        if (c.input !== undefined) b.input = c.input;
      }
      return;
    }
    if (j.type === 'content_block_start' && j.content_block) {
      const b = this.#block(j.index ?? 0);
      b.type = j.content_block.type || b.type;
      if (j.content_block.id) b.id = j.content_block.id;
      if (j.content_block.name) b.name = j.content_block.name;
      return;
    }
    if (j.type === 'content_block_delta') {
      const b = this.#block(j.index ?? 0);
      const d = j.delta || {};
      if (d.type === 'text_delta') {
        b.type = 'text';
        b.text = (b.text || '') + (d.text || '');
      } else if (d.type === 'thinking_delta') {
        b.type = b.type === 'tool_use' ? b.type : 'thinking';
        b.thinking = (b.thinking || '') + (d.thinking || '');
      } else if (d.type === 'signature_delta') {
        b.signature = (b.signature || '') + (d.signature || '');
      } else if (d.type === 'input_json_delta') {
        b.type = 'tool_use';
        b.partial_json = (b.partial_json || '') + (d.partial_json || '');
      }
      return;
    }
    if (j.type === 'content_block_stop') {
      const b = this.blocks.get(j.index ?? 0);
      if (b && b.type === 'tool_use' && b.partial_json) {
        try {
          b.input = JSON.parse(b.partial_json);
        } catch {
          b.input_raw = b.partial_json;
        }
      }
      return;
    }
    if (j.type === 'message_delta') {
      if (j.delta?.stop_reason) this.stopReason = j.delta.stop_reason;
      this.usage = { ...(this.usage || {}), ...(j.usage || {}) };
      return;
    }
    if (j.type === 'message_stop') return;
    if (j.type === 'error') this.errorText = JSON.stringify(j.error || j);
  }

  #openaiChat(evt) {
    const j = evt.json;
    if (!j) return;
    this.model = j.model || this.model;
    this.meta.id = j.id || this.meta.id;
    if (j.usage) this.usage = j.usage;
    for (const ch of j.choices || []) {
      const i = ch.index ?? 0;
      const b = this.#block(i);
      const d = ch.delta || ch.message || {};
      if (typeof d.content === 'string') b.text = (b.text || '') + d.content;
      else if (Array.isArray(d.content)) for (const p of d.content) if (p?.type === 'text' && p.text) b.text = (b.text || '') + p.text;
      if (d.reasoning_content) b.reasoning = (b.reasoning || '') + d.reasoning_content;
      for (const tc of d.tool_calls || []) {
        const idx = tc.index ?? 0;
        if (!b.toolCalls) b.toolCalls = new Map();
        const cur = b.toolCalls.get(idx) || { type: 'tool_use' };
        if (tc.id) cur.id = tc.id;
        if (tc.function?.name) cur.name = (cur.name || '') + tc.function.name;
        if (tc.function?.arguments) cur.arguments = (cur.arguments || '') + tc.function.arguments;
        b.toolCalls.set(idx, cur);
      }
      if (ch.finish_reason) {
        this.stopReason = ch.finish_reason;
        b.finish = ch.finish_reason;
      }
    }
  }

  #openaiResponses(evt) {
    const j = evt.json;
    if (!j) return;
    if (evt.event === 'response.output_text.delta' || j.type === 'response.output_text.delta') {
      const b = this.#block(0);
      b.text = (b.text || '') + (j.delta || '');
      return;
    }
    if (j.type === 'response.output_item.added' && j.item) {
      const b = this.#block(j.output_index ?? 0);
      b.type = j.item.type === 'function_call' ? 'tool_use' : j.item.type || b.type;
      b.id = j.item.call_id || j.item.id;
      b.name = j.item.name;
      return;
    }
    if (j.type === 'response.function_call_arguments.delta') {
      const b = this.#block(j.output_index ?? 0);
      b.partial_json = (b.partial_json || '') + (j.delta || '');
      return;
    }
    if (j.type === 'response.reasoning_summary_text.delta') {
      const b = this.#block(j.output_index ?? 0);
      b.thinking = (b.thinking || '') + (j.delta || '');
      return;
    }
    const done = j.response || (j.type === 'response.completed' || j.type === 'response.incomplete' || j.type === 'response.failed' ? j.response : null);
    if (j.type === 'response.completed' || j.type === 'response.failed' || j.type === 'response.incomplete') {
      this.kind = 'openai_responses_done';
      this.doneResponse = done || j.response;
      this.stopReason = j.type;
      this.usage = done?.usage || this.usage;
      this.model = done?.model || this.model;
    }
  }

  #gemini(evt) {
    const j = evt.json?.[0] ?? evt.json;
    if (!j) return;
    for (const cand of j.candidates || []) {
      const i = cand.index ?? 0;
      const parts = cand.content?.parts || [];
      for (const p of parts) {
        const key = `${i}:${this.blocks.size}`;
        if (p.text !== undefined) {
          const b = this.#block(key);
          b.text = (b.text || '') + p.text;
        } else if (p.functionCall) {
          const b = this.#block(key);
          b.type = 'tool_use';
          b.name = p.functionCall.name;
          b.input = p.functionCall.args;
        }
      }
      if (cand.finishReason) this.stopReason = cand.finishReason;
    }
    if (j.usageMetadata) this.usage = j.usageMetadata;
  }

  result() {
    const blocks = [...this.blocks.entries()]
      .sort((a, b) => (typeof a[0] === 'number' ? a[0] : 0) - (typeof b[0] === 'number' ? b[0] : 0))
      .map(([, b]) => {
        if (b.type === 'tool_use') {
          let input = b.input;
          if (input === undefined && b.partial_json) {
            try {
              input = JSON.parse(b.partial_json);
            } catch {
              input = { _raw: b.partial_json };
            }
          }
          return { type: 'tool_use', id: b.id, name: b.name, input };
        }
        if (b.type === 'thinking') return { type: 'thinking', thinking: b.thinking || '', signature: b.signature };
        const out = { type: 'text', text: b.text || '' };
        if (b.reasoning) out.reasoning = b.reasoning;
        if (b.finish) out.finish_reason = b.finish;
        const parts = [out];
        // OpenAI 的 tool_calls 摊平成与 Anthropic 一致的 tool_use 块
        for (const tc of b.toolCalls?.values() || []) {
          let input = tc.arguments;
          try {
            input = JSON.parse(tc.arguments || '{}');
          } catch {
            input = { _raw: tc.arguments };
          }
          parts.push({ type: 'tool_use', id: tc.id, name: tc.name, input });
        }
        return parts;
      }).flat();
    const toolCalls = blocks.filter((b) => b.type === 'tool_use' || b.tool_calls?.length);
    return {
      kind: this.kind,
      model: this.model,
      reply_id: this.meta?.id,
      stop_reason: this.stopReason,
      usage: this.usage,
      content: blocks,
      tool_call_count: toolCalls.length,
      error: this.errorText,
      full_response: this.doneResponse,
    };
  }
}

/** 从非流式 JSON 回复里抽出文本与工具调用 */
function extractNonStreamReply(body, provider) {
  if (!body || typeof body !== 'object') return null;
  if (Array.isArray(body.content)) {
    return {
      kind: 'anthropic',
      model: body.model,
      reply_id: body.id,
      stop_reason: body.stop_reason,
      usage: body.usage,
      content: body.content,
      tool_call_count: body.content.filter((c) => c.type === 'tool_use').length,
    };
  }
  if (Array.isArray(body.choices)) {
    const content = [];
    let usage = body.usage || null;
    for (const ch of body.choices) {
      const m = ch.message || ch.delta || {};
      if (m.content) content.push({ type: 'text', text: m.content });
      if (m.reasoning_content) content.push({ type: 'thinking', thinking: m.reasoning_content });
      for (const tc of m.tool_calls || []) content.push({ type: 'tool_use', id: tc.id, name: tc.function?.name, input: safeParse(tc.function?.arguments) });
    }
    return { kind: 'openai_chat', model: body.model, reply_id: body.id, stop_reason: body.choices[0]?.finish_reason, usage, content, tool_call_count: content.filter((c) => c.type === 'tool_use').length };
  }
  if (Array.isArray(body.output)) {
    const content = [];
    for (const item of body.output) {
      if (item.type === 'output_text' || item.type === 'text') content.push({ type: 'text', text: item.text });
      else if (item.type === 'function_call') content.push({ type: 'tool_use', id: item.call_id || item.id, name: item.name, input: safeParse(item.arguments) });
      else if (item.type === 'reasoning') content.push({ type: 'thinking', thinking: JSON.stringify(item.summary || item) });
    }
    return { kind: 'openai_responses', model: body.model, reply_id: body.id, stop_reason: body.status, usage: body.usage, content, tool_call_count: content.filter((c) => c.type === 'tool_use').length };
  }
  if (Array.isArray(body.candidates)) {
    const content = [];
    for (const cand of body.candidates)
      for (const p of cand.content?.parts || []) {
        if (p.text) content.push({ type: 'text', text: p.text });
        if (p.functionCall) content.push({ type: 'tool_use', name: p.functionCall.name, input: p.functionCall.args });
      }
    return { kind: 'gemini', model: body.modelVersion, stop_reason: body.candidates[0]?.finishReason, usage: body.usageMetadata, content, tool_call_count: content.filter((c) => c.type === 'tool_use').length };
  }
  if (provider === 'unknown' && body.error) return { kind: 'error', error: body.error };
  return null;
}

function safeParse(s) {
  if (s === undefined || s === null) return s;
  if (typeof s === 'object') return s;
  try {
    return JSON.parse(s);
  } catch {
    return { _raw: String(s).slice(0, 8192) };
  }
}

/** 从请求体里抽一份便于浏览的摘要（完整内容仍原样保存在 request.body） */
function summarizeRequest(body) {
  if (!body || typeof body !== 'object' || Array.isArray(body)) return null;
  const sum = {};
  if (body.model) sum.model = body.model;
  if (body.stream !== undefined) sum.stream = Boolean(body.stream);
  if (typeof body.system === 'string') sum.system_preview = body.system.slice(0, 2000);
  else if (Array.isArray(body.system)) sum.system_preview = body.system.map((s) => s.text || '').join('\n').slice(0, 2000);
  if (typeof body.instructions === 'string') sum.system_preview = body.instructions.slice(0, 2000);

  const msgs = body.messages || (typeof body.input === 'string' ? [{ role: 'user', content: body.input }] : Array.isArray(body.input) ? body.input : body.contents);
  if (Array.isArray(msgs)) {
    sum.message_count = msgs.length;
    const roles = {};
    for (const m of msgs) roles[m.role || '?'] = (roles[m.role || '?'] || 0) + 1;
    sum.roles = roles;
    const lastUser = [...msgs].reverse().find((m) => m.role === 'user' || m.role === 'tool');
    sum.last_user_preview = flattenText(lastUser?.content ?? lastUser?.parts).slice(0, 2000);
    let toolResults = 0;
    let toolUses = 0;
    for (const m of msgs) {
      const parts = Array.isArray(m.content) ? m.content : Array.isArray(m.parts) ? m.parts : [];
      for (const p of parts) {
        const t = p?.type;
        if (t === 'tool_use' || t === 'function_call' || p?.functionCall) toolUses++;
        if (t === 'tool_result' || t === 'function_call_output') toolResults++;
      }
      if (m.role === 'tool') toolResults++;
    }
    sum.tool_calls_in_history = toolUses;
    sum.tool_results_in_history = toolResults;
  }
  if (Array.isArray(body.tools)) {
    sum.tool_count = body.tools.length;
    sum.tools = body.tools.map((t) => t.name || t.function?.name || t.google?.service?.name).filter(Boolean).slice(0, 100);
  }
  if (body.tool_choice !== undefined) sum.tool_choice = typeof body.tool_choice === 'object' ? JSON.stringify(body.tool_choice).slice(0, 300) : body.tool_choice;
  for (const k of ['max_tokens', 'temperature', 'top_p', 'reasoning', 'include', 'previous_response_id', 'store']) if (body[k] !== undefined) sum[k] = truncateDeep(body[k], 400);
  return sum;
}

function truncateDeep(v, len) {
  const s = typeof v === 'string' ? v : JSON.stringify(v);
  if (s === undefined) return v;
  return s.length > len ? s.slice(0, len) + '…' : v;
}

function flattenText(content) {
  if (content == null) return '';
  if (typeof content === 'string') return content;
  if (Array.isArray(content)) return content.map((p) => flattenText(p)).join('\n');
  if (typeof content === 'object') {
    if (typeof content.text === 'string') return content.text;
    if (typeof content.content === 'string') return content.content;
    if (Array.isArray(content.content)) return flattenText(content.content);
    if (content.type === 'tool_result') return '[tool_result]';
    // 图片一律收成定长占位符：否则 image_url 这类 part 会走到下面的 JSON.stringify，
    // 把 base64 的前 500 字符当成「文本」——既污染预览，又让派生会话哈希随图片字节变化。
    if (content.type === 'image' || content.type === 'input_image' || content.type === 'image_url'
      || content.image_url !== undefined || (content.source && content.source.type === 'base64')) return '[image]';
    if (content.functionCall) return `[functionCall ${content.functionCall.name}]`;
    return JSON.stringify(content).slice(0, 500);
  }
  return String(content);
}

function detectProvider(pathname) {
  if (/\/messages(\/|$|\?)/.test(pathname) || /\/v1\/messages/.test(pathname)) return 'anthropic';
  if (/\/chat\/completions/.test(pathname)) return 'openai_chat';
  if (/\/responses/.test(pathname)) return 'openai_responses';
  if (/\/v1beta\/models\//.test(pathname) || /:generateContent|:streamGenerateContent/.test(pathname)) return 'gemini';
  if (/\/embeddings/.test(pathname)) return 'openai_embeddings';
  if (/\/images\//.test(pathname)) return 'images';
  return 'unknown';
}

// ===========================================================================
// 身份：只读 sub2api 自己的日志换取 user_id（不查数据库、不改 sub2api 一行代码）
//
// 关联依据（逐个在 backend 源码里查证）：
//   - middleware/request_logger.go:24-28 把入站 X-Request-ID 去空格后**原样**用作
//     每行日志的 request_id（没带就自己造一个 UUID），并 c.Header() 回显；
//   - security_audit.* / sticky.* 这些行在请求开始时就带 user_id/api_key_id/group_id，
//     所以永远早于本进程的归档时刻（线上实测 p50 早 11.8s，无竞态）；
//   - 响应头 x-client-request-id 在部分版本上由 sub2api 回显（本机实测 60/60 命中），
//     但不是所有版本都有，所以它只作为优先级链的一环，靠注入的 request_id 兜底。
// ===========================================================================

/** 插入序淘汰（可选 TTL + 命中续期）的 Map：身份索引与图片去重共用一套 */
class BoundedMap extends Map {
  constructor(max = 10000, ttlMs = 0) {
    super();
    this.max = max > 0 ? max : Infinity;
    this.ttlMs = ttlMs > 0 ? ttlMs : 0;
  }
  set(key, value) {
    if (super.has(key)) super.delete(key);
    else if (super.size >= this.max) {
      const oldest = super.keys().next();
      if (!oldest.done) super.delete(oldest.value);
    }
    super.set(key, [value, Date.now()]);
    return this;
  }
  get(key) {
    if (!super.has(key)) return undefined;
    const e = super.get(key);
    if (this.ttlMs) {
      if (Date.now() - e[1] > this.ttlMs) {
        super.delete(key);
        return undefined;
      }
      super.delete(key);
      super.set(key, e);
    }
    return e[0];
  }
}

const IDENT = {
  entryBytes: 512, // 仅用于把「索引内存上限」换算成条数
  ttlMs: 15 * 60 * 1000,
  readBytes: 1024 * 1024,
  maxChunks: 8,
  backfillBytes: 2 * 1024 * 1024,
  lineCap: 1024 * 1024,
  retryMs: 5000,
};
// 轮询间隔留给测试压到几十毫秒；生产用默认值即可
const IDENT_POLL_MS = envInt('ARCHIVER_IDENTITY_POLL_MS', 500);

const IDENT_WANTED = new Set([
  'request_id', 'client_request_id', 'user_id', 'api_key_id', 'group_id', 'account_id',
  'status_code', 'latency_ms', 'session_hash', 'session_key', 'platform', 'provider',
  'endpoint', 'protocol', 'model', 'path', 'decision', 'error_code',
]);

// zap console 编码是 `<ts>\tLEVEL\t<src>\t<msg>\t{json}`，且同一行里同名 key 会重复出现
// （`client_request_id` 先是被 request logger 打成空串，后面才带上真值）。
// 所以这里一次正则扫到底、取「第一个非空值」，不依赖 JSON.parse 的 last-wins。
const ZAP_KV = /"([A-Za-z_][A-Za-z0-9_]{0,24})":\s*(?:"((?:[^"\\]|\\.)*)"|(true|false|null|-?\d+(?:\.\d+)?))/g;
function zapScan(line, wanted) {
  const out = {};
  ZAP_KV.lastIndex = 0;
  let m;
  while ((m = ZAP_KV.exec(line))) {
    const k = m[1];
    if (!wanted.has(k) || out[k] !== undefined) continue;
    let v = m[2] !== undefined ? m[2] : m[3];
    if (v === '' || v === 'null') continue; // 空占位跳过，让后面那个真值胜出
    if (m[2] === undefined) v = v === 'true' ? true : v === 'false' ? false : Number(v);
    out[k] = v;
  }
  return out;
}

// 候选路径对齐 logger/options.go 的 resolveLogFilePath：显式配置 > $DATA_DIR/logs > 容器默认路径。
// 容器里那份路径在宿主机上通常看不到，真正的映射由 install.sh 用 docker inspect 探出来后写进 env。
const LOG_CANDIDATES = [
  process.env.DATA_DIR ? path.join(process.env.DATA_DIR, 'logs', 'sub2api.log') : '',
  '/app/data/logs/sub2api.log',
  '/var/lib/sub2api/data/logs/sub2api.log',
  '/opt/sub2api/data/logs/sub2api.log',
  '/srv/sub2api/data/logs/sub2api.log',
  '/root/sub2api/deploy/data/logs/sub2api.log',
  '/var/lib/sub2api/logs/sub2api.log',
  '/opt/sub2api/logs/sub2api.log',
].filter(Boolean);

function detectSub2ApiLog() {
  if (CFG.sub2ApiLog && CFG.sub2ApiLog !== 'off') return CFG.sub2ApiLog;
  for (const f of LOG_CANDIDATES) {
    try {
      fs.accessSync(f, fs.constants.R_OK);
      return f;
    } catch {
      /* 换下一个候选 */
    }
  }
  return null;
}

class IdentityResolver {
  constructor() {
    this.enabled = CFG.identityEnabled && CFG.sub2ApiLog !== 'off';
    this.path = this.enabled ? detectSub2ApiLog() : null;
    this.index = new BoundedMap(Math.max(1000, Math.floor(CFG.identityIndexBytes / IDENT.entryBytes)), IDENT.ttlMs);
    this.fh = null;
    this.ino = -1;
    this.offset = 0;
    this.size = 0;
    this.carry = null;
    this.pumping = false;
    this.openedOnce = false;
    this.nextRetryAt = 0;
    this.lastFailLogAt = 0;
    this.lines = 0;
    this.badLines = 0;
    this.state = !this.enabled ? 'disabled' : this.path ? 'init' : 'missing';
    this.reason = null;
  }

  start() {
    if (!this.enabled) {
      log('info', 'identity_disabled', { hint: 'ARCHIVER_IDENTITY_ENABLED=false 或 ARCHIVER_SUB2API_LOG=off：user_id 将为 null' });
      return;
    }
    if (!this.path) log('warn', 'identity_log_not_found', { hint: '设置 ARCHIVER_SUB2API_LOG=<sub2api 的日志文件路径>，或 =off 明确关闭' });
    else log('info', 'identity_tailing', { path: this.path, poll_ms: IDENT_POLL_MS, backfill_bytes: IDENT.backfillBytes });
    const timer = setInterval(() => {
      this.pump().catch(() => {});
    }, IDENT_POLL_MS);
    timer.unref?.();
    this.pump().catch(() => {});
  }

  async #close() {
    if (this.fh) {
      await this.fh.close().catch(() => {});
      this.fh = null;
    }
  }

  #fail(err) {
    this.state = 'error';
    this.reason = err.code || err.message;
    this.#close();
    if (Date.now() - this.lastFailLogAt > 60000) {
      this.lastFailLogAt = Date.now();
      log('warn', 'identity_read_failed', { path: this.path, err: this.reason });
    }
  }

  /** 打开/重开日志文件并处理轮转。返回 false 表示这次没有可读句柄。 */
  async #ensure() {
    if (!this.path) {
      this.state = 'missing';
      return false;
    }
    let st;
    try {
      st = await fsp.stat(this.path);
    } catch (err) {
      await this.#close();
      this.offset = 0;
      this.carry = null;
      this.state = err.code === 'ENOENT' ? 'missing' : 'unreadable';
      this.reason = err.code || err.message;
      // 显式配了路径却读不到是最常见的部署错误（容器里路径没映射出来），必须说一次人话，
      // 否则现象只是「user_id 一直是 null」，谁也想不到是没找到日志
      if (Date.now() - this.lastFailLogAt > 60000) {
        this.lastFailLogAt = Date.now();
        log('warn', this.state === 'missing' ? 'identity_log_missing' : 'identity_log_unreadable', {
          path: this.path,
          err: this.reason,
          hint: '容器部署先看挂载源：docker inspect -f "{{json .Mounts}}" <sub2api 容器名>；' + '确认后用 ARCHIVER_SUB2API_LOG 指到真实文件，或 =off 明确关闭关联（user_id 会恒为 null）',
        });
      }
      return false;
    }
    // lumberjack 轮转 = rename 成 .gz 再新建同名文件（inode 变了）；也兼容原地 truncate。
    // 两种情况都按 path 重开并从 0 读，绝不去读 .gz（那是压缩过的另一个格式）。
    if (!this.fh || st.ino !== this.ino || st.size < this.offset) {
      await this.#close();
      try {
        this.fh = await fsp.open(this.path, 'r');
      } catch (err) {
        this.state = err.code === 'EACCES' || err.code === 'EPERM' ? 'unreadable' : 'missing';
        this.reason = err.code || err.message;
        return false;
      }
      const fst = await this.fh.stat().catch(() => st);
      this.ino = fst.ino;
      this.offset = !this.openedOnce ? Math.max(0, fst.size - IDENT.backfillBytes) : 0;
      this.openedOnce = true;
      this.carry = null;
      this.state = 'tailing';
      this.reason = null;
    }
    this.size = st.size;
    // 追不上（桶挂了几小时之类）就跳回尾部：身份只用于「刚发生的请求」，旧行留着没用
    if (this.size - this.offset > IDENT.readBytes * IDENT.maxChunks * 4) {
      this.offset = Math.max(0, this.size - IDENT.backfillBytes);
      this.carry = null;
      STATS.identityResynced++;
      log('warn', 'identity_resync_tail', { lag_bytes: this.size - this.offset, path: this.path });
    }
    return true;
  }

  /** 单飞：任何时刻只有一个 pump 在跑，请求路径上永不同步 IO */
  async pump() {
    if (!this.enabled || this.pumping) return;
    this.pumping = true;
    try {
      if (!(await this.#ensure())) {
        if ((this.state === 'missing' || this.state === 'unreadable') && Date.now() >= this.nextRetryAt) {
          this.nextRetryAt = Date.now() + IDENT.retryMs;
          const p = detectSub2ApiLog();
          if (p && p !== this.path) {
            this.path = p;
            this.openedOnce = false;
            log('info', 'identity_log_probe_recovered', { path: p });
          }
        }
        return;
      }
      for (let i = 0; i < IDENT.maxChunks; i++) {
        const want = Math.min(IDENT.readBytes, this.size - this.offset);
        if (want <= 0) break;
        const buf = Buffer.allocUnsafe(want);
        let r;
        try {
          r = await this.fh.read(buf, 0, want, this.offset);
        } catch (err) {
          this.#fail(err);
          break;
        }
        if (!r.bytesRead) break;
        this.offset += r.bytesRead;
        this.#ingest(r.bytesRead < want ? buf.subarray(0, r.bytesRead) : buf);
        if (r.bytesRead < want) break;
      }
    } catch (err) {
      this.#fail(err);
    } finally {
      this.pumping = false;
    }
  }

  #ingest(chunk) {
    const buf = this.carry ? Buffer.concat([this.carry, chunk]) : chunk;
    let start = 0;
    let nl;
    while ((nl = buf.indexOf(0x0a, start)) !== -1) {
      if (nl > start) {
        // 完整但离谱长的行（有人把整个 base64 打进了日志）：不进 #line，也别为它 parse
        if (nl - start > IDENT.lineCap) {
          this.badLines++;
          STATS.identityBadLines++;
        } else {
          this.#line(buf.subarray(start, nl));
        }
      }
      start = nl + 1;
    }
    const rest = buf.length - start;
    if (rest > IDENT.lineCap) {
      this.carry = null;
      this.badLines++;
      STATS.identityBadLines++;
    } else {
      this.carry = rest ? Buffer.from(buf.subarray(start)) : null;
    }
  }

  #line(lineBuf) {
    // 热路径预过滤：绝大多数行（admin/health/static）与身份无关，先按字节判掉
    if (lineBuf.indexOf('"user_id"') === -1 && lineBuf.indexOf('http request completed') === -1) return;
    const brace = lineBuf.indexOf(0x7b);
    if (brace < 0) return;
    let fields;
    try {
      fields = zapScan(lineBuf.subarray(brace).toString('utf8'), IDENT_WANTED);
    } catch {
      this.badLines++;
      STATS.identityBadLines++;
      return;
    }
    if (!fields.request_id && !fields.client_request_id) return;
    this.lines++;
    const ts = parseLogTs(lineBuf);
    for (const id of [fields.request_id, fields.client_request_id]) {
      if (!id) continue;
      const key = String(id);
      let e = this.index.get(key);
      if (!e) {
        e = { fields: {}, lines: 0, first_ts: ts, last_ts: ts };
        this.index.set(key, e);
      }
      e.lines++;
      if (ts) e.last_ts = ts;
      for (const [k, v] of Object.entries(fields)) if (e.fields[k] === undefined) e.fields[k] = v;
    }
  }

  /** candidates 按优先级排列，第一个查到条目者胜出（不跨 key 合并，避免张冠李戴）。
   *  quiet=true 用于「先探一次、稍后重试」，不计入 hits/misses，否则一次未命中会被数两遍。 */
  lookup(candidates, quiet = false) {
    if (!this.enabled) return { resolution: 'resolver_disabled', fields: null };
    if (!this.path) return { resolution: 'log_missing', fields: null, state: this.state };
    for (const { matched_on, value } of candidates) {
      if (!value) continue;
      const e = this.index.get(String(value));
      if (!e) continue;
      const hasUser = e.fields.user_id !== undefined;
      if (!quiet) { if (hasUser) STATS.identityHits++; else STATS.identityMisses++; }
      return {
        matched_on,
        fields: e.fields,
        matched_lines: e.lines,
        resolution: hasUser ? 'ok' : 'no_identity_line',
        log_age_ms: e.last_ts ? Date.now() - e.last_ts : null,
        state: this.state,
      };
    }
    if (!quiet) STATS.identityMisses++;
    return {
      matched_on: null,
      fields: null,
      resolution: this.state === 'tailing' ? 'not_indexed' : this.state === 'missing' ? 'log_missing' : this.state === 'unreadable' ? 'log_unreadable' : 'log_unreadable',
      state: this.state,
      reason: this.reason,
    };
  }

  status() {
    return {
      enabled: this.enabled,
      state: this.state,
      path: this.path,
      reason: this.reason,
      offset: this.offset,
      size: this.size,
      index_entries: this.index.size,
      lines: this.lines,
      bad_lines: this.badLines,
      hits: STATS.identityHits,
      misses: STATS.identityMisses,
    };
  }
}

// `2026-09-09T12:28:10.163+0800` —— Date.parse 接受这种带 +0800 的写法（本机验证过），
// 抽不出来就返回 0，只影响诊断字段，不影响关联。
function parseLogTs(lineBuf) {
  const head = lineBuf.subarray(0, 40).toString('latin1');
  const m = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{1,3}[+-]\d{4})/.exec(head);
  if (!m) return 0;
  const t = Date.parse(m[1]);
  return Number.isFinite(t) ? t : 0;
}

const identity = new IdentityResolver();

// ---------------------------------------------------------------------------
// 标识 / 端点 / 会话 / 来源派生
// ---------------------------------------------------------------------------

/** 重复头在 Node 里会被拼成 "a, b"，而 gin 的 GetHeader 取第一个值 —— 对齐它 */
function firstHeaderSegment(v) {
  if (v === undefined || v === null) return null;
  const s = headerValue(v);
  if (typeof s !== 'string') return null;
  const i = s.indexOf(',');
  const one = (i < 0 ? s : s.slice(0, i)).trim();
  return one || null;
}

function identityCandidates(cap, ctx) {
  const out = [];
  if (cap.injectedRequestId) out.push({ matched_on: 'injected_request_id', value: cap.id });
  out.push(
    { matched_on: 'resp_client_request_id', value: firstHeaderSegment(ctx.resHeaders?.['x-client-request-id']) },
    { matched_on: 'resp_request_id', value: firstHeaderSegment(ctx.resHeaders?.['x-request-id']) },
    { matched_on: 'req_request_id', value: firstHeaderSegment(ctx.reqHeaders?.['x-request-id']) },
    { matched_on: 'req_client_request_id', value: firstHeaderSegment(ctx.reqHeaders?.['x-client-request-id']) },
  );
  return out;
}

/** 逐字镜像 handler/endpoint.go:42-60 的 NormalizeInboundEndpoint（case 顺序即优先级，
 *  匹配不上就原样返回）。刻意不自造 /v1 名字：本部署 Codex 走的是裸 /responses，
 *  sub2api 自己也是这么记的，endpoint 字段得能和 usage_logs 对得上。 */
function canonicalEndpoint(pathname) {
  const p = String(pathname || '').trim();
  const has = (s) => p.includes(s);
  if (has('/v1/chat/completions')) return '/v1/chat/completions';
  if (has('/v1/messages')) return '/v1/messages';
  if (has('/v1/images/generations') || has('/images/generations')) return '/v1/images/generations';
  if (has('/v1/images/edits') || has('/images/edits')) return '/v1/images/edits';
  if (has('/v1/responses')) return '/v1/responses';
  if (has('/v1beta/models')) return '/v1beta/models';
  return p;
}

/** 用户点名的「请求类型」语义，值域 chat|completion|embedding|image|count_tokens|model_list|audio|other。
 *  与 sub2api 自己的 request_type（sync|stream|ws_v2）无关，后者单列在 sub2api_request_type。
 *  判原始 path 而非规范化 endpoint：本部署 Codex 走裸 /responses，规范化后仍不带 /v1。 */
function deriveRequestType(endpoint, rawPath) {
  const p = (String(rawPath || '') + ' ' + String(endpoint || '')).toLowerCase().split('?')[0];
  if (/count[_-]?tokens/.test(p)) return 'count_tokens';
  if (/embeddings|embedcontent|batchembeddings/.test(p)) return 'embedding';
  if (/\/images\/|generateimages|editimage/.test(p)) return 'image';
  if (/audio|\/tts$|transcription|realtime/.test(p)) return 'audio';
  if (/\/models$|\/models\/|listmodels/.test(p)) return 'model_list';
  if (/chat\/completions|\/messages\b|\/responses\b|generatecontent|\/v1beta\/models/.test(p)) return 'chat';
  if (/\/completions\b/.test(p)) return 'completion';
  return 'other';
}

/** 对齐 service/usage_log.go 的 RequestType 值域（unknown|sync|stream|ws_v2），便于和 usage_logs 离线 join */
function sub2ApiRequestType({ upgrade = false, isStream = false, status = 0 } = {}) {
  if (upgrade) return 'ws_v2';
  if (isStream) return 'stream';
  if (status > 0) return 'sync';
  return 'unknown';
}

const LEGACY_METADATA_USER_ID_RE = /^user_([a-fA-F0-9]{64})_account_([a-fA-F0-9-]*)_session_([a-fA-F0-9-]{36})$/;

/** 逐字镜像 service/metadata_userid.go 的 ParseMetadataUserID：
 *  比它宽松就会产出 sub2api 自己没用过的 session_id。 */
function parseMetadataUserID(raw) {
  const s = typeof raw === 'string' ? raw.trim() : '';
  if (!s) return null;
  if (s[0] === '{') {
    let j;
    try {
      j = JSON.parse(s);
    } catch {
      return null;
    }
    if (!j || typeof j !== 'object' || Array.isArray(j)) return null;
    const device = typeof j.device_id === 'string' ? j.device_id : '';
    const session = typeof j.session_id === 'string' ? j.session_id : '';
    if (!device || !session) return null;
    return { device_id: device, account_uuid: typeof j.account_uuid === 'string' ? j.account_uuid : '', session_id: session, new_format: true };
  }
  const m = LEGACY_METADATA_USER_ID_RE.exec(s);
  if (!m) return null;
  return { device_id: m[1], account_uuid: m[2], session_id: m[3], new_format: false };
}

function declaredIdentity(headers, bodyJson) {
  const out = {};
  const md = bodyJson && typeof bodyJson.metadata === 'object' ? bodyJson.metadata : null;
  const parsed = md ? parseMetadataUserID(md.user_id) : null;
  if (parsed) {
    out.device_id = parsed.device_id.slice(0, 128);
    if (parsed.account_uuid) out.account_uuid = parsed.account_uuid.slice(0, 64);
    out.session_id = parsed.session_id.slice(0, 64);
    out.metadata_format = parsed.new_format ? 'json' : 'legacy';
  }
  for (const k of ['prompt_cache_key', 'user', 'safety_identifier']) {
    const v = bodyJson?.[k];
    if (typeof v === 'string' && v) out[k] = v.slice(0, 128);
  }
  const sess = firstHeaderSegment(headers['session-id']) || firstHeaderSegment(headers['session_id']);
  if (sess) out.session_id_hdr = sess.slice(0, 64);
  const thread = firstHeaderSegment(headers['thread-id']);
  if (thread) out.thread_id = thread.slice(0, 64);
  const parent = firstHeaderSegment(headers['x-codex-parent-thread-id']);
  if (parent) out.parent_thread_id = parent.slice(0, 64);
  const win = firstHeaderSegment(headers['x-codex-window-id']);
  if (win) out.window_id = win.slice(0, 64);
  const turn = firstHeaderSegment(headers['x-codex-turn-metadata']);
  if (turn && turn.length < 8192) {
    const j = safeJsonLike(turn);
    if (j && typeof j === 'object') {
      // 不覆盖 metadata.user_id 里的 session_id：两者的「来源」字段要各自说得清
      if (typeof j.session_id === 'string') out.turn_session_id = j.session_id.slice(0, 64);
      if (typeof j.installation_id === 'string') out.installation_id = j.installation_id.slice(0, 64);
      if (typeof j.thread_id === 'string' && !out.thread_id) out.thread_id = j.thread_id.slice(0, 64);
    }
  }
  return out;
}

function safeJsonLike(s) {
  const t = String(s).trim();
  if (t[0] === '{') {
    try {
      return JSON.parse(t);
    } catch {
      return null;
    }
  }
  return null;
}

/** 客户端自报的稳定标识，用于 user_id 拿不到时的次级归属（绝不污染 user_id 本身） */
function userKeyOf(idFields, declared, headers, clientIp) {
  if (idFields && idFields.user_id !== undefined) return `sub2api:${idFields.user_id}`;
  const probe = declared.device_id || declared.installation_id || declared.session_id || declared.session_id_hdr || declared.thread_id || declared.prompt_cache_key || declared.user;
  if (probe) return `declared:${crypto.createHash('sha256').update(String(probe)).digest('hex').slice(0, 12)}`;
  const label = apiKeyLabel(headers);
  if (label) return `apikey:${label.replace(/^sha256:/, '')}`;
  if (clientIp) return `ip:${crypto.createHash('sha256').update(String(clientIp)).digest('hex').slice(0, 12)}`;
  return null;
}

const UA_PRODUCT_PATTERNS = [
  [/claude-cli\/([0-9][^\s,)]*)/i, 'claude-code'],
  [/^Codex Desktop\/([0-9][^\s,)]*)/i, 'codex-desktop'],
  [/^codex_cli_rs\/([0-9][^\s,)]*)/i, 'codex-cli'],
  [/codex-desktop\/([0-9][^\s,)]*)/i, 'codex-desktop'],
  // 线上真实 UA：`Codex Desktop/0.153.4 (Windows 10.0.26200; x86_64) unknown (Codex Desktop; 26.901.51231)`
  // 前一条拿到的是 app 版本，这一条拿到的是内部 build 号
  [/\(Codex Desktop; ([^)]+)\)/i, 'codex-desktop'],
  [/codex\/([0-9][^\s,)]*)/i, 'codex-cli'],
  [/^(?:curl)\/([0-9][^\s]*)/i, 'curl'],
  [/^wget\/([0-9.]+)/i, 'wget'],
  [/^python-requests\/([0-9.]+)/i, 'python-requests'],
  [/^Python-urllib\/([0-9.]+)/i, 'python-urllib'],
  [/^okhttp\/([0-9.]+)/i, 'okhttp'],
  [/^Go-http-client\/([0-9.]*)/i, 'go-http-client'],
  [/^axios\/([0-9.]+)/i, 'axios'],
  [/^node-fetch\/([0-9.]+)/i, 'node-fetch'],
  [/^PostmanRuntime\/([0-9.]+)/i, 'postman'],
  [/^\(?compatible; (?:Google|Bing)bot/i, 'crawler'],
];

function classifyClient(headers, pathname) {
  const ua = String(headerValue(headers['user-agent']) || '');
  const out = {};
  if (ua) out.ua = ua.slice(0, 200);
  const xApp = firstHeaderSegment(headers['x-app']);
  if (xApp) out.x_app = String(xApp).slice(0, 64);
  const originator = firstHeaderSegment(headers['originator']);
  if (originator) out.originator = String(originator).slice(0, 64);
  let stainless = 0;
  for (const k of Object.keys(headers)) if (k.startsWith('x-stainless-')) stainless++;
  if (stainless) out.x_stainless_headers = stainless;
  for (const [re, product] of UA_PRODUCT_PATTERNS) {
    const m = re.exec(ua);
    if (!m) continue;
    if (!out.product) out.product = product;
    if (!m[1]) continue;
    if (!out.version) out.version = m[1].slice(0, 32);
    else if (!out.build) out.build = m[1].slice(0, 32);
  }
  // UA 里没有产品名时，originator 头是 Codex 客户端的稳定信号
  if (!out.product && /^codex/i.test(String(out.originator || ''))) out.product = 'codex-desktop';
  if (/\/backend-api\/codex\//.test(String(pathname || '')) && !out.product) out.product = 'codex-web';
  return out;
}

/**
 * 请求来源：Agent（编码代理/CLI）> Web（浏览器）> API（SDK/脚本）> unknown。
 * 命中的那条规则一起写进 identity.source_signal，让数据能解释自己。
 */
function deriveSource(headers, client, pathname) {
  const has = (k) => firstHeaderSegment(headers[k]) !== null;
  const ua = String(headerValue(headers['user-agent']) || '');
  const agentSignals = [];
  if (/claude-cli\//i.test(ua)) agentSignals.push('ua:claude-cli');
  if (/^cli/i.test(String(client.x_app || ''))) agentSignals.push('x-app:cli');
  if (has('x-claude-code-session-id')) agentSignals.push('x-claude-code-session-id');
  if (/^codex/i.test(String(client.originator || ''))) agentSignals.push('originator:codex');
  for (const k of Object.keys(headers)) if (k.startsWith('x-codex-')) agentSignals.push(k);
  if (/\/backend-api\/codex\//.test(String(pathname || ''))) agentSignals.push('path:backend-api/codex');
  if (/^codex-/i.test(String(client.product || ''))) agentSignals.push(`product:${client.product}`);
  if (agentSignals.length) return { source: 'Agent', signal: agentSignals[0], signals: agentSignals.length };

  const sdkSignals = [];
  if (/anthropic-?sdk|openai-python|openai-node|openai-python\/asyncio/i.test(ua)) sdkSignals.push('ua:sdk');
  if (client.x_stainless_headers) sdkSignals.push('x-stainless');
  if (/^(?:curl|wget|python-requests|Python-urllib|okhttp|Go-http-client|axios|node-fetch|java|postman)/i.test(ua)) sdkSignals.push(`ua:${client.product || 'tool'}`);
  if (sdkSignals.length) return { source: 'API', signal: sdkSignals[0], signals: sdkSignals.length };

  if (/Mozilla\//.test(ua)) return { source: 'Web', signal: 'ua:mozilla' };
  if (firstHeaderSegment(headers.authorization) || firstHeaderSegment(headers['x-api-key']) || firstHeaderSegment(headers['x-goog-api-key'])) {
    return { source: 'API', signal: 'unknown-client' };
  }
  return { source: 'unknown', signal: null };
}

/** 派生会话：没有服务端 session 标识时，用「模型 + 工具集 + 第一条 user 文本」稳定哈希。
 *  刻意不含 system：Claude Code 的 system[0] 带 cc_version/cch 和当天日期，会把会话打断。 */
function deriveSessionHash(reqJson) {
  if (!reqJson || typeof reqJson !== 'object') return null;
  const model = typeof reqJson.model === 'string' ? reqJson.model : '';
  const tools = Array.isArray(reqJson.tools)
    ? reqJson.tools.map((t) => t?.name || t?.function?.name || '').filter(Boolean).sort().join(',')
    : '';
  const msgs = Array.isArray(reqJson.messages) ? reqJson.messages : Array.isArray(reqJson.input) ? reqJson.input : Array.isArray(reqJson.contents) ? reqJson.contents : [];
  let firstUser = '';
  for (const m of msgs) {
    const role = String(m?.role || (Array.isArray(m?.parts) ? 'user' : ''));
    if (role !== 'user' && role !== 'tool' && role !== '') continue;
    const t = flattenText(m?.content ?? m?.parts ?? m);
    // 只认真实文本：纯图片轮的 flattenText 是 '[image]'，拿它当会话标识会把
    // 「同模型同工具、第一张图不同」的会话全并成一个。
    if (t && t !== '[image]' && t !== '[tool_result]') {
      firstUser = t;
      break;
    }
  }
  if (!firstUser && typeof reqJson.prompt === 'string') firstUser = reqJson.prompt;
  if (!firstUser && typeof reqJson.input === 'string') firstUser = reqJson.input;
  if (!firstUser) return null;
  const norm = firstUser.replace(/\s+/g, ' ').trim().slice(0, 4000);
  if (!norm) return null;
  // 长度前缀拼接：直接串起来会让 model="a"+tools="b" 与 model="ab"+tools="" 撞同一个哈希，
  // 而正文里能出现任何可打印字符，所以不靠分隔符、靠长度。
  const payload = 'm' + model.length + ':' + model + 't' + tools.length + ':' + tools + 'x' + norm.length + ':' + norm;
  return 'derived:' + crypto.createHash('sha256').update(payload).digest('hex').slice(0, 32);
}

/** 会话标识优先级：服务端算的那个 > 各类客户端自报值 > 派生哈希 */
function deriveSession({ ctx, reqJson, declared, idFields }) {
  if (idFields) {
    const serverSide = idFields.session_hash || idFields.session_key;
    if (serverSide) return { id: String(serverSide), via: 'log_session_hash', client_declared: false };
  }
  const cc = firstHeaderSegment(ctx.reqHeaders?.['x-claude-code-session-id']);
  if (cc) return { id: cc.slice(0, 128), via: 'header_x_claude_code_session_id', client_declared: true };
  if (declared.session_id && declared.metadata_format) return { id: declared.session_id, via: 'body_metadata_user_id', client_declared: true };
  const codex = declared.session_id_hdr || declared.turn_session_id || declared.session_id || declared.thread_id;
  if (codex) return { id: String(codex).slice(0, 128), via: 'header_codex_session', client_declared: true };
  const cache = declared.prompt_cache_key || declared.user;
  if (cache) return { id: String(cache).slice(0, 128), via: 'body_prompt_cache_key', client_declared: true };
  if (CFG.sessionDerive) {
    const d = deriveSessionHash(reqJson);
    if (d) return { id: d, via: 'derived_first_user', client_declared: false };
  }
  return { id: null, via: 'none', client_declared: false };
}

/** 顶层上下文字段 + identity 块（schema_version 2） */
function assembleIdentity({ cap, ctx, reqJson, idn, replyModel = null, createdAt = null }) {
  const f = idn.fields || {};
  const declared = declaredIdentity(ctx.reqHeaders, reqJson);
  const client = classifyClient(ctx.reqHeaders, ctx.path);
  const src = deriveSource(ctx.reqHeaders, client, ctx.path);
  const session = deriveSession({ ctx, reqJson, declared, idFields: f });
  const userId = f.user_id !== undefined ? Number(f.user_id) : null;

  const sub2api = {};
  for (const k of ['user_id', 'api_key_id', 'group_id', 'account_id', 'platform', 'provider', 'endpoint', 'protocol', 'model', 'session_hash', 'status_code', 'latency_ms', 'decision', 'error_code']) {
    if (f[k] !== undefined) sub2api[k] = f[k];
  }
  if (idn.matched_lines) sub2api.matched_lines = idn.matched_lines;

  const identityBlock = {
    resolution: idn.resolution,
    matched_on: idn.matched_on || null,
    user_id_source: userId !== null ? 'sub2api_log' : null,
    user_key: userKeyOf(f, declared, ctx.reqHeaders, cap.clientIp),
    sub2api,
    declared,
    client,
    source_signal: src.signal,
    session_id_source: session.via,
    session_client_declared: session.client_declared || undefined,
    request_id_injected: cap.injectedRequestId || undefined,
    log: { path: identity.path, state: identity.state, reason: identity.reason || undefined },
  };
  if (idn.log_age_ms !== undefined && idn.log_age_ms !== null) identityBlock.log.matched_line_age_ms = idn.log_age_ms;
  // 用哪个 key 值查到的（脱敏后）：出问题时能一眼看出是 join 错了还是日志里真没有
  if (idn.matched) identityBlock.matched = idn.matched;

  const endpoint = (f.endpoint && String(f.endpoint)) || canonicalEndpoint(ctx.path);
  const provider = f.platform || f.provider || providerFromEndpoint(ctx.path);
  // 真正答的模型 > 路由决定的模型 > 客户端问的模型
  const model = replyModel || f.model || (reqJson && typeof reqJson.model === 'string' ? reqJson.model : null);

  return {
    top: {
      // build() 把已经算好的 ts 传进来，保证 created_at 与 ts 逐字符相同（回归测试也这么断言）
      created_at: createdAt || new Date(cap.tStart || Date.now()).toISOString(),
      user_id: Number.isFinite(userId) ? userId : null,
      session_id: session.id,
      model: model || null,
      provider: provider || null,
      source: src.source,
      request_type: deriveRequestType(endpoint, ctx.path),
      endpoint,
      sub2api_request_type: sub2ApiRequestType({ isStream: Boolean(cap.sse), status: cap.status, upgrade: Boolean(cap.upgrade) }),
    },
    identity: identityBlock,
  };
}

// build() 在响应发完之后跑，而 identity.pump() 每 500ms 才读一次日志：
// 快速请求的身份行可能还没被索引到，所以未命中时补一次「等一下 + 再读 + 再查」。
// 只在未命中时发生、且不在请求路径上（build 已被 acquireBuild gate 住），最多多花 400ms 落盘。
const IDENTITY_RETRY_MS = 400;

/** 查身份。always 返回 {resolution, matched_on, matched, fields}，fields 拿不到时为 null。 */
async function resolveIdentity(cap, ctx) {
  const cands = identityCandidates(cap, ctx);
  if (!cands.some((c) => c.value)) {
    return { resolution: 'no_key', matched_on: null, matched: null, fields: null };
  }
  if (!identity.enabled) return { resolution: 'resolver_disabled', matched_on: null, matched: null, fields: null };
  let r = identity.lookup(cands, true);
  if (r.resolution === 'not_indexed' || r.resolution === 'no_identity_line') {
    await new Promise((res) => setTimeout(res, IDENTITY_RETRY_MS));
    try {
      await identity.pump();
    } catch {
      /* pump 自己吞错 */
    }
    r = identity.lookup(cands, true);
  }
  r = identity.lookup(cands); // 最后一次不加 quiet，hits/misses 每条记录只计一遍
  // matched 列出这条记录上「所有能用来 join 的键」，matched_on 才是真正命中的那个：
  // 换机器后命中率掉下来时，靠这两个字段就能看出是键没了还是日志里没有键
  const seen = cands.filter((c) => c.value);
  r.matched = seen.length ? Object.fromEntries(seen.map((c) => [c.matched_on, String(c.value).slice(0, 64)])) : null;
  return r;
}

function providerFromEndpoint(pathname) {
  const p = detectProvider(String(pathname || '').split('?')[0]);
  if (p === 'anthropic') return 'anthropic';
  if (p.startsWith('openai')) return 'openai';
  if (p === 'gemini') return 'gemini';
  if (p === 'images') return 'openai';
  return null;
}

// ===========================================================================
// 图片：双模式普查 + 尺寸嗅探 + multipart 清单
//
// 为什么双模式：ARCHIVER_MAX_BODY_BYTES 是按方向的截断上限，线上已经有 8012KB 的请求体，
// 被截断的 body tryJson() 直接返回 null —— 那时结构化的 messages/input 全都不存在，
// 只剩一段前缀字节。所以图片计数必须也能在字节层面扫，否则最大的请求反而什么都没记到。
// ===========================================================================

const IMAGE_MIME_OK = new Set([
  'image/png', 'image/jpeg', 'image/gif', 'image/webp', 'image/bmp', 'image/tiff',
  'image/avif', 'image/heic', 'image/heif', 'image/svg+xml', 'image/x-icon', 'image/apng',
]);
// 字段名清单照抄 sub2api 自己的解析器 service/content_moderation_input.go:204-277，
// 它认得的形状我们也认得；但归档要全量遍历（它只看最后一轮）。
const IMAGE_DATA_KEYS = ['data', 'base64', 'b64_json', 'image_base64', 'imageBase64', 'bytesBase64Encoded', 'bytes_base64_encoded'];
const IMAGE_MIME_KEYS = ['media_type', 'mime_type', 'mimeType', 'mimetype', 'format', 'filetype'];
const IMG_ROOT_KEYS = ['messages', 'input', 'contents', 'prompt', 'images'];
const IMG_WALK_NODES = 20000;
const IMG_WALK_DEPTH = 12;
const IMG_RAW_HITS = 400;
const MIN_RAW_B64_CHARS = 512;

function normImageMime(m) {
  const s = String(m === undefined || m === null ? '' : m).trim().toLowerCase().split(';')[0].trim();
  if (!s) return null;
  if (s === 'image/jpg') return 'image/jpeg';
  return IMAGE_MIME_OK.has(s) ? s : null;
}

/** 不 decode 就估出解码后字节数（4.7MB 的图 decode 一次只为计数太亏）；不是 base64 就返回 0 */
function b64DecodedLen(s) {
  const str = typeof s === 'string' ? s : String(s === undefined || s === null ? '' : s);
  if (!str) return 0;
  if (/^[A-Za-z0-9+/]+={0,2}$/.test(str)) {
    const pad = str.endsWith('==') ? 2 : str.endsWith('=') ? 1 : 0;
    return Math.floor(((str.length - pad) * 3) / 4);
  }
  let chars = 0;
  let pad = 0;
  for (let i = 0; i < str.length; i++) {
    const code = str.charCodeAt(i);
    const alpha = (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || (code >= 48 && code <= 57)
      || code === 43 || code === 47 || code === 45 || code === 95;
    if (alpha) { chars++; pad = 0; } else if (code === 61) pad++;
    else if (code === 32 || code === 9 || code === 10 || code === 13) { /* base64 里的换行/空白，跳过 */ }
    else return 0;
  }
  if (pad > 2) return 0;
  return Math.floor((chars * 3) / 4);
}

/** `data:image/png;base64,xxxx` → {mime, payload}；mime 不合法或不是 base64 就返回 null。
 *  提示词里的字面占位串 `data:image/...;base64,` 会在这一步被拒（image/... 不是具体 mime）。 */
function splitDataUrl(s) {
  if (typeof s !== 'string' || s.slice(0, 5) !== 'data:') return null;
  const comma = s.indexOf(',');
  if (comma < 5 || comma > 400) return null;
  const head = s.slice(5, comma);
  const semi = head.indexOf(';');
  if (semi < 0) return null;
  const mime = normImageMime(head.slice(0, semi));
  if (!mime) return null;
  if (!/base64/.test(head.slice(semi + 1).toLowerCase().replace(/\s/g, ''))) return null;
  return { mime, payload: s.slice(comma + 1) };
}

/** PNG IHDR / GIF LSD / WEBP(VP8|VP8L|VP8X) / JPEG SOFn；认不出返回 null */
function sniffImageDims(buf, mime) {
  try {
    if (!buf || buf.length < 12) return null;
    if (buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47 && buf.length >= 24) {
      if (buf.toString('latin1', 12, 16) === 'IHDR') return { width: buf.readUInt32BE(16), height: buf.readUInt32BE(20) };
      return null;
    }
    if (buf.toString('latin1', 0, 4) === 'GIF8') return { width: buf.readUInt16LE(6), height: buf.readUInt16LE(8) };
    if (buf.toString('latin1', 0, 4) === 'RIFF' && buf.toString('latin1', 8, 12) === 'WEBP') {
      const tag = buf.toString('latin1', 12, 16);
      if (tag === 'VP8X' && buf.length >= 30) return { width: buf.readUIntLE(24, 3) + 1, height: buf.readUIntLE(27, 3) + 1 };
      if (tag === 'VP8L' && buf.length >= 25 && buf[20] === 0x2f) {
        const bits = buf.readUInt32LE(21);
        return { width: (bits & 0x3fff) + 1, height: ((bits >>> 14) & 0x3fff) + 1 };
      }
      if (tag === 'VP8 ') {
        for (let p = 20; p < Math.min(buf.length - 8, 64); p++) {
          if (buf[p] === 0x9d && buf[p + 1] === 0x01 && buf[p + 2] === 0x2a && buf[p + 3] === 0x26) {
            return { width: buf.readUInt16LE(p + 4) & 0x3fff, height: buf.readUInt16LE(p + 6) & 0x3fff };
          }
        }
      }
      return null;
    }
    if (buf[0] === 0xff && buf[1] === 0xd8) {
      let p = 2;
      while (p + 9 < buf.length) {
        if (buf[p] !== 0xff) { p++; continue; }
        const m = buf[p + 1];
        if (m >= 0xc0 && m <= 0xcf && m !== 0xc4 && m !== 0xc8 && m !== 0xcc) {
          return { width: buf.readUInt16BE(p + 7), height: buf.readUInt16BE(p + 5) };
        }
        if (m === 0x01 || (m >= 0xd0 && m <= 0xd9)) { p += 2; continue; }
        p += 2 + buf.readUInt16BE(p + 2);
      }
      return null;
    }
  } catch {
    /* 嗅探失败只影响宽高字段 */
  }
  return null;
}

/** 尺寸在文件头几百字节里，所以只 decode 前 1KB 的 base64，不碰整张图 */
function sniffDimsFromB64(payload) {
  if (typeof payload !== 'string' || payload.length < 24) return null;
  try {
    return sniffImageDims(Buffer.from(payload.slice(0, 1400), 'base64'), null);
  } catch {
    return null;
  }
}

// 进程内图片去重：同一会话几十轮重复的那批图在一个进程里就全命中了。
// 重启后重复的少数图是幂等覆盖同一个 key，不额外占桶，所以这里不需要 TTL。
const imageDedupCache = new BoundedMap(20000, 0);
const IMG_SPILL_BUDGET = 32 * 1024 * 1024; // 单条记录最多抽走这么多图片字节

// 只靠键名认的 base64 图片字段（截断前缀里认不了 media_type 之外的结构）
const RAW_B64_KEYS = ['b64_json', 'data', 'image_base64', 'imageBase64'];
// 常见图片格式的 base64 前缀（文件魔数编码后是固定的），raw_scan 没有 mime 字段时靠这个判格式
const B64_MAGIC = [['iVBOR', 'image/png'], ['/9j/', 'image/jpeg'], ['/+8/', 'image/jpeg'], ['/9I/', 'image/jpeg'], ['R0lGOD', 'image/gif'], ['UklGR', 'image/webp'], ['Qk0', 'image/bmp'], ['T1VPRg', 'image/tiff'], ['SVFBQUF', 'image/heif']];

function hidden(obj, key, value) {
  Object.defineProperty(obj, key, { value, enumerable: false, writable: true, configurable: true });
}

/** 字节级扫描：body 被截断（或根本不是 JSON）时用这个 */
function scanImagesRaw(buf) {
  const refs = [];
  const seenOffsets = new Set();
  let from = 0;
  while (refs.length < IMG_RAW_HITS) {
    const i = buf.indexOf('data:', from, 'latin1');
    if (i < 0) break;
    from = i + 5;
    const semi = buf.indexOf(';', i + 5, 'latin1');
    const comma = buf.indexOf(',', i + 5, 'latin1');
    if (semi < 0 || comma < 0 || comma - i > 400 || comma < semi) continue;
    const mime = normImageMime(buf.toString('latin1', i + 5, semi));
    if (!mime) continue;
    if (!/base64/i.test(buf.toString('latin1', semi + 1, comma).replace(/\s/g, ''))) continue;
    let p = comma + 1;
    let chars = 0;
    while (p < buf.length) {
      const code = buf[p];
      const alpha = (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || (code >= 48 && code <= 57)
        || code === 43 || code === 47 || code === 45 || code === 95 || code === 61;
      if (!alpha) break;
      p++;
      chars++;
    }
    if (chars < MIN_RAW_B64_CHARS) continue;
    seenOffsets.add(i);
    refs.push({ kind: 'base64', mime, bytes: Math.floor((chars * 3) / 4), raw_offset: i, payload_at: comma + 1, payload_chars: chars, stubbed: false, field: null });
    from = p;
  }
  // OpenAI/Anthropic 的键形态：{"b64_json":"..."}、{"source":{"data":"..."}} —— 没有 data: 前缀，只有键名可认
  for (const key of RAW_B64_KEYS) {
    let f2 = 0;
    const needle = '"' + key + '"';
    while (refs.length < IMG_RAW_HITS) {
      const j = buf.indexOf(needle, f2, 'latin1');
      if (j < 0) break;
      f2 = j + needle.length;
      const colon = buf.indexOf(':', j + needle.length, 'latin1');
      if (colon < 0 || colon - j > needle.length + 6) continue;
      const q = buf.indexOf('"', colon + 1, 'latin1');
      if (q < 0 || q - colon > 4) continue;
      let p = q + 1;
      let chars = 0;
      while (p < buf.length) {
        const code = buf[p];
        const alpha = (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || (code >= 48 && code <= 57)
          || code === 43 || code === 47 || code === 61;
        if (!alpha) break;
        p++;
        chars++;
      }
      if (chars < MIN_RAW_B64_CHARS) continue;
      // mime 往回找邻居字段（media_type/mime_type 通常就在前面几十到几百字节内）
      const back = buf.toString('latin1', Math.max(0, j - 400), j);
      const mm = /"(?:media_type|mime_type|mimeType|mime)"\s*:\s*"([^"]{3,40})"/.exec(back);
      let mime = normImageMime(mm ? mm[1] : null);
      if (!mime) {
        // 没有 mime 字段就看 base64 的头几个字符（文件魔数编码后是固定的）
        const head = buf.toString('latin1', q + 1, Math.min(buf.length, q + 12));
        for (const [pre, m] of B64_MAGIC) if (head.startsWith(pre)) { mime = m; break; }
      }
      if (!mime && (key === 'b64_json' || key === 'image_base64' || key === 'imageBase64')) mime = 'image/png';
      // 裸 "data" 字段可能是音频等别的二进制（input_audio.data 就是 base64 WAV），
      // 认不出是图就不猜 —— 宁可少报也不能把图片数报错
      if (!mime) continue;
      refs.push({ kind: 'base64', mime, bytes: Math.floor((chars * 3) / 4), raw_offset: j, payload_at: q + 1, payload_chars: chars, stubbed: false, field: key });
      f2 = p;
    }
  }
  return refs;
}

/** 结构化遍历：reqJson 解析成功时走这条，能拿到 field 路径并可桩替换 */
function walkImages(node, path, ctxW) {
  const { add, consumed, nodes, depth = 0 } = ctxW;
  if (nodes.n++ > IMG_WALK_NODES || depth > IMG_WALK_DEPTH) { nodes.capped = true; return; }
  if (typeof node === 'string') {
    if (consumed.has(node) || node.slice(0, 5) !== 'data:') return;
    const du = splitDataUrl(node);
    if (du) { consumed.add(node); consumed.add(du.payload); add({ kind: 'base64', mime: du.mime, payload: du.payload, field: path }); }
    return;
  }
  if (node === null || typeof node !== 'object') return;
  if (consumed.has(node)) return;
  if (Array.isArray(node)) {
    for (let i = 0; i < node.length; i++) {
      const el = node[i];
      if (typeof el === 'string') {
        if (consumed.has(el) || el.slice(0, 5) !== 'data:') continue;
        const du = splitDataUrl(el);
        if (du) {
          consumed.add(el);
          consumed.add(du.payload);
          add({ kind: 'base64', mime: du.mime, payload: du.payload, field: path + '[' + i + ']', setAt: [node, i] });
        }
        continue;
      }
      walkImages(el, path + '[' + i + ']', { add, consumed, nodes, depth: depth + 1 });
    }
    return;
  }
  const t = typeof node.type === 'string' ? node.type : '';
  const isImageish = /image|inline/i.test(t);

  // 一个节点只按一种形状认领，认领掉的子节点不再往下走（否则同一张图会被重复计数）
  let claimed = false;
  if (node.image_url !== undefined && node.image_url !== null) {
    const iu = node.image_url;
    if (typeof iu === 'string') {
      const du = splitDataUrl(iu);
      claimed = true;
      consumed.add(node);
      consumed.add(iu);
      if (du) add({ kind: 'base64', mime: du.mime, payload: du.payload, field: path + '.image_url', setAt: [node, 'image_url'] });
      else if (/^https?:\/\//i.test(iu)) add({ kind: 'url', mime: normImageMime(iu.media_type || guessMimeFromUrl(iu)), url: iu, field: path + '.image_url' });
    } else if (typeof iu === 'object' && iu !== null && typeof iu.url === 'string') {
      claimed = true;
      consumed.add(node);
      consumed.add(iu);
      const du = splitDataUrl(iu.url);
      if (du) add({ kind: 'base64', mime: du.mime, payload: du.payload, field: path + '.image_url.url', setAt: [iu, 'url'] });
      else if (/^https?:\/\//i.test(iu.url)) add({ kind: 'url', mime: normImageMime(iu.media_type || guessMimeFromUrl(iu.url)), url: iu.url, field: path + '.image_url.url' });
    }
  }
  if (!claimed) {
    const inlineKey = node.inline_data !== undefined && node.inline_data !== null ? 'inline_data' : (node.inlineData !== undefined && node.inlineData !== null ? 'inlineData' : null);
    const inline = inlineKey ? node[inlineKey] : null;
    if (inline && typeof inline === 'object' && typeof inline.data === 'string') {
      const mime = normImageMime(inline.mime_type || inline.mimeType || node.media_type || node.mime_type);
      if (mime) {
        claimed = true;
        consumed.add(node);
        consumed.add(inline);
        add({ kind: 'base64', mime, payload: inline.data, field: path + '.' + inlineKey + '.data', setAt: [inline, 'data'] });
      }
    }
    const fdKey = node.file_data !== undefined && node.file_data !== null ? 'file_data' : (node.fileData !== undefined && node.fileData !== null ? 'fileData' : null);
    const fd = fdKey ? node[fdKey] : null;
    if (!claimed && fd && typeof fd === 'object') {
      const uriKey = fd.file_uri !== undefined && fd.file_uri !== null ? 'file_uri' : (fd.fileUri !== undefined && fd.fileUri !== null ? 'fileUri' : null);
      const uri = uriKey ? fd[uriKey] : null;
      if (typeof uri === 'string') {
        claimed = true;
        consumed.add(node);
        consumed.add(fd);
        const du = splitDataUrl(uri);
        if (du) add({ kind: 'base64', mime: du.mime, payload: du.payload, field: path + '.' + fdKey + '.' + uriKey, setAt: [fd, uriKey] });
        else if (/^https?:\/\//i.test(uri)) add({ kind: 'url', mime: normImageMime(fd.mime_type || fd.mimeType || guessMimeFromUrl(uri)), url: uri, field: path + '.' + fdKey + '.' + uriKey });
      }
    }
  }
  if (!claimed) {
    for (const dk of IMAGE_DATA_KEYS) {
      const v = node[dk];
      if (typeof v !== 'string') continue;
      let mime = null;
      for (const mk of IMAGE_MIME_KEYS) { const m = normImageMime(node[mk]); if (m) { mime = m; break; } }
      if (!mime && (dk === 'b64_json' || dk === 'image_base64' || dk === 'imageBase64')) mime = 'image/png';
      if (!mime) continue;
      const bytes = b64DecodedLen(v);
      if (bytes <= 0) continue;
      claimed = true;
      consumed.add(node);
      consumed.add(v);
      add({ kind: 'base64', mime, payload: v, bytes, field: path + '.' + dk, setAt: [node, dk] });
      break;
    }
  }
  if (!claimed && typeof node.url === 'string' && (isImageish || node.url.slice(0, 5) === 'data:')) {
    const du = splitDataUrl(node.url);
    if (du) {
      claimed = true;
      consumed.add(node);
      consumed.add(node.url);
      add({ kind: 'base64', mime: du.mime, payload: du.payload, field: path + '.url', setAt: [node, 'url'] });
    }
  }

  for (const [k, v] of Object.entries(node)) {
    if (consumed.has(v)) continue;
    if (k === 'type' || k === 'role' || k === 'id' || k === 'detail') continue;
    if (typeof v === 'object' && v !== null) {
      walkImages(v, path ? path + '.' + k : k, { add, consumed, nodes, depth: depth + 1 });
    } else if (typeof v === 'string' && v.slice(0, 5) === 'data:') {
      const du = splitDataUrl(v);
      if (du) {
        consumed.add(v);
        consumed.add(du.payload);
        add({ kind: 'base64', mime: du.mime, payload: du.payload, field: path + '.' + k, setAt: [node, k] });
      }
    }
  }
}

const URL_EXT_MIME = { png: 'image/png', jpg: 'image/jpeg', jpeg: 'image/jpeg', gif: 'image/gif', webp: 'image/webp', bmp: 'image/bmp', avif: 'image/avif', tif: 'image/tiff', tiff: 'image/tiff', heic: 'image/heic' };
function guessMimeFromUrl(u) {
  const m = /\.([a-z0-9]+)(?:\?|#|$)/i.exec(String(u || ''));
  return m ? (URL_EXT_MIME[m[1].toLowerCase()] || null) : null;
}

/**
 * 图片普查（不落盘，只计数 + 出引用）。
 * @returns {{mode:string, count:number, bytes:number, by_mime:object, refs:object[], image_count:number}}
 */
function censusImages(buf, reqJson, opts = {}) {
  const origin = opts.origin === 'response' ? 'response' : 'request';
  const store = opts.store || CFG.imageStore;
  const maxBytes = opts.maxBytes || CFG.imageMaxBytes;
  const maxPer = opts.maxPerRecord || CFG.imageMaxPerRecord;
  const out = {
    mode: 'none', origin, count: 0, bytes: 0, by_mime: {}, refs: [],
    skipped: { count: 0, reason: null }, truncated: Boolean(opts.truncated),
    image_count: 0, image_size: null,
  };
  if (store === 'off' || CFG.imagesEnabled === false) return { mode: 'off', origin, count: 0, bytes: 0, by_mime: {}, refs: [], skipped: { count: 0, reason: null }, image_count: 0, image_size: null };
  const wantSha = store === 'extract';

  const add = (r) => {
    const bytes = r.bytes !== undefined ? r.bytes : (r.payload !== undefined ? b64DecodedLen(r.payload) : 0);
    if (!r.mime && r.kind === 'base64') return;
    if (bytes > maxBytes) {
      out.skipped.count++;
      out.skipped.reason = 'too_large';
      return;
    }
    if (out.refs.length >= maxPer) {
      out.skipped.count++;
      if (!out.skipped.reason) out.skipped.reason = 'per_record_cap';
      return;
    }
    const ref = {
      i: out.refs.length,
      origin,
      field: r.field === undefined ? null : r.field,
      kind: r.kind,
      mime: r.mime || null,
      bytes,
    };
    if (r.kind === 'url') ref.url = String(r.url).slice(0, 2048);
    if (wantSha && r.kind === 'base64' && r.payload) {
      try {
        ref.sha256 = sha256hex(Buffer.from(r.payload, 'base64'));
      } catch {
        /* 解不出来就不给 sha，普查数字仍然算 */
      }
    }
    if (r.kind === 'base64' && r.payload) {
      const d = sniffDimsFromB64(r.payload);
      if (d && d.width > 0 && d.height > 0) { ref.width = d.width; ref.height = d.height; }
      if (!out.image_size) out.image_size = ref.width ? ref.width + 'x' + ref.height : null;
      hidden(ref, 'payload', r.payload);
      if (r.setAt) hidden(ref, 'setAt', r.setAt);
    }
    out.refs.push(ref);
    out.count++;
    out.bytes += bytes;
    const key = ref.mime || 'unknown';
    const g = out.by_mime[key] || (out.by_mime[key] = { count: 0, bytes: 0 });
    g.count++;
    g.bytes += bytes;
  };

  if (reqJson && typeof reqJson === 'object') {
    out.mode = 'structured';
    const nodes = { n: 0, capped: false };
    const consumed = new Set();
    const roots = IMG_ROOT_KEYS.filter((k) => reqJson[k] !== undefined && reqJson[k] !== null);
    const w = { add, consumed, nodes, depth: 0 };
    if (roots.length) {
      for (const k of roots) {
        const v = reqJson[k];
        if (typeof v === 'string' && v.slice(0, 5) === 'data:') {
          const du = splitDataUrl(v);
          if (du) {
            consumed.add(v);
            consumed.add(du.payload);
            add({ kind: 'base64', mime: du.mime, payload: du.payload, field: k, setAt: [reqJson, k] });
          }
          continue;
        }
        walkImages(v, k, w);
      }
    } else {
      walkImages(reqJson, '', w);
    }
    if (nodes.capped) out.walk_capped = true;
  } else if (buf && buf.length) {
    out.mode = 'raw_scan';
    for (const r of scanImagesRaw(buf)) {
      if (r.kind === 'base64' && r.bytes > maxBytes) { out.skipped.count++; out.skipped.reason = 'too_large'; continue; }
      if (out.refs.length >= maxPer) { out.skipped.count++; if (!out.skipped.reason) out.skipped.reason = 'per_record_cap'; continue; }
      r.i = out.refs.length;
      if (wantSha) {
        // 截断前缀里的 base64 不是完整图，只按已有字节给个「前缀哈希」没意义 → 不给 sha
        r.sha_prefix_only = true;
      }
      out.refs.push(r);
      out.count++;
      out.bytes += r.bytes || 0;
      const g = out.by_mime[r.mime] || (out.by_mime[r.mime] = { count: 0, bytes: 0 });
      g.count++;
      g.bytes += r.bytes || 0;
      // 尺寸在文件头几百字节里，所以直接从原 buffer 切一段 decode，截断的前缀也够
      if (r.payload_at !== undefined) {
        const d = sniffDimsFromB64(buf.toString('latin1', r.payload_at, Math.min(buf.length, r.payload_at + 1400)));
        if (d && d.width > 0 && d.height > 0) {
          r.width = d.width;
          r.height = d.height;
          if (!out.image_size) out.image_size = d.width + 'x' + d.height;
        }
        delete r.payload_at;
        delete r.payload_chars;
      }
    }
  } else {
    out.mode = 'empty';
  }
  out.image_count = out.count;
  if (!out.image_size && reqJson && typeof reqJson.size === 'string' && /^\d+x\d+$/.test(reqJson.size)) out.image_size = reqJson.size;
  if (out.mode === 'structured') for (const r of out.refs) if (r.kind === 'base64') r.stubbed = false;
  return out;
}

const MULTIPART_TEXT_FIELDS = ['model', 'prompt', 'size', 'n', 'quality', 'background', 'partial_images', 'input_fidelity', 'output_format', 'output_compression', 'user', 'stream', 'style', 'response_format'];

/** multipart/form-data：只出 part 清单，不抽字节（本机零该流量），也不 utf8 解码整段（那会变成有损乱码） */
async function multipartManifest(buf, contentType) {
  const ct = String(contentType || '');
  const m = /boundary\s*=\s*("?)([^";]+)\1/i.exec(ct);
  if (!m) return { is_multipart: true, parts: [], note: 'no_boundary' };
  const boundary = m[2];
  const parts = [];
  try {
    const form = await new Request('http://archiver.invalid/', {
      method: 'POST',
      headers: { 'content-type': ct },
      body: new Uint8Array(buf),
      duplex: 'half',
    }).formData();
    for (const [name, value] of form.entries()) {
      const isFile = typeof value !== 'string';
      const p = { name: String(name).slice(0, 64) };
      if (isFile) {
        p.filename = String(value.name || '').slice(0, 256);
        p.mime = String(value.type || '') || null;
        p.bytes = value.size !== undefined ? value.size : (value.buffer ? (await value.buffer()).length : null);
        if (normImageMime(p.mime)) p.image = true;
      } else {
        const s = String(value);
        p.bytes = Buffer.byteLength(s);
        if (MULTIPART_TEXT_FIELDS.includes(p.name)) p.value = s.slice(0, 512);
        else p.value_len = s.length;
      }
      parts.push(p);
    }
    return { is_multipart: true, boundary, parts, total_bytes: buf.length };
  } catch {
    /* undici 解析失败 → 手切边界 */
  }
  const delim = Buffer.from('--' + boundary);
  let from = buf.indexOf(delim);
  while (from >= 0 && parts.length < 200) {
    const start = from + delim.length;
    const next = buf.indexOf(delim, start);
    if (next < 0) break;
    const seg = buf.subarray(start, next);
    const headEnd = seg.indexOf('\r\n\r\n');
    const head = (headEnd < 0 ? seg : seg.subarray(0, headEnd)).toString('utf8');
    const bodyLen = headEnd < 0 ? 0 : seg.length - headEnd - 4 - 2; // 去掉结尾 \r\n
    const nm = /name="([^"]*)"/i.exec(head);
    const fn = /filename="([^"]*)"/i.exec(head);
    const cm = /content-type:\s*([^\r\n;]+)/i.exec(head);
    const p = { name: nm ? nm[1].slice(0, 64) : '', bytes: Math.max(0, bodyLen) };
    if (fn) {
      p.filename = fn[1].slice(0, 256);
      p.mime = cm ? cm[1].trim() : null;
      if (normImageMime(p.mime)) p.image = true;
    } else if (MULTIPART_TEXT_FIELDS.includes(p.name) && headEnd >= 0) {
      p.value = seg.subarray(headEnd + 4, headEnd + 4 + Math.min(512, Math.max(0, bodyLen))).toString('utf8');
    }
    parts.push(p);
    from = next;
  }
  return { is_multipart: true, boundary, parts, total_bytes: buf.length, manual_split: true };
}

let imagesDisabledWarned = false;
let imagesForcedCensusWarned = false;

/** 图片桩：URN 仍是字符串，原 JSON 的字段类型不被破坏（换成对象会让数组/字符串混型） */
const IMG_URN_PREFIX = 'urn:archiver:image:sha256:';

/** census 结果里去掉 refs 与私有字段，只留统计（refs 统一放 images.refs，一条记录不存两份） */
function censusView(c) {
  if (!c) return null;
  const v = { mode: c.mode, count: c.count, bytes: c.bytes, by_mime: c.by_mime || {} };
  if (c.truncated) v.truncated = true;
  if (c.walk_capped) v.walk_capped = true;
  if (c.image_size) v.image_size = c.image_size;
  if (c.skipped && c.skipped.count) v.skipped = { count: c.skipped.count, reason: c.skipped.reason };
  return v;
}

// ---------------------------------------------------------------------------
// 单次请求的归档器
// ---------------------------------------------------------------------------

class Capture {
  constructor(req) {
    this.id = crypto.randomUUID();
    this.tStart = Date.now();
    this.tTtfb = null;
    this.tEnd = null;
    this.truncated = { request: false, response: false };
    this.reqBuf = [];
    this.reqBytes = 0;
    this.resBuf = [];
    this.resBytes = 0;
    this.reserved = 0; // 占用的全局内存预算总量，dispose 时一次释放
    this.used = { request: 0, response: 0, sse: 0 }; // maxBodyBytes 是「每个方向」的上限
    this.status = null;
    this.resHeaders = null;
    this.metaOnly = false;
    this.sse = null;
    this.reassembler = null;
    this.provider = detectProvider(req.url.split('?')[0]);
    this.incomplete = false;
    this.error = null;
    this.injectedRequestId = false;
    this.clientIp = (req.headers['x-real-ip'] || req.headers['cf-connecting-ip'] || req.socket.remoteAddress || '').toString();
    STATS.inFlightCaptures++;
  }

  /** 返回本块允许保留的字节数（可能小于 n —— 那是截断保留前缀，不是整块丢弃） */
  #allow(n, bucket = this.pendingSide) {
    if (this.metaOnly) return 0;
    const allow = Math.max(0, Math.min(n, CFG.maxBodyBytes - this.used[bucket]));
    if (allow < n) this.truncated[this.pendingSide] = true;
    if (allow === 0) return 0;
    if (!budget.reserve(allow)) {
      this.metaOnly = true;
      this.truncated[this.pendingSide] = true;
      STATS.captureSkippedBudget++;
      return 0;
    }
    this.reserved += allow;
    this.used[bucket] += allow;
    return allow;
  }

  pendingSide = 'request';

  teeRequest(chunk) {
    this.pendingSide = 'request';
    this.reqBytes += chunk.length;
    const n = this.#allow(chunk.length);
    if (n > 0) this.reqBuf.push(Buffer.from(chunk.subarray(0, n)));
  }

  teeResponse(chunk) {
    this.pendingSide = 'response';
    if (this.tTtfb === null) this.tTtfb = Date.now();
    this.resBytes += chunk.length;
    const n = this.#allow(chunk.length);
    if (n > 0) this.resBuf.push(Buffer.from(chunk.subarray(0, n)));
    if (this.sse) {
      // 流式重组是这条记录最有价值的部分，不能因为 raw 前缀存满了就断喂
      const m = this.#allow(chunk.length, 'sse');
      if (m > 0) {
        try {
          this.sse.push(this.sseDecoder.write(chunk.subarray(0, m)));
        } catch {
          /* ignore */
        }
      }
    }
  }

  enableSse() {
    this.reassembler = new ReplyReassembler();
    // 多字节字符可能被切在两个网络分块之间：逐块 toString('utf8') 会把残缺字节变成 U+FFFD，
    // StringDecoder 会把不完整的尾部字节留到下一块再解码
    this.sseDecoder = new StringDecoder('utf8');
    this.sse = new SseParser((evt) => this.reassembler.feed(evt));
  }

  raw(kind) {
    const buf = Buffer.concat(kind === 'req' ? this.reqBuf : this.resBuf);
    return buf;
  }

  /** 桩替换：只在该字段确实是被 JSON.parse 出来的可写字符串位置时做，否则保留内联（数据不丢） */
  #stubImage(r) {
    if (!r.setAt || !r.sha256) return;
    try {
      r.setAt[0][r.setAt[1]] = IMG_URN_PREFIX + r.sha256;
      r.stubbed = true;
    } catch {
      /* 只读/代理对象 → 留着内联字节 */
    }
  }

  /** 把请求侧的内联 base64 抽成独立对象（内容寻址 + 进程内去重），成功才打桩 */
  async #spillImages(list, block) {
    let budgetLeft = IMG_SPILL_BUDGET;
    for (const r of list) {
      if (!r.sha256 || r.sha_prefix_only) continue;
      if (r.bytes < CFG.imageInlineLimit) continue; // 小图留在体内联，省对象数
      if (budgetLeft < r.bytes) {
        block.skipped.count++;
        block.skipped.reason = block.skipped.reason || 'budget';
        continue;
      }
      budgetLeft -= r.bytes;
      // 名字里只放 8 位日期（不放时刻）：同一张图同一天在哪个请求里出现都落到同一个 spool 名，
      // 上传重试/多进程并发时是幂等覆盖，不会攒出两份
      const name = fmtTs(new Date(this.tStart)).slice(0, 8) + '_' + safeId(CFG.hostname) + '_img_' + r.sha256 + '.' + (EXT_BY_MIME[r.mime] || 'bin');
      const key = keyForSpoolName(name);
      const noteHit = (hitKey) => {
        r.spilled = true;
        r.dedup = true;
        r.key = hitKey;
        block.spilled.count++;
        block.spilled.bytes += r.bytes;
        block.spilled.dedup++;
        STATS.imageDedupSkips++;
        this.#stubImage(r);
      };
      if (CFG.imageDedup !== 'off') {
        const cached = imageDedupCache.get(r.sha256);
        if (cached) {
          noteHit(cached);
          continue;
        }
        if (CFG.imageDedup === 'head' && bucketConfigured && (await s3Exists(key))) {
          imageDedupCache.set(r.sha256, key);
          noteHit(key);
          continue;
        }
      }
      let buf = null;
      try {
        buf = Buffer.from(r.payload, 'base64');
      } catch {
        buf = null;
      }
      if (!buf || !buf.length) {
        STATS.imageSpillErrors++;
        block.spill_failed = true;
        continue;
      }
      const wrote = await spoolWriteBytes(name, buf);
      buf = null;
      if (!wrote) {
        // 写盘失败 → 内联字节原样留在 body 里，记录照常归档
        STATS.imageSpillErrors++;
        block.skipped.count++;
        block.skipped.reason = block.skipped.reason || 'write_failed';
        continue;
      }
      imageDedupCache.set(r.sha256, key);
      r.spilled = true;
      r.key = key;
      block.spilled.count++;
      block.spilled.bytes += r.bytes;
      STATS.imageSpills++;
      STATS.imageSpillBytes += r.bytes;
      this.#stubImage(r);
    }
  }

  /** 图片普查 + 抽字节（schema_version 2 的 images 块）。调用方负责 try/catch，本函数抛错不影响记录落盘 */
  async #imagesBlock({ reqBuf, reqJson, resBuf, resJson, ctx }) {
    const block = {
      mode: 'none',
      store: CFG.imageStore,
      count: 0,
      bytes: 0,
      request: null,
      response: null,
      spilled: { count: 0, bytes: 0, dedup: 0 },
      inline: { count: 0, bytes: 0 },
      skipped: { count: 0, reason: null },
      image_count: 0,
      image_size: null,
      refs: [],
    };
    if (this.metaOnly) {
      block.reason = 'meta_only';
      return block;
    }
    let store = CFG.imageStore;
    if (store === 'extract' && !CFG.storeRaw) {
      // 合规模式（不存请求体）下单独把图片字节存进桶是自相矛盾的 → 退回只普查
      store = 'census';
      if (!imagesForcedCensusWarned) {
        imagesForcedCensusWarned = true;
        log('warn', 'images_store_forced_census', { reason: 'ARCHIVER_STORE_RAW=false' });
      }
    }
    block.store = store;
    if (store === 'off' || CFG.imagesEnabled === false) {
      block.mode = 'off';
      block.reason = CFG.imagesEnabled === false ? 'images_disabled' : 'image_store_off';
      if (CFG.imagesEnabled === false && !imagesDisabledWarned) {
        imagesDisabledWarned = true;
        log('warn', 'images_disabled', { reason: 'ARCHIVER_IMAGES_ENABLED=false', note: '图片只按内联计数都不做了；想看用量把 ARCHIVER_IMAGES_ENABLED 打开、用 ARCHIVER_IMAGE_STORE=census 只普查不落字节' });
      }
      return block;
    }

    const reqCt = headerValue((ctx.reqHeaders || {})['content-type'] || '');
    let reqCensus;
    if (sniffText(reqBuf, reqCt).kind === 'multipart') {
      // multipart 的字节既不是 JSON 也不是 base64 内联 → 只出 part 清单，不抽字节（本机零该流量）
      reqCensus = { mode: 'multipart', count: 0, bytes: 0, by_mime: {}, refs: [], truncated: this.truncated.request, skipped: { count: 0, reason: null } };
      block.multipart = await multipartManifest(reqBuf, reqCt);
    } else {
      reqCensus = censusImages(reqBuf, reqJson, { origin: 'request', store, truncated: this.truncated.request });
    }
    // 响应侧只普查不抽字节：桩要改的是请求 JSON，回复里的图本来就是一次性的
    const resCensus = censusImages(resBuf, this.sse ? null : resJson, { origin: 'response', store: 'census', truncated: this.truncated.response });

    block.request = censusView(reqCensus);
    block.response = censusView(resCensus);
    block.count = reqCensus.count + resCensus.count;
    block.bytes = reqCensus.bytes + resCensus.bytes;
    block.image_count = block.count;
    block.image_size = reqCensus.image_size || resCensus.image_size || null;
    block.mode = reqCensus.mode !== 'empty' ? reqCensus.mode : resCensus.mode;
    for (const c of [reqCensus, resCensus]) {
      if (c.skipped && c.skipped.count) {
        block.skipped.count += c.skipped.count;
        block.skipped.reason = block.skipped.reason || c.skipped.reason;
      }
    }

    if (store === 'extract') await this.#spillImages(reqCensus.refs, block);
    for (const r of [...reqCensus.refs, ...resCensus.refs]) {
      r.i = block.refs.length;
      if (r.kind === 'base64' && !r.spilled) {
        block.inline.count++;
        block.inline.bytes += r.bytes || 0;
      }
      delete r.payload; // 大块 base64 字符串不留到 JSON.stringify/spoolWrite 之后
      delete r.setAt;
      block.refs.push(r);
    }
    return block;
  }

  async build(ctx) {
    const reqBuf = this.raw('req');
    let resBuf = this.raw('res');

    const contentEncoding = (ctx.resHeaders?.['content-encoding'] || '').toLowerCase();
    let resDecoded = false;
    if (resBuf.length && !this.sse && contentEncoding && contentEncoding !== 'identity') {
      const decoded = await decompress(resBuf, contentEncoding);
      if (decoded) {
        resBuf = decoded;
        resDecoded = true;
      }
    }
    if (this.sse) this.sse.end();

    const reqJson = tryJson(reqBuf);
    const resJson = this.sse ? null : tryJson(resBuf);
    const ts = new Date(this.tStart).toISOString();
    // reply 先算：顶层 model 要「真正答的模型」优先于日志里路由决定的模型
    const reply = this.reassembler ? this.reassembler.result() : extractNonStreamReply(resJson, this.provider);

    const idn = await resolveIdentity(this, ctx);
    const { top, identity: identityBlock } = assembleIdentity({ cap: this, ctx, reqJson, idn, replyModel: reply?.model || null, createdAt: ts });
    let images;
    try {
      images = await this.#imagesBlock({ reqBuf, reqJson, resBuf, resJson, ctx });
    } catch (err) {
      // 图片这一步任何异常都不能让记录丢：普查结果可能就没了，但文本必须落盘
      STATS.imageSpillErrors++;
      images = { mode: 'error', store: CFG.imageStore, error: String((err && err.message) || err).slice(0, 200) };
    }

    const record = {
      schema_version: 2,
      archived_by: 'sub2api-archiver',
      archiver_version: VERSION,
      host: CFG.hostname,
      request_id: this.id,
      ...top,
      client_request_id:
        firstHeaderSegment(ctx.resHeaders?.['x-client-request-id']) ||
        firstHeaderSegment(ctx.reqHeaders['x-client-request-id']) ||
        firstHeaderSegment(ctx.reqHeaders['x-request-id']) ||
        null,
      gateway_request_id: ctx.resHeaders?.['x-request-id'] || ctx.resHeaders?.['request-id'] || ctx.resHeaders?.['x-sub2api-request-id'] || null,
      ts,
      ts_end: new Date(this.tEnd || Date.now()).toISOString(),
      duration_ms: (this.tEnd || Date.now()) - this.tStart,
      ttfb_ms: this.tTtfb ? this.tTtfb - this.tStart : null,
      client_ip: this.clientIp,
      api_key_label: apiKeyLabel(ctx.reqHeaders),
      request: {
        method: ctx.method,
        path: ctx.path,
        http_version: ctx.httpVersion,
        provider: this.provider,
        headers: filterHeaders(ctx.reqHeaders),
        body_bytes: ctx.reqBodyBytes,
        content_type: headerValue(ctx.reqHeaders['content-type'] || ''),
        truncated: this.truncated.request,
      },
      response: {
        status: ctx.status,
        headers: filterHeaders(ctx.resHeaders || {}),
        body_bytes: ctx.resBodyBytes,
        is_stream: Boolean(this.sse),
        content_type: headerValue((ctx.resHeaders || {})['content-type'] || ''),
        content_encoding: contentEncoding || null,
        decoded: resDecoded || undefined,
        truncated: this.truncated.response,
      },
      identity: identityBlock,
      images,
      meta_only: this.metaOnly || undefined,
      incomplete: this.incomplete || undefined,
      error: this.error || ctx.error || null,
    };

    record.reply = reply;
    // summary 必须在图片桩打完之后算：summarizeRequest 会遍历 content 数组统计块类型
    record.summary = { ...(summarizeRequest(reqJson) || {}) };
    if (record.reply?.model) record.summary.model ??= record.reply.model;
    if (record.reply?.usage) record.summary.usage = record.reply.usage;
    if (record.reply?.stop_reason) record.summary.stop_reason = record.reply.stop_reason;
    if (!record.summary.model && resJson?.model) record.summary.model = resJson.model;

    if (CFG.storeRaw && !this.metaOnly) {
      const reqCt = headerValue((ctx.reqHeaders || {})['content-type'] || '');
      const kind = sniffText(reqBuf, reqCt);
      if (kind.kind === 'text') record.request.body = reqJson ?? reqBuf.toString('utf8');
      else {
        // 二进制/multipart 一律不 utf8 解码（那会变成带 U+FFFD 的有损乱码且更大），
        // 结构化信息在 images.multipart 的 part 清单里，这里只留一段真实字节前缀
        if (kind.kind === 'multipart') record.request.body_is_multipart = true;
        record.request.body_b64_limit = reqBuf.length ? reqBuf.subarray(0, 4096).toString('base64') : '';
      }
      record.request.body_bytes_raw = reqBuf.length;

      const rkind = sniffText(resBuf, headerValue((ctx.resHeaders || {})['content-type'] || ''));
      if (rkind.kind === 'text') record.response.body = resJson ?? resBuf.toString('utf8');
      record.response.body_bytes_raw = resBuf.length;
    }

    return record;
  }

  dispose() {
    STATS.inFlightCaptures--;
    budget.release(this.reserved);
    this.reqBuf = [];
    this.resBuf = [];
  }
}

/** 图片这一步的运行状况（--stats / /__archiver/info / 60s ticker 共用） */
function imageStats() {
  return {
    enabled: CFG.imagesEnabled !== false,
    store: CFG.imageStore,
    dedup: CFG.imageDedup,
    spills: STATS.imageSpills,
    spill_bytes: STATS.imageSpillBytes,
    dedup_skips: STATS.imageDedupSkips,
    errors: STATS.imageSpillErrors,
    dedup_cache: imageDedupCache.size,
  };
}

/** 上传聚合的运行状况（--stats / /__archiver/info / 60s ticker 共用）。 */
function batchStats() {
  return {
    mode: CFG.batchMode,
    max_records: CFG.batchMaxRecords,
    max_bytes: CFG.batchMaxBytes,
    max_age_ms: CFG.batchMaxAgeMs,
    containers: STATS.batchContainers,
    records: STATS.batchRecords,
    groups_in_flight: batchInFlight.size,
    member_cache: batchMeta.size,
    // 最近一次规划（每 ~250ms 一次）的现场，用来回答「最新的记录在哪等着」
    plan_ago_ms: batchPlanInfo.at ? Date.now() - batchPlanInfo.at : null,
    scanned: batchPlanInfo.scanned,
    groups: batchPlanInfo.groups,
    oldest_wait_ms: batchPlanInfo.oldestTs ? Date.now() - batchPlanInfo.oldestTs : null,
  };
}

function snapshotStats() {
  return { ...STATS, uptime_s: Math.round((Date.now() - STATS.startedAt) / 1000), budget_used: budget.used, bucket_enabled: bucketConfigured, dry_run: CFG.dryRun, identity: identity.status(), images: imageStats(), batch: batchStats() };
}

function apiKeyLabel(headers) {
  const v = headerValue(headers['x-api-key'] || headers.authorization || headers['x-goog-api-key'] || '');
  if (!v) return null;
  const token = v.replace(/^(Bearer|Basic)\s+/i, '');
  return 'sha256:' + crypto.createHash('sha256').update(token).digest('hex').slice(0, 12);
}

function tryJson(buf) {
  if (!buf || !buf.length) return null;
  const s = buf.toString('utf8').trim();
  if (!s || (s[0] !== '{' && s[0] !== '[')) return null;
  try {
    return JSON.parse(s);
  } catch {
    return null;
  }
}

async function decompress(buf, encoding) {
  try {
    if (encoding.includes('gzip')) return await gunzipAsync(buf);
    if (encoding.includes('deflate')) return await inflateAsync(buf);
    if (encoding.includes('br')) return await brotliDecompressAsync(buf);
    if (encoding.includes('zstd')) return await zstdDecompressAsync(buf);
  } catch {
    return null;
  }
  return null;
}

// ---------------------------------------------------------------------------
// spool（本地落盘 + 异步上传队列）
// ---------------------------------------------------------------------------

const DIRS = {
  root: CFG.spoolDir,
  tmp: path.join(CFG.spoolDir, 'tmp'),
  pending: path.join(CFG.spoolDir, 'pending'),
  dead: path.join(CFG.spoolDir, 'dead'),
};

async function ensureDirs() {
  for (const d of Object.values(DIRS)) await fsp.mkdir(d, { recursive: true });
}

// 图片对象的落盘名：前 8 个字符仍是时间戳（uploadOne 靠它推 YYYY/MM/DD 分区），
// 后面带完整 64 位 sha —— 对象 key 因此可以只凭文件名重建，实现内容寻址去重。
const IMG_SPOOL_RE = /^(\d{8})_([^_]+)_img_([0-9a-f]{64})\.([a-z0-9]{1,8})$/;

const MIME_BY_EXT = { png: 'image/png', jpg: 'image/jpeg', gif: 'image/gif', webp: 'image/webp', bmp: 'image/bmp', tif: 'image/tiff', tiff: 'image/tiff', avif: 'image/avif', heic: 'image/heic', heif: 'image/heif' };
const EXT_BY_MIME = { 'image/png': 'png', 'image/jpeg': 'jpg', 'image/gif': 'gif', 'image/webp': 'webp', 'image/bmp': 'bmp', 'image/tiff': 'tif', 'image/avif': 'avif', 'image/heic': 'heic', 'image/heif': 'heif' };

function isSpoolObject(name) {
  return name.endsWith('.json.gz') || IMG_SPOOL_RE.test(name);
}

// 聚合只吃文本记录：图片必须保持内容寻址的独立对象（记录里引用了 images/ 的 key，
// 塞进容器里就没法按 key 直接 GET 原图了）
const isRecordName = (name) => name.endsWith('.json.gz');

/** spool 文件名 → 桶内 key。文本记录保持 v1 的布局不变，图片走 images/ 内容寻址。 */
function keyForSpoolName(name) {
  const img = IMG_SPOOL_RE.exec(name);
  const date = name.slice(0, 8);
  const ymd = `${date.slice(0, 4)}/${date.slice(4, 6)}/${date.slice(6, 8)}`;
  if (img) return `${CFG.bucket.prefix}images/${ymd}/${img[3].slice(0, 2)}/${img[3]}.${img[4]}`;
  return `${CFG.bucket.prefix}${ymd}/${name}`;
}

function contentTypeForSpoolName(name) {
  const img = IMG_SPOOL_RE.exec(name);
  if (!img) return 'application/gzip';
  return MIME_BY_EXT[img[4]] || 'application/octet-stream';
}

/** 原子落盘（tmp → rename），compress=true 时 gzip。图片和文本记录共用这一条通路。 */
async function spoolWriteBytes(name, data, { compress = false } = {}) {
  let payload = data;
  if (compress) payload = await gzipAsync(Buffer.from(data), { level: 6 });
  const tmpFile = path.join(DIRS.tmp, `${crypto.randomUUID()}.${process.pid}.tmp`);
  const finalFile = path.join(DIRS.pending, name);
  try {
    await fsp.writeFile(tmpFile, payload);
    await fsp.rename(tmpFile, finalFile);
    STATS.spoolWrites++;
    wakeUploader();
    return { name, bytes: payload.length };
  } catch (err) {
    STATS.spoolWriteErrors++;
    log('error', 'spool_write_failed', { err: err.message, file: name });
    await fsp.rm(tmpFile, { force: true }).catch(() => {});
    return null;
  }
}

function recordSpoolName(record) {
  return `${fmtTs(new Date(record.ts))}_${safeId(CFG.hostname)}_${record.request_id}.json.gz`;
}

async function spoolWrite(record) {
  return spoolWriteBytes(recordSpoolName(record), Buffer.from(JSON.stringify(record)), { compress: true });
}

// ---------------------------------------------------------------------------
// S3 兼容桶上传（AWS SigV4，自实现，无依赖）
// ---------------------------------------------------------------------------

function uriEncodeSegment(s) {
  return encodeURIComponent(s).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());
}

function s3Target(key) {
  const ep = new URL(CFG.bucket.endpoint);
  const encKey = key.split('/').map(uriEncodeSegment).join('/');
  // endpoint 已经写成 <bucket>.cos.<region>.myqcloud.com 时不要再拼一次桶名
  const bucketInHost = ep.host.split('.')[0] === CFG.bucket.name;
  let hostname;
  let pathname;
  if (CFG.bucket.pathStyle) {
    hostname = ep.host;
    pathname = `/${CFG.bucket.name}/${encKey}`;
  } else {
    hostname = bucketInHost ? ep.host : `${CFG.bucket.name}.${ep.host}`;
    pathname = `/${encKey}`;
  }
  return {
    url: `${ep.protocol}//${hostname}${pathname}`,
    hostname,
    canonicalUri: pathname,
  };
}

// 显示用：真正会拨的「桶内目录」，endpoint 里已经含桶名时不会重复显示
const bucketLabel = () => s3Target(`${CFG.bucket.prefix}_x.json.gz`).url.replace(/\/_x\.json\.gz$/, '/');

async function s3Request(method, { key, body, contentType, expect }) {
  const { endpoint, region, accessKey, secretKey, sessionToken } = CFG.bucket;
  const target = s3Target(key);
  const now = new Date();
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
  const dateStamp = amzDate.slice(0, 8);
  const payloadHash = body ? sha256hex(body) : sha256hex(Buffer.alloc(0));

  const headers = {
    host: target.hostname,
    'content-type': contentType || 'application/octet-stream',
    'x-amz-content-sha256': payloadHash,
    'x-amz-date': amzDate,
  };
  if (sessionToken) headers['x-amz-security-token'] = sessionToken;

  const signedHeaderNames = Object.keys(headers).sort();
  const canonicalHeaders = signedHeaderNames.map((h) => `${h}:${String(headers[h]).trim()}\n`).join('');
  const signedHeaders = signedHeaderNames.join(';');
  const canonicalRequest = [method, target.canonicalUri, '', canonicalHeaders, signedHeaders, payloadHash].join('\n');
  const credentialScope = `${dateStamp}/${region}/s3/aws4_request`;
  const stringToSign = ['AWS4-HMAC-SHA256', amzDate, credentialScope, crypto.createHash('sha256').update(canonicalRequest).digest('hex')].join('\n');

  const kDate = crypto.createHmac('sha256', 'AWS4' + secretKey).update(dateStamp).digest();
  const kRegion = crypto.createHmac('sha256', kDate).update(region).digest();
  const kService = crypto.createHmac('sha256', kRegion).update('s3').digest();
  const kSigning = crypto.createHmac('sha256', kService).update('aws4_request').digest();
  const signature = crypto.createHmac('sha256', kSigning).update(stringToSign).digest('hex');

  headers.authorization = `AWS4-HMAC-SHA256 Credential=${accessKey}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;

  const res = await fetch(target.url, {
    method,
    headers,
    body: method === 'GET' || method === 'HEAD' || method === 'DELETE' ? undefined : body,
    signal: AbortSignal.timeout(CFG.uploadTimeoutMs),
  }).catch((err) => {
    throw Object.assign(new Error(`upload_network_error ${target.hostname}: ${err.message}`), { retryable: true });
  });

  if (!res.ok) {
    const text = await res.text().catch(() => '');
    const retryable = res.status >= 500 || res.status === 429 || /RequestTimeout|SlowDown/i.test(text);
    throw Object.assign(new Error(`s3_${res.status} ${method} ${target.url}: ${text.slice(0, 400)}`), { retryable, status: res.status });
  }
  if (expect && res.status !== expect) throw Object.assign(new Error(`unexpected_status: ${res.status}`), { retryable: true });
  return res;
}

/** 跨进程/跨机器去重用（ARCHIVER_IMAGE_DEDUP=head）：PUT 前先 HEAD 一次。
 *  默认不开 —— 冷图会白付一倍请求。 */
async function s3Exists(key) {
  try {
    await s3Request('HEAD', { key });
    return true;
  } catch (err) {
    if (err.status === 404 || err.status === 403) return false;
    throw err;
  }
}

// ---------------------------------------------------------------------------
// 上传循环
// ---------------------------------------------------------------------------

const inFlight = new Set();
const retryState = new Map(); // name -> {attempts, nextAt}
let uploaderWake = null;

function wakeUploader() {
  if (uploaderWake) {
    const w = uploaderWake;
    uploaderWake = null;
    w();
  }
}

async function uploadLoop() {
  while (true) {
    try {
      if (bucketConfigured && !CFG.dryRun) await drainSpoolOnce();
      await pruneSpool();
    } catch (err) {
      log('error', 'upload_loop_error', { err: err.message });
    }
    await new Promise((resolve) => {
      uploaderWake = resolve;
      setTimeout(resolve, CFG.flushIntervalMs);
    });
  }
}

async function drainSpoolOnce() {
  if (CFG.batchMode !== 'off') return drainSpoolBatched();
  return drainSpoolPlain();
}

/** 逐个 PUT（v1.2 及之前的行为，ARCHIVER_BATCH_MODE=off 时就是这条路，图片也永远走这条路） */
async function drainSpoolPlain() {
  let names;
  try {
    names = (await fsp.readdir(DIRS.pending)).filter(isSpoolObject);
    // 图片排在文本记录前面：记录里引用了 images/ 的 key，先传图可以让「记录已入库、图还在重试」
    // 的窗口最短（反过来就是引用了一个尚不存在的对象）
    names.sort((a, b) => (IMG_SPOOL_RE.test(a) ? 0 : 1) - (IMG_SPOOL_RE.test(b) ? 0 : 1) || (a < b ? -1 : a > b ? 1 : 0));
  } catch {
    return;
  }
  const now = Date.now();
  for (const name of names) {
    if (inFlight.size >= CFG.uploadConcurrency) break;
    if (inFlight.has(name)) continue;
    const st = retryState.get(name);
    if (st && st.nextAt > now) continue;
    launchUpload(name);
  }
}

function launchUpload(name) {
  if (inFlight.size >= CFG.uploadConcurrency || inFlight.has(name)) return false;
  inFlight.add(name);
  uploadOne(name)
    .catch(() => {})
    .finally(() => inFlight.delete(name));
  return true;
}

async function uploadOne(name) {
  const file = path.join(DIRS.pending, name);
  let body;
  try {
    body = await fsp.readFile(file);
  } catch (err) {
    if (err.code === 'ENOENT') retryState.delete(name);
    return;
  }
  const key = keyForSpoolName(name);
  try {
    await s3Request('PUT', { key, body, contentType: contentTypeForSpoolName(name) });
    await fsp.unlink(file);
    retryState.delete(name);
    // 同一个桶，一个传成功说明链路恢复，其它积压文件不必再等退避
    for (const st of retryState.values()) st.nextAt = 0;
    STATS.uploads++;
    STATS.uploadsBytes += body.length;
    STATS.lastUploadOkAt = new Date().toISOString();
    log('info', 'uploaded', { key, bytes: body.length });
  } catch (err) {
    STATS.uploadErrors++;
    STATS.lastUploadError = `${new Date().toISOString()} ${name}: ${err.message}`;
    const st = retryState.get(name) || { attempts: 0, nextAt: 0 };
    st.attempts++;
    const backoff = Math.min(10 * 60 * 1000, 1000 * 2 ** Math.min(st.attempts, 5));
    st.nextAt = Date.now() + backoff;
    retryState.set(name, st);
    if (!err.retryable && err.status && err.status < 500 && st.attempts > 10) {
      await fsp.rename(file, path.join(DIRS.dead, name)).catch(() => {});
      retryState.delete(name);
      log('error', 'upload_moved_to_dead', { name, err: err.message, attempts: st.attempts });
    } else {
      log('warn', 'upload_retry', { name, attempts: st.attempts, err: err.message, retry_in_ms: backoff });
    }
  }
}

// ---------------------------------------------------------------------------
// 上传聚合（ARCHIVER_BATCH_MODE=session|window）
//
// 为什么需要：agent 类客户端每一轮都把整段历史重发一遍，一次对话 = 几十条记录，
// 每条一个对象 → PUT 次数按轮数线性涨、字节按轮数平方涨。文本记录的桶请求费就是按
// PUT 次数算的，所以把「同一次会话的若干条记录」在上游侧打成一个 JSONL 容器再 PUT。
//
// 关键取舍：
//  - 请求路径一行代码都没变，记录仍然逐条落到 pending/（tmp→rename 原子写）。
//    聚合只发生在上传侧 ⇒ 归档器崩溃/重启/桶挂掉都不会因为「还没凑满一容器」而丢数据，
//    最坏后果只是晚一点上传（晚的时间 = ARCHIVER_BATCH_MAX_AGE_MS）。
//  - 容器是「原始 JSON 每条一行 + 整体再 gzip」的单个 gzip 流（不是多个 gzip 拼接）：
//    一个 deflate 窗口能吃掉重复出现的历史，所以聚合不只省 PUT 次数，也省存储字节。
//  - 容器名对同一组成员是确定的（成员文件名排序后取 sha256 前 16 位）⇒ PUT 成功但没来得及
//    删本地文件的窗口里，重试会 PUT 出逐字节相同的对象覆盖自己，不会积累重复。
//  - 图片永远不进容器（记录里引用了 images/ 的 key，必须保持能按 key 直接 GET）。
// ---------------------------------------------------------------------------

const BATCH_PLAN_MIN_MS = 250; // 每次 spool 写入都会唤醒循环，规划不需要那么频繁
const NL = Buffer.from('\n');

const batchMeta = new BoundedMap(20000, 10 * 60 * 1000); // 文件名 -> {session,user,ts}（文件写完就不再变，可以放心缓存）
const batchInFlight = new Set(); // 正在传的容器 groupKey（一个容器占一个 uploadConcurrency 名额，不是按成员数占）
const busyMembers = new Set(); // 已被某个在途容器圈走的成员文件名
const batchPlanInfo = { at: 0, scanned: 0, groups: 0, oldestTs: 0 };
let lastBatchPlanAt = 0;
let batchBuildTail = Promise.resolve();

/** 文件名前缀 20260912T114552Z → UTC 毫秒。V8 不认这种 ISO basic 格式，必须手工拆。 */
function tsFromName(name) {
  const m = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z/.exec(name);
  if (!m) return 0;
  return Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]), Number(m[4]), Number(m[5]), Number(m[6]));
}

/** 分组键：session_id 优先，其次 user_id；两者都没有的记录单独成组（它凑不到别人，等它没意义）。 */
function batchGroupKey(meta) {
  if (CFG.batchMode === 'window') return 'window';
  if (meta.session) return 's:' + meta.session;
  if (meta.user !== null && meta.user !== undefined) return 'u:' + meta.user;
  return 'one:' + meta.name;
}

/** 读一条 pending 记录换出分组所需的几个字段。null=这轮读不到；{corrupt}=解析不了，单独传。 */
async function readRecordMeta(name) {
  const hit = batchMeta.get(name);
  if (hit) return hit;
  const ts = tsFromName(name) || Date.now();
  let buf;
  try {
    buf = await fsp.readFile(path.join(DIRS.pending, name));
  } catch (err) {
    if (err.code === 'ENOENT') batchMeta.delete(name);
    return null;
  }
  let rec;
  try {
    rec = JSON.parse((await gunzipAsync(buf)).toString('utf8'));
  } catch {
    return { corrupt: true, name, ts };
  }
  const m = {
    name,
    ts: (typeof rec.ts === 'string' ? Date.parse(rec.ts) || ts : ts),
    session: rec.session_id || null,
    user: rec.user_id === undefined ? null : rec.user_id,
  };
  batchMeta.set(name, m);
  return m;
}

/** 成员原始字节累加超过 batchMaxBytes 就在下一条前切断（剩下的下一轮再传），至少留一条。 */
async function buildContainer(names) {
  const parts = [];
  const used = [];
  let raw = 0;
  for (const name of names) {
    let line;
    try {
      line = await gunzipAsync(await fsp.readFile(path.join(DIRS.pending, name)));
    } catch (err) {
      if (err.code === 'ENOENT') continue; // 已被别的路径传走/清掉
      throw err;
    }
    const bytes = line.length + 1;
    if (parts.length && raw + bytes > CFG.batchMaxBytes) break;
    parts.push(Buffer.concat([line, NL]));
    used.push(name);
    raw += bytes;
    if (used.length >= CFG.batchMaxRecords) break;
  }
  if (!used.length) return null;
  return { body: await gzipAsync(Buffer.concat(parts), { level: CFG.batchGzipLevel }), rawBytes: raw, names: used };
}

// 容器构建串行化：PUT 可以并发，但同时解压/再压缩 N 条记录的内存峰值不该跟着并发数涨
function withBatchBuildLock(fn) {
  const run = batchBuildTail.then(fn, fn);
  batchBuildTail = run.then(
    () => {},
    () => {},
  );
  return run;
}

function batchObjectName(oldestTs, memberNames) {
  const digest = sha256hex(Buffer.from([...memberNames].sort().join('\n'))).slice(0, 16);
  return `${fmtTs(new Date(oldestTs))}_${safeId(CFG.hostname)}_b${digest}.jsonl.gz`;
}

// 与文本记录同一套日期分区约定（前 8 字符是 UTC 日期），只是换个目录，方便单独配生命周期规则
function batchObjectKey(objectName) {
  const d = objectName.slice(0, 8);
  return `${CFG.bucket.prefix}batches/${d.slice(0, 4)}/${d.slice(4, 6)}/${d.slice(6, 8)}/${objectName}`;
}

async function removeMember(name) {
  batchMeta.delete(name);
  await fsp.unlink(path.join(DIRS.pending, name)).catch((err) => {
    if (err.code !== 'ENOENT') log('warn', 'batch_member_unlink_failed', { name, err: err.message });
  });
}

async function flushBatch(g) {
  let built = null;
  let buildErr = null;
  try {
    built = await withBatchBuildLock(() => buildContainer(g.names));
  } catch (err) {
    buildErr = err;
  }
  if (buildErr) {
    // 读本地文件本身失败（IO/权限）：不算上传失败，不给这组加退避，下一轮自然重来
    log('warn', 'batch_build_failed', { group: g.key, records: g.names.length, err: buildErr.message });
    return;
  }
  if (!built) return; // 成员都在这一轮之间被传走或清掉了
  const key = batchObjectKey(batchObjectName(g.oldestTs, built.names));
  try {
    await s3Request('PUT', { key, body: built.body, contentType: 'application/gzip' });
    for (const n of built.names) await removeMember(n);
    retryState.delete(g.key);
    // 同一个桶，一个容器传成功说明链路恢复，其它积压不必再等退避
    for (const st of retryState.values()) st.nextAt = 0;
    STATS.uploads++;
    STATS.uploadsBytes += built.body.length;
    STATS.batchContainers++;
    STATS.batchRecords += built.names.length;
    STATS.lastUploadOkAt = new Date().toISOString();
    log('info', 'batch_uploaded', { key, records: built.names.length, raw_bytes: built.rawBytes, bytes: built.body.length });
  } catch (err) {
    STATS.uploadErrors++;
    STATS.lastUploadError = `${new Date().toISOString()} ${g.key}: ${err.message}`;
    const st = retryState.get(g.key) || { attempts: 0, nextAt: 0 };
    st.attempts++;
    const backoff = Math.min(10 * 60 * 1000, 1000 * 2 ** Math.min(st.attempts, 5));
    st.nextAt = Date.now() + backoff;
    retryState.set(g.key, st); // 退避记在组上：成员这一轮可能就变了，记在文件上会一直白等
    if (!err.retryable && err.status && err.status < 500 && st.attempts > 10) {
      for (const n of built.names) {
        await fsp.rename(path.join(DIRS.pending, n), path.join(DIRS.dead, n)).catch(() => {});
        batchMeta.delete(n);
      }
      retryState.delete(g.key);
      log('error', 'upload_moved_to_dead', { group: g.key, records: built.names.length, err: err.message, attempts: st.attempts });
    } else {
      log('warn', 'upload_retry', { group: g.key, records: built.names.length, attempts: st.attempts, err: err.message, retry_in_ms: backoff });
    }
  }
}

function launchBatch(g) {
  // 一个容器只占一个并发名额（占成员数的话，一个 100 条的容器会把图片和其它会话全堵死）
  inFlight.add('B:' + g.key);
  batchInFlight.add(g.key);
  for (const n of g.names) busyMembers.add(n);
  flushBatch(g)
    .catch(() => {})
    .finally(() => {
      inFlight.delete('B:' + g.key);
      batchInFlight.delete(g.key);
      for (const n of g.names) busyMembers.delete(n);
    });
}

async function drainSpoolBatched() {
  const now = Date.now();
  if (now - lastBatchPlanAt < BATCH_PLAN_MIN_MS) return;
  lastBatchPlanAt = now;
  let all;
  try {
    all = await fsp.readdir(DIRS.pending);
  } catch {
    return;
  }
  // 图片仍逐个 PUT，并且排在前面（记录引用了图的 key，先传图让悬空引用窗口最短）
  for (const n of all.filter((x) => IMG_SPOOL_RE.test(x)).sort()) {
    if (inFlight.size >= CFG.uploadConcurrency) break;
    const st = retryState.get(n);
    if (st && st.nextAt > now) continue;
    launchUpload(n);
  }
  const groups = new Map();
  let scanned = 0;
  let oldestTs = 0;
  for (const name of all.filter(isRecordName).sort()) {
    if (scanned >= CFG.batchScanLimit) break; // 深积压时退化成「按窗口聚合」
    if (inFlight.has(name) || busyMembers.has(name)) continue; // 已在途（逐个传 或 已被某个容器圈走）
    scanned++;
    const meta = await readRecordMeta(name);
    if (!meta) continue;
    if (!oldestTs || meta.ts < oldestTs) oldestTs = meta.ts;
    if (meta.corrupt) {
      launchUpload(name);
      continue;
    }
    const key = batchGroupKey(meta);
    const st = retryState.get(key);
    if (st && st.nextAt > now) continue;
    let g = groups.get(key);
    if (!g) groups.set(key, (g = { key, items: [], oldestTs: meta.ts }));
    g.items.push(meta);
    if (meta.ts < g.oldestTs) g.oldestTs = meta.ts;
  }
  batchPlanInfo.at = now;
  batchPlanInfo.scanned = scanned;
  batchPlanInfo.groups = groups.size;
  batchPlanInfo.oldestTs = oldestTs;
  for (const g of groups.values()) {
    if (inFlight.size >= CFG.uploadConcurrency) break;
    if (batchInFlight.has(g.key)) continue;
    // 凑满条数就走；否则最多等 max_age_ms；谁都不认识的记录不等（它凑不到别人）
    const ready = g.key.startsWith('one:') || CFG.batchMaxAgeMs === 0 || g.items.length >= CFG.batchMaxRecords || now - g.oldestTs >= CFG.batchMaxAgeMs;
    if (!ready) continue;
    // 文件名里的时间戳只有秒级精度，同一秒里的两轮会按 UUID 乱序 → 容器内按记录自己的 ts 排成时间序
    g.items.sort((a, b) => a.ts - b.ts || (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
    g.names = g.items.map((m) => m.name);
    launchBatch(g);
  }
}

async function pruneSpool() {
  let names;
  try {
    names = (await fsp.readdir(DIRS.pending)).sort();
  } catch {
    return;
  }
  let total = 0;
  const sizes = [];
  for (const n of names) {
    try {
      const st = await fsp.stat(path.join(DIRS.pending, n));
      total += st.size;
      sizes.push({ n, size: st.size });
    } catch {
      /* ignore */
    }
  }
  if (total <= CFG.maxSpoolBytes) return;
  for (const { n, size } of sizes) {
    await fsp.rm(path.join(DIRS.pending, n), { force: true }).catch(() => {});
    STATS.prunedFiles++;
    total -= size;
    log('error', 'spool_pruned', { file: n, bytes: size, remaining_bytes: total });
    if (total <= CFG.maxSpoolBytes * 0.9) break;
  }
}

// 归档（解析+序列化+gzip）阶段的并发限制：积压时请求仍在内存预算内，超预算自动降级为元数据
const buildQueue = { max: CFG.archiveConcurrency, running: 0, waiters: [] };
function acquireBuild() {
  return new Promise((resolve) => {
    if (buildQueue.running < buildQueue.max) {
      buildQueue.running++;
      resolve();
    } else buildQueue.waiters.push(resolve);
  });
}
function releaseBuild() {
  const next = buildQueue.waiters.shift();
  if (next) next();
  else buildQueue.running--;
}

// ---------------------------------------------------------------------------
// tee 反向代理
// ---------------------------------------------------------------------------

let upstreamUrl = new URL(CFG.upstream || 'http://127.0.0.1:3000');
const setUpstream = (url) => {
  CFG.upstream = url;
  upstreamUrl = new URL(url);
};
const upstreamAgent = new http.Agent({
  keepAlive: true,
  maxSockets: 4096,
  maxFreeSockets: 256,
  timeout: 0,
  keepAliveMsecs: 30000,
});

function copyHeaders(raw) {
  const out = {};
  for (const [k, v] of Object.entries(raw)) {
    if (HOP_BY_HOP.has(k.toLowerCase())) continue;
    out[k] = v;
  }
  return out;
}

const server = http.createServer((req, res) => {
  STATS.proxied++;
  STATS.inFlightProxied++;
  res.on('close', () => STATS.inFlightProxied--);
  const pathname = (req.url || '/').split('?')[0];

  // 本地运维端点，不转发给 sub2api
  if (pathname.startsWith('/__archiver/')) {
    STATS.proxied--;
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ ok: true, version: VERSION, hostname: CFG.hostname, upstream: CFG.upstream || '(自动探测)', listen: `${CFG.listenHost}:${CFG.listenPort}`, bucket: bucketConfigured ? bucketLabel() : 'disabled', stats: snapshotStats() }));
    return;
  }

  const shouldCapture = CFG.capturePaths.test(pathname) && !CFG.skipPaths.test(pathname);
  const cap = shouldCapture ? new Capture(req) : null;

  const headers = copyHeaders(req.headers);
  headers.host = req.headers.host || upstreamUrl.host;
  const xff = headers['x-forwarded-for'] ? `${headers['x-forwarded-for']}, ${req.socket.remoteAddress}` : req.socket.remoteAddress;
  if (xff) headers['x-forwarded-for'] = xff;
  if (!headers['x-forwarded-proto']) headers['x-forwarded-proto'] = 'https';
  delete headers['x-forwarded-port'];
  // 身份关联的确定性兜底：客户端没带 X-Request-ID 时注入我们自己的 request_id。
  // sub2api 的 middleware/request_logger.go 会把它原样打成每行的 request_id，而 x-request-id
  // 不在 gateway_service.go 的 allowedHeaders 里 → 不会透传给上游（OpenAI 平台账号那条列表含
  // X-Request-ID，会带过去一个随机 UUID，无害）。'off' 时转发头与 v1.1.2 逐字节相同。
  if (CFG.requestIdInject === 'only_if_absent' && cap && !headers['x-request-id']) {
    headers['x-request-id'] = cap.id;
    cap.injectedRequestId = true;
  }

  let upstreamReq;
  let upResRef = null;
  try {
    upstreamReq = http.request(
      {
        host: upstreamUrl.hostname,
        port: Number(upstreamUrl.port || 80),
        method: req.method,
        path: req.url,
        headers,
        agent: upstreamAgent,
      },
      (upRes) => {
        if (cap) {
          cap.status = upRes.statusCode;
          cap.resHeaders = upRes.headers;
          const ct = String(upRes.headers['content-type'] || '');
          if (ct.includes('text/event-stream')) cap.enableSse();
        }
        try {
          res.writeHead(upRes.statusCode, upRes.headers);
        } catch {
          /* 客户端已断开 */
        }
        upResRef = upRes;
        upRes.on('data', (chunk) => {
          cap?.teeResponse(chunk);
          if (!res.write(chunk)) upRes.pause();
        });
        upRes.on('end', () => res.end());
        upRes.on('error', () => res.destroy());
        res.on('drain', () => upRes.resume());
      },
    );
  } catch (err) {
    finish(req, res, cap, { method: req.method, path: pathname, error: err.message });
    res.statusCode = 502;
    res.end('{"error":"upstream_connect_failed"}');
    return;
  }

  req.on('data', (chunk) => {
    cap?.teeRequest(chunk);
    if (upstreamReq.writable && !upstreamReq.write(chunk)) req.pause();
  });
  req.on('end', () => {
    if (upstreamReq.writable) upstreamReq.end();
  });
  req.on('aborted', () => {
    if (cap) cap.incomplete = true;
    upstreamReq.destroy();
  });
  upstreamReq.on('drain', () => req.resume());
  upstreamReq.on('error', (err) => {
    if (cap) {
      cap.error = err.message;
      cap.status = cap.status || 502;
      cap.resHeaders = cap.resHeaders || {};
    }
    if (!res.headersSent) {
      res.statusCode = 502;
      res.setHeader('content-type', 'application/json');
      res.end('{"error":{"type":"bad_gateway","message":"archiver upstream error"}}');
    } else res.destroy();
    finish(req, res, cap, { method: req.method, path: pathname });
  });
  res.on('close', () => {
    // 客户端提前断开：回复不完整，标记后仍然归档已抓到的部分
    if (!res.writableEnded) {
      if (cap) cap.incomplete = true;
      upResRef?.destroy();
      if (upstreamReq.writable) upstreamReq.destroy();
    }
    finish(req, res, cap, { method: req.method, path: pathname });
  });
});

function finish(req, res, cap, base) {
  if (!cap || cap.done) return;
  cap.done = true;
  cap.tEnd = Date.now();
  const ctx = {
    method: base.method || req.method,
    path: base.path || req.url,
    httpVersion: req.httpVersion,
    reqHeaders: req.headers,
    resHeaders: cap.resHeaders || {},
    status: cap.status ?? res.statusCode ?? 0,
    reqBodyBytes: cap.reqBytes,
    resBodyBytes: cap.resBytes,
    error: base.error,
  };
  const c = cap;
  let record = null;
  acquireBuild()
    .then(() => c.build(ctx))
    .then((r) => {
      record = r;
      c.dispose(); // 缓冲已并入 record，立刻归还内存预算
      releaseBuild();
      return spoolWrite(r);
    })
    .catch((err) => {
      releaseBuild();
      c.dispose();
      throw err;
    })
    .then((r) => {
      if (!r || !record) return;
      STATS.captured++;
      log('info', 'archived', {
        id: record.request_id,
        path: record.request.path,
        status: record.response.status,
        stream: record.response.is_stream,
        model: record.summary?.model || '-',
        user: record.user_id ?? '-',
        sess: record.session_id ? String(record.session_id).slice(0, 12) : '-',
        imgs: record.images?.count || undefined,
        req_b: record.request.body_bytes,
        res_b: record.response.body_bytes,
        tools: record.reply?.tool_call_count ?? 0,
        dur_ms: record.duration_ms,
        file: r.name,
      });
    })
    .catch((err) => log('error', 'archive_failed', { err: err.message, stack: err.stack?.slice(0, 300) }));
}

// WebSocket / HTTP upgrade（Codex 的 /v1/responses WS 等）用原始 TCP 隧道转发，尽力抓取文本帧
server.on('upgrade', (req, clientSocket, head) => {
  STATS.proxied++;
  const pathname = (req.url || '/').split('?')[0];
  const shouldCapture = CFG.capturePaths.test(pathname) && !CFG.skipPaths.test(pathname);
  const headers = copyHeaders(req.headers);
  headers.host = req.headers.host || upstreamUrl.host;
  headers.connection = 'Upgrade';
  headers.upgrade = req.headers.upgrade || 'websocket';

  // WS 是裸管道，拿不到上游的 101 响应头，所以关联只能靠请求头 + 注入的 id
  const wsCapId = shouldCapture ? crypto.randomUUID() : null;
  let wsInjected = false;
  if (shouldCapture && CFG.requestIdInject === 'only_if_absent' && !headers['x-request-id']) {
    headers['x-request-id'] = wsCapId;
    wsInjected = true;
  }

  const target = net.connect(Number(upstreamUrl.port || 80), upstreamUrl.hostname, () => {
    const lines = [`${req.method} ${req.url} HTTP/${req.httpVersion}`];
    for (const [k, v] of Object.entries(headers)) for (const one of Array.isArray(v) ? v : [v]) lines.push(`${k}: ${one}`);
    target.write(lines.join('\r\n') + '\r\n\r\n');
    if (head?.length) target.write(head);
    clientSocket.pipe(target);
    target.pipe(clientSocket);
    target.setTimeout(0);
    clientSocket.setTimeout(0);
  });
  target.on('error', () => clientSocket.destroy());
  clientSocket.on('error', () => target.destroy());
  const close = () => {
    target.destroy();
    clientSocket.destroy();
  };
  clientSocket.on('close', close);
  target.on('close', close);

  if (shouldCapture) {
    const frames = [];
    let len = 0;
    const tee = (chunk) => {
      if (len < 4 * 1024 * 1024) {
        frames.push(chunk.subarray(0, 4096).toString('latin1'));
        len += chunk.length;
      }
    };
    clientSocket.on('data', tee);
    target.on('data', tee);
    const t0 = Date.now();
    const done = () => {
      clientSocket.removeListener('close', done);
      target.removeListener('close', done);
      spoolWrite({
        schema_version: 1,
        archived_by: 'sub2api-archiver',
        archiver_version: VERSION,
        host: CFG.hostname,
        request_id: crypto.randomUUID(),
        ts: new Date(t0).toISOString(),
        ts_end: new Date().toISOString(),
        duration_ms: Date.now() - t0,
        client_ip: req.headers['x-real-ip'] || req.socket.remoteAddress,
        api_key_label: apiKeyLabel(req.headers),
        upgrade: true,
        request: { method: req.method, path: pathname, headers: filterHeaders(req.headers), ws_frames_preview: frames.slice(0, 200).join('\n'), frame_bytes: len, truncated: frames.length >= 200 || len > 4 * 1024 * 1024 },
      }).catch(() => {});
    };
    clientSocket.on('close', done);
    target.on('close', done);
  }
});

server.keepAliveTimeout = 75000;
server.headersTimeout = 0;
server.requestTimeout = 0;

// ---------------------------------------------------------------------------
// 入口
// ---------------------------------------------------------------------------

function printConfig() {
  const masked = { ...CFG, bucket: { ...CFG.bucket, accessKey: CFG.bucket.accessKey ? CFG.bucket.accessKey.slice(0, 6) + '…' : '(unset)', secretKey: CFG.bucket.secretKey ? '****' : '(unset)' } };
  delete masked.capturePaths;
  delete masked.skipPaths;
  // 直接看一眼真正会拨的对象地址（endpoint/name/prefix/path_style 任一处写错都能看出来）
  masked._object_url = bucketConfigured ? s3Target(`${CFG.bucket.prefix}SAMPLE.json.gz`).url : '(桶未配置，只落本地 spool)';
  console.log(JSON.stringify(masked, null, 2));
}

async function verifyBucket() {
  if (!bucketConfigured) {
    console.error('桶未配置完整：需要 ARCHIVER_BUCKET_ENDPOINT / NAME / ACCESS_KEY / SECRET_KEY');
    process.exit(2);
  }
  const key = `${CFG.bucket.prefix}_healthcheck/${fmtTs()}_${safeId(CFG.hostname)}.json.gz`;
  const payload = await gzipAsync(Buffer.from(JSON.stringify({ ok: true, host: CFG.hostname, ts: new Date().toISOString() })));
  await s3Request('PUT', { key, body: payload, contentType: 'application/gzip' });
  const res = await s3Request('GET', { key });
  const buf = Buffer.from(await res.arrayBuffer());
  const back = JSON.parse((await gunzipAsync(buf)).toString('utf8'));
  await s3Request('DELETE', { key });
  console.log(`OK 桶读写通过: ${key}`);
  console.log(`   读回内容: ${JSON.stringify(back)}`);
}

/** 把桶里的容器（或单条记录）还原成「一行一条 JSON」打到 stdout，不依赖 zcat/jq。
 *  文件以 - 结尾或就是 '-' 时从标准输入读，所以 `curl <对象URL> | archiver.mjs --unwrap -` 也通。 */
async function unwrapFile(file) {
  if (!file) {
    console.error('用法: archiver.mjs --unwrap <容器.jsonl.gz | 记录.json.gz | ->');
    process.exitCode = 2;
    return;
  }
  let buf;
  try {
    // stdin 走同步读：promise 版不接受 fd 0，而这是个命令行工具，阻塞正是我们要的
    buf = file === '-' ? fs.readFileSync(0) : await fsp.readFile(file);
  } catch (err) {
    console.error(`读不到 ${file}: ${err.message}`);
    process.exitCode = 1;
    return;
  }
  if (buf.slice(0, 2).toString('hex') === '1f8b') buf = await gunzipAsync(buf);
  const lines = buf.toString('utf8').split('\n').filter((l) => l.trim());
  for (const l of lines) console.log(l);
  console.error(`# ${lines.length} 条记录`);
}

function stats() {
  let files = 0;
  let bytes = 0;
  let imgFiles = 0;
  try {
    for (const n of fs.readdirSync(DIRS.pending)) {
      files++;
      if (IMG_SPOOL_RE.test(n)) imgFiles++;
      bytes += fs.statSync(path.join(DIRS.pending, n)).size;
    }
  } catch {
    /* 目录还不存在 */
  }
  console.log(
    JSON.stringify(
      {
        uptime_s: Math.round((Date.now() - STATS.startedAt) / 1000),
        ...STATS,
        spool_files: files,
        spool_records: files - imgFiles,
        spool_images: imgFiles,
        spool_bytes: bytes,
        budget_used: budget.used,
        identity: identity.status(),
        images: imageStats(),
        batch: batchStats(),
        bucket: bucketConfigured ? bucketLabel() : '(未配置：仅本地 spool)',
      },
      null,
      2,
    ),
  );
}

// 上游自动探测：没显式配 ARCHIVER_UPSTREAM_URL 时，逐个候选端口打 /health，
// 选第一个应答 2xx/3xx 的；都没应答但有 TCP 监听的退而求其次；全都没有就用第一个（只告警，不拒绝启动，
// 否则 sub2api 重启窗口里 archiver 自己会起不来）。
function probeHost(host, port, timeoutMs = 1200) {
  return new Promise((resolve) => {
    const finish = (val) => {
      clearTimeout(timer);
      req.destroy();
      resolve(val);
    };
    const timer = setTimeout(() => resolve(null), timeoutMs);
    const req = http.get({ host, port, path: '/health', timeout: timeoutMs }, (res) => {
      res.resume();
      finish(res.statusCode || 0);
    });
    req.on('error', () => finish(-1));
    req.on('timeout', () => finish(null));
  });
}

function splitHostPort(hostport, defaultPort = 80) {
  const idx = hostport.lastIndexOf(':');
  if (idx <= 0) return [hostport, defaultPort];
  const port = Number(hostport.slice(idx + 1));
  return Number.isFinite(port) && port > 0 ? [hostport.slice(0, idx), port] : [hostport, defaultPort];
}

async function detectUpstream() {
  const ours = String(CFG.listenPort);
  const candidates = CFG.upstreamCandidates
    .split(/[,\s]+/)
    .map((s) => s.trim().replace(/^https?:\/\//, '').replace(/\/.*$/, ''))
    .filter((s) => s && s.split(':').pop() !== ours);
  let listening = null;
  for (const hostport of candidates) {
    const [host, port] = splitHostPort(hostport);
    const status = await probeHost(host, port);
    if (status && status >= 200 && status < 400) {
      log('info', 'upstream_autodetected', { hostport, health_status: status });
      setUpstream(`http://${host}:${port}`);
      return;
    }
    if (status && status > 0 && !listening) listening = `${host}:${port}`;
  }
  const chosen = listening || candidates[0] || '127.0.0.1:3000';
  const [host, port] = splitHostPort(chosen);
  log('warn', 'upstream_autodetect_unconfirmed', { hostport: chosen, hint: '候选端口没有应答 /health，仍按该地址启动；确认 sub2api 端口后显式设置 ARCHIVER_UPSTREAM_URL' });
  setUpstream(`http://${host}:${port}`);
}

// 诊断「user_id 为什么是 null」：路径、可读性、索引到几条、样例行是什么。
// 只读一个文件 + 打几行，不改任何状态，可以在服务跑着的时候随时执行。
async function checkIdentity() {
  console.log('身份关联 (identity)');
  console.log('  enabled: ' + identity.enabled + '   request_id 注入: ' + CFG.requestIdInject);
  console.log('  候选路径: ' + LOG_CANDIDATES.join(' , '));
  if (!identity.enabled) {
    console.log("  → 已关闭（ARCHIVER_IDENTITY_ENABLED=false 或 ARCHIVER_SUB2API_LOG=off），user_id 恒为 null；source/session_id/user_key 仍可用。");
    return;
  }
  if (!identity.path) {
    console.log('  → 没找到可读的 sub2api 日志。用 ARCHIVER_SUB2API_LOG=/路径/sub2api.log 显式指定（容器部署时先 docker inspect 看挂载源），');
    console.log('    或设 =off 明确关闭。在此之前 user_id 会是 null。');
    process.exitCode = 1;
    return;
  }
  try {
    console.log('  path: ' + identity.path + '  (' + Math.round(fs.statSync(identity.path).size / 1024) + ' KB, 可读)');
  } catch (err) {
    console.log('  path: ' + identity.path + '  → stat 失败: ' + (err.code || err.message));
    process.exitCode = 1;
    return;
  }
  identity.start();
  await new Promise((r) => setTimeout(r, 900));
  const st = identity.status();
  console.log('  state: ' + st.state + (st.reason ? '  reason=' + st.reason : '') + '  index_entries=' + st.index_entries + '  lines=' + st.lines + '  bad_lines=' + st.bad_lines);
  const keys = [...identity.index.keys()].reverse();
  const samples = [];
  for (const k of keys) {
    const e = identity.index.get(k);
    if (e.fields.user_id === undefined) continue;
    samples.push({ key: String(k).slice(0, 36), user_id: e.fields.user_id, model: e.fields.model, platform: e.fields.platform, api_key_id: e.fields.api_key_id, matched_lines: e.lines });
    if (samples.length >= 3) break;
  }
  if (samples.length) {
    console.log('  样例（能查到 user_id，说明 join 通了）:');
    for (const s of samples) console.log('    ' + JSON.stringify(s));
  } else {
    console.log('  → 索引里还没有带 user_id 的行。等真实流量打过来再跑一次；');
    console.log('    如果 sub2api 日志里本来就有 "user_id"，检查是不是路径指到了别的实例。');
    process.exitCode = 1;
  }
}

async function main() {
  const mode = process.argv[2];
  if (mode === '--check') return printConfig();
  if (mode === '--verify-bucket') return verifyBucket();
  if (mode === '--check-identity') return checkIdentity();
  if (mode === '--unwrap') return unwrapFile(process.argv[3]);
  if (mode === '--stats') return stats();
  if (mode === '--version' || mode === '-v') {
    console.log(`sub2api-archiver ${VERSION} (node ${process.version}, ${os.hostname()})`);
    return;
  }
  if (mode === '--detect-upstream') {
    await detectUpstream();
    console.log(CFG.upstream);
    return;
  }

  if (!CFG.upstream) await detectUpstream();
  await ensureDirs();
  identity.start(); // 只读 tail sub2api 日志换 user_id；探测不到会自己打 warn，不影响转发

  server.listen(CFG.listenPort, CFG.listenHost, () => {
    log('info', 'archiver_listening', {
      listen: `${CFG.listenHost}:${CFG.listenPort}`,
      upstream: CFG.upstream,
      spool: CFG.spoolDir,
      bucket: bucketConfigured ? bucketLabel() : 'DISABLED(spool-only)',
      dry_run: CFG.dryRun || undefined,
      identity: identity.enabled ? identity.path || 'log_not_found' : 'disabled',
      request_id_inject: CFG.requestIdInject,
      images: CFG.imagesEnabled !== false ? CFG.imageStore : 'off',
      batch: CFG.batchMode === 'off' ? 'off' : `${CFG.batchMode}(≤${CFG.batchMaxRecords}条/≤${Math.round(CFG.batchMaxBytes / 1024)}KB/等${CFG.batchMaxAgeMs}ms)`,
    });
    if (!bucketConfigured) log('warn', 'bucket_not_configured', { hint: '设置 ARCHIVER_BUCKET_* 后重启，spool 里的文件会自动上传' });
  });
  server.on('error', (err) => {
    log('fatal', 'listen_failed', { err: err.message });
    process.exit(1);
  });

  uploadLoop();

  const every = setInterval(() => {
    log('info', 'stats', { proxied: STATS.proxied, captured: STATS.captured, in_flight: STATS.inFlightProxied, budget_mb: Math.round(budget.used / 1048576), uploads: STATS.uploads, upload_errors: STATS.uploadErrors, skipped_budget: STATS.captureSkippedBudget, identity_hits: STATS.identityHits, identity_misses: STATS.identityMisses, identity_state: identity.state, image_spills: STATS.imageSpills, image_dedup: STATS.imageDedupSkips, batch_containers: STATS.batchContainers, batch_records: STATS.batchRecords, batch_groups: batchInFlight.size });
  }, 60000);

  const shutdown = (sig) => {
    log('info', 'shutting_down', { sig });
    clearInterval(every);
    server.close();
    // 等在途请求「转发完 + 记录落盘」都收尾再退出（最多 ARCHIVER_SHUTDOWN_GRACE_MS）。
    // 原先固定 5 秒后直接 exit：刚响应完、记录还在组装/等身份匹配的请求会丢记录（压测里重启时实测丢过）。
    // pending 文件留在磁盘上，重启后自动继续上传。
    const t0 = Date.now();
    const poll = setInterval(() => {
      const busy = STATS.inFlightProxied + STATS.inFlightCaptures;
      if (busy <= 0 || Date.now() - t0 > CFG.shutdownGraceMs) {
        log('info', 'shutdown_exit', { waited_ms: Date.now() - t0, still_busy: Math.max(0, busy) });
        process.exit(0);
      }
    }, 100);
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('uncaughtException', (err) => log('error', 'uncaught', { err: err.message, stack: err.stack?.slice(0, 400) }));
  process.on('unhandledRejection', (err) => log('error', 'unhandled_rejection', { err: String(err?.message || err) }));
}

main().catch((err) => {
  log('fatal', 'startup_failed', { err: err.message, stack: err.stack?.slice(0, 400) });
  process.exit(1);
});
