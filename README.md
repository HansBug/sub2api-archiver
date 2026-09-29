# sub2api 请求归档器

> 版本 `1.3.0`（见 `VERSION`），记录格式 `schema_version: 2`。本机自 2026-09-12 起在跑 1.2.0 那份。

把打进 sub2api 的完整请求（用户输入、模型回复、思考、工具调用）异步存进一个 S3 兼容桶。
**不改 sub2api 一行代码**：它是一个装在入口（Caddy）和 sub2api 之间的 tee 反向代理。

```
client → Caddy:443 → archiver:3010 → sub2api:3000
                        ↓ 只写本地 spool（微秒级，不阻塞响应）
                     后台循环 SigV4 PUT → 桶/sub2api-requests/batches/YYYY/MM/DD/*.jsonl.gz   （默认：同会话聚合成一个容器）
                                        → 桶/sub2api-requests/YYYY/MM/DD/*.json.gz            （ARCHIVER_BATCH_MODE=off 时）
                                        → 桶/sub2api-requests/images/YYYY/MM/DD/<sha>.png     （图片，内容寻址，永不进容器）
```

**要上线或换机器？看 [DEPLOY.md](DEPLOY.md)** —— 启动、迁移、配置项全表、故障排查、上线自查清单，一步一步带命令。
这份 README 讲「它是什么、记什么」，那一份讲「怎么运维」。

- 零依赖：只要 Node ≥ 20，不装任何 npm 包。整个目录拷走就能用。
- 桶挂了 / 没配桶：照常归档到本地 spool，恢复后自动补传；spool 有大小上限，超了丢最老的并打 ERROR。
- archiver 挂了：Caddy 用 `lb_policy first` + 健康检查自动直连 sub2api，**业务不断**，只是这段时间不归档。
- 不落明文密钥：`authorization` / `x-api-key` 等只存 sha256 前缀；管理后台、登录、静态资源路径不记请求体。
- 知道是谁问的：只读 sub2api 自己的日志换出 `user_id` / `session_id`（不查库），外加 `model / provider / source /
  request_type / created_at` 一组可直接查询的顶层字段。
- 知道图用在哪：每条记录统计图片张数/字节/尺寸/在请求里的位置；大图可抽成桶里的独立对象并按内容去重，
  主记录从几 MB 掉到几百 KB。
- 不爆桶请求费：上传侧把同一次会话的若干条记录打成一个 JSONL 容器再 PUT（默认开），
  PUT 次数从「按对话轮数」降到「按会话数」，重复历史也被同一个 gzip 窗口吃掉。见 [上传聚合](#上传聚合桶请求费)。

## 装（新机器）

完整分步（含每一歩的期望输出和出错怎么办）在 **[DEPLOY.md](DEPLOY.md) §3**；这里是最短路径。

仓库：`https://github.com/wangbhan/sub2api-archiver`。**桶凭据不在仓库里**（`archiver.env` /
`archiver.env.next` / `backups/` 全在 `.gitignore` 内），所以 clone 下来必须自己填一次桶，或用 `--import-env` 继承。

```bash
ssh newhost
git clone https://github.com/wangbhan/sub2api-archiver.git /opt/sub2api-archiver
cd /opt/sub2api-archiver
node tests/regress.mjs                                # 自检捕获链路：随机端口 + 假 sub2api，不碰线上
./install.sh                                          # 只探测 + 打印计划，什么都不改
sudo ./install.sh --apply \
  --import-env /path/to/old/archiver.env              # 写配置、unit、接 Caddyfile（不重启任何服务；凭据不上命令行）
sudo vi /etc/sub2api-archiver/archiver.env            # 没有旧配置可继承就手工填 ARCHIVER_BUCKET_*
./archiverctl verify-bucket                           # 往桶 PUT+GET+DELETE 一个测试对象
./archiverctl check-identity                          # 必须打 state: tailing + 一条真 user_id 样本
sudo ./install.sh --reload                            # 启动 archiver + 平滑 reload Caddy（入口首次接线才需要）
./archiverctl status
```

不想用 git 也一样能装（整套是自包含的一个目录）：`scp -r /opt/sub2api-archiver newhost:/opt/` —— 但注意
`scp -r` 会把源机器上的 `archiver.env.next` / `backups/` 一起带过去，而 `git clone` 不会，所以优先用 git。

`install.sh` 会自己找出：

| 事情 | 怎么找 | 兜底 |
|---|---|---|
| Node | `PATH`、`/usr/local/bin`、`/usr/bin`、nvm | 找不到就报错让你装 |
| sub2api 地址 | docker 发布端口 → systemd 环境 → `deploy/.env`/`config.yaml` 的 port → 逐个打 `/health` | `--upstream http://127.0.0.1:PORT` |
| 入口 | `/etc/caddy/Caddyfile` 里有 `reverse_proxy` → caddy；`/etc/nginx` 里有 `proxy_pass` → nginx | `--ingress none` 手工接 |
| node 堆上限 | 物理内存 15%（768~3072MB） | `--max-old-space MB` |
| sub2api 日志（换 user_id 用） | `$DATA_DIR/logs` → `config.yaml` 的 `log.file_path` → `docker inspect` 的挂载源 → 常见路径，只要 `-r` 可读 | `--sub2api-log /真实/路径`，或 `--no-identity` 明确关掉 |

`--apply` 时会顺手跑一次身份自查（只读日志，不动服务、不写桶），打不出 `state: tailing` 就当场告诉你怎么修。

常用参数：`--prefix --config --spool --listen --caddyfile --unit --unit-dir --user --node --force-config --import-env --sub2api-log --no-identity --images --batch`（`--help` 有全部）。
从旧机器继承桶凭据：`--import-env /path/to/old/archiver.env`（凭据不上命令行）。

## 记什么

`schema_version: 2`，**一个请求 = 一条 JSON 记录**（默认若干条记录再打成一个 `.jsonl.gz` 容器上传，
一行一条，见 [上传聚合](#上传聚合桶请求费) —— 记录本身一个字没变）：

- **顶层可直接查询的上下文字段**：`request_id / created_at / user_id / session_id / model / provider / source /
  request_type / endpoint / sub2api_request_type`。
- 原始细节：`host / ts / duration_ms / ttfb_ms / client_ip / api_key_label / client_request_id / gateway_request_id /
  request{method path provider headers(打码) body} / response{status headers body is_stream content_encoding} /
  summary{model stream message_count roles last_user_preview tool_*} / reply{kind reply_id stop_reason usage
  content:[text|thinking|tool_use] tool_call_count}`。
- 两个自描述块：`identity{}`（这些字段各是从哪来的、日志状态、join 命中了哪个键）、`images{}`（张数/字节/按 mime/每张图的位置与尺寸）。

### 一条记录的骨架（顶层键按写出顺序，写解析器照这份）

```jsonc
{
  "schema_version": 2, "archived_by": "sub2api-archiver", "archiver_version": "1.3.0",
  "host": "api-01",                           // = ARCHIVER_HOSTNAME，多机共桶时靠它分辨来源
  "request_id": "b697043b-…",                // archiver 自己的 UUID；也是 join 用的注入 id
  "created_at": "2026-09-12T12:04:41.943Z",  // 与 ts 逐字符相同
  "user_id": 1, "session_id": "3f1a2b9c-…",  // 拿不到都是 null / derived:<hash>
  "model": "claude-sonnet-5", "provider": "anthropic", "source": "Agent",
  "request_type": "chat", "endpoint": "/v1/messages", "sub2api_request_type": "stream",
  "client_request_id": "…", "gateway_request_id": "…",
  "ts": "…", "ts_end": "…", "duration_ms": 5411, "ttfb_ms": 1207,
  "client_ip": "1.2.3.4", "api_key_label": "…",
  "request":  { "method","path","http_version","provider","headers","body_bytes","content_type","truncated",
                "body" | "body_b64_limit"+"body_is_multipart", "body_bytes_raw" },
  "response": { "status","headers","body_bytes","is_stream","content_type","content_encoding","decoded","truncated","body","body_bytes_raw" },
  "identity": { "resolution","matched_on","matched","user_id_source","user_key","sub2api{}","declared{}","client{}",
                "source_signal","session_id_source","session_client_declared","request_id_injected","log":{…} },
  "images":   { "mode","store","count","bytes","request{}","response{}","spilled{count,bytes,dedup}","inline{}",
                "skipped{count,reason}","image_count","image_size","refs[]","multipart{}", "reason"|省略 },
  "reply":    { "kind","reply_id","model","stop_reason","usage","content[]","tool_call_count" },
  "summary":  { "model","stream","system_preview","message_count","roles","last_user_preview",
                "tool_calls_in_history","tool_results_in_history","tool_count","tools[]","usage","stop_reason" },
  "meta_only": true|省略,  "incomplete": true|省略,  "error": null|"…"
}
```

`request.body` / `response.body` 只在 `ARCHIVER_STORE_RAW=true`（默认）且没 `meta_only` 时才有；
body 不是文本时给的是 `body_b64_limit`（前 4KB 字节的 base64）而不是有损乱码 —— multipart 另见 `images.multipart`。
字段值一律自描述：想知道某个数是从哪来的，看 `identity.*_source` 和 `images.mode/reason`。

流式响应会被**重组回完整回复**（Anthropic SSE、OpenAI chat.completions、OpenAI /responses、Gemini），
不是存一堆碎片。超 `ARCHIVER_MAX_BODY_BYTES`(8MB) 保留前缀并标 `truncated`（请求体、响应体各算各的，互不占用）；
内存预算超限时只存元数据并标 `meta_only`。v1 的老记录没有顶层上下文字段和这两个块，字段名一律没改，老解析器照常跑。

两个容易混的口径：

- `request_type` 是**问的是什么**：`chat | completion | embedding | image | count_tokens | model_list | other`。
- `sub2api_request_type` 是**怎么走的**：`sync | stream | ws_v2`，和 sub2api 自己 `usage_logs.request_type` 同域，可以直接 join。
- `endpoint` 逐字镜像 sub2api 的 `handler/endpoint.go` 规范化（所以 `/v1/messages/count_tokens` 的 endpoint 是
  `/v1/messages`，区分只出现在 `request_type` 里）；匹配不上就原样返回，不自造 `/v1` 名字 —— 本部署 Codex 走裸
  `/responses`，sub2api 自己也是这么记的。
- `provider` 是**上游平台**（日志里的 `platform`，没有就按端点推断）；线路协议仍在 `request.provider`
  —— `/v1/messages` 被 OpenAI 平台账号服务时两者不同，合并就丢了这个信息。
- `model` 优先取真正答出来的（`reply.model`）→ 日志里路由决定的 → body 里问的。

## 这条请求是谁问的（user_id / session_id）

**唯一来源是只读 tail sub2api 自己的日志**（zap console 格式那一份）。不查数据库、不起任何连接、不改 sub2api 一行代码 ——
sub2api 的 `api_keys.key` 是明文存储的，按 key 反查等于把凭据带进归档链路，所以这一版刻意只到 `user_id` 为止。

join 键按优先级试（`identity.matched_on` 记录真命中的是哪个，`identity.matched` 把这条请求上所有能用来 join 的键都列出来）：

| 优先级 | matched_on | 取值 | 说明 |
|---|---|---|---|
| 1 | `injected_request_id` | archiver 自己的 `request_id` | 客户端没带 `x-request-id` 时注入。**跨机器确定 100%** |
| 2 | `resp_client_request_id` | 响应头 `x-client-request-id` 第一段 | 取决于本部署的上游是否回显这个头，换机器可能 0 命中 |
| 3 | `resp_request_id` | 响应头 `x-request-id` 第一段 | |
| 4/5 | `req_client_request_id` / `req_request_id` | 请求头同名 | Codex / Claude CLI 自带时有效 |

注入 `x-request-id` 是安全的：sub2api 的 `middleware/request_logger.go` 会把入站 `X-Request-ID` 原样记成每一行的
`request_id`，而它**不在**网关透传给上游的 header 白名单里 → 上游看不见这个头（OpenAI 平台账号那条白名单含
`X-Request-ID`，会带过去一个随机 UUID，无害）。不想要就 `ARCHIVER_IDENTITY_REQUEST_ID=off`，转发行为与 v1.1.2 逐字节相同。

- **`count_tokens` 本来就没有 `user_id`**：sub2api 对这个端点不打身份检查日志，`identity.resolution=no_identity_line`。
  线上实测一台机器 187 条记录里缺的 4 条全是它 —— 只有它缺，说明关联是正常的。
- **拿不到就 null，绝不猜**：数字 `user_id` 只来自日志，不会和客户端自报的字符串混在一起（混了 `GROUP BY user_id` 就废了）。
  日志里查不到时看 `identity.resolution`（`log_missing` / `no_identity_line` / `resolver_disabled` / `not_indexed` …）
  和 `identity.user_key`（`sub2api:12` | `declared:<hash>` | `apikey:<label>` | `ip:<hash>`）—— 后者即使没 user_id 也能分人。
- **`session_id`**：日志 `session_hash`/`session_key`（服务端算的，sticky 路由真正用的那个）→ `x-claude-code-session-id`
  → `metadata.user_id` 里的 session → Codex 的 `session-id`/`thread-id`/turn-metadata → `prompt_cache_key`/`body.user`
  → 全都没有时派生 `derived:<sha256(模型 ‖ 工具名 ‖ 第一条 user 文本)[:32]>`。派生刻意不含 system（Claude Code 的
  system[0] 带版本号和当天日期，会无缘无故把会话切断）。客户端自报的一律打 `session_client_declared: true`。
- **`status_code` / `latency_ms` 是尽力而为**：它们只出现在访问日志行里，而那行是响应写完时才打的 —— 归档器在响应结束后
  立刻建树，可能刚好赶上（多数情况），也可能差一点。缺了不影响 `user_id`（身份行来自网关检查，请求一开始就打）。
- 查「为什么是 null」：`archiverctl check-identity`（或 `archiver.mjs --check-identity`），打路径、可读性、索引条数和最新样本。

`source` 判 Agent / Web / API / unknown，靠 UA、`x-app`、`x-claude-code-session-id`、`originator`、`x-codex-*`、
`sec-fetch-*`+`origin`、SDK 特征头；命中的规则写进 `identity.source_signal`。

## 图片使用情况

`images{}` 对每条请求都出，两种模式：**结构化遍历**（body 是 JSON 时，字段名清单照抄 sub2api 自己的解析器，
覆盖 Anthropic `source.data`、OpenAI `image_url.url`（对象形和裸字符串）、Gemini `inline_data`/`file_data`）；
body 被截断或不是 JSON 时退成 **`raw_scan`**（字节级扫，要求具体 mime + 合法 base64 + 长度下限，
所以提示词里 `data:image/...;base64,` 这种字面占位符不会被误报成图）。`image_count` / `image_size` 两个名字
对齐 sub2api 的 `usage_logs` 表，方便离线 join。

`ARCHIVER_IMAGE_STORE` 三档：

- `extract`（默认）—— 把图片字节抽成桶里的独立对象，正文里换成桩。内容寻址 key
  `<prefix>images/YYYY/MM/DD/<sha 前 2 位>/<sha>.<ext>`，同一张图反复发只存一次（进程内去重，重启后重复的图就是幂等覆盖同一 key）。
  实测最狠的一条 Codex `/responses`：5647KB 里 18 张图占 4774KB（85%），每轮重发整段历史 → 抽完主记录从 5.6MB 掉到 ~0.87MB。
  小于 `ARCHIVER_IMAGE_INLINE_LIMIT`(32KB) 的不抽（省对象数）；超过 `ARCHIVER_IMAGE_MAX_BYTES` 的保留内联并标
  `skipped.reason=too_large`。
- `census` —— 只统计，不落字节。`ARCHIVER_STORE_RAW=false`（合规模式）时会自动退回这一档并告警一次：
  正文都不存了，单独把图片存进桶是自相矛盾的。
- `off` / `ARCHIVER_IMAGES_ENABLED=false` —— 什么都不做，`images.mode=off` + `images.reason` 说明原因。

**桩一律是字符串**：承载 base64 的那个字段值（`source.data`、`image_url.url`、裸 `data`…）被换成
`urn:archiver:image:sha256:<sha>`，元数据放在 `images.refs[]` 里。这是相对原设计（把图片换成 `{"__archiver_image":{…}}` 对象）
的一处刻意偏离 —— 改字段类型会破坏原 JSON 的形状，下游按原 schema 解析就崩；URN 仍是合法字符串，`messages[].content[]`
的结构一字不动。要还原图片按 `images.refs[].key` 去 GET。
响应侧只普查不打桩（回复里的图是一次性的）。`multipart/form-data` 上传（`/v1/images/edits`）只出 part 清单
`images.multipart.parts[]{name,filename,mime,bytes}` + 非文件字段白名单，不解码图片字节 —— 以前 `sniffText()` 只看前 32
字节会把 multipart 判成 text，图片被 utf8 解码成带 U+FFFD 的乱码（有损且更大），这个 bug 一并修掉了。

任何图片处理失败都只降级不丢数据：写盘失败 → 保留内联 + `skipped.reason=write_failed`；整步抛错 → 普查还在、记录照旧。

## 上传聚合（桶请求费）

agent 类客户端每一轮都把整段历史重发一遍，所以一次对话 = 几十条记录。一条记录一个对象的话，
PUT 次数按**轮数**涨（桶的请求费正是按 PUT 次数算的），字节按轮数的平方涨。
`ARCHIVER_BATCH_MODE=session`（默认）把它压回按**会话数**：上传侧把同一次会话的若干条记录拼成一个容器再 PUT。

```
pending/*.json.gz ──按 session_id 分组──▶ JSONL（一行一条记录）──整体 gzip 成一个流──▶ batches/YYYY/MM/DD/*.jsonl.gz
```

- **容器就是 JSONL**：解压后一行一条记录，每行都是原来那条完整 JSON，字段一个没改。
  所以下面这些查询和以前逐对象解析完全等价：
  ```bash
  zcat 20260929T030000Z_host_b0a1c2d3e4f5a6b7.jsonl.gz | jq -c 'select(.user_id==12) | {created_at,session_id,model}'
  # 机器上没有 zcat/jq 也行：
  archiverctl unwrap <下载好的容器.jsonl.gz>          # 一行一条打到 stdout
  curl -s '<对象URL>' | archiverctl unwrap -          # 直接从管道读
  ```
- **聚合只发生在上传侧**：记录仍然逐条原子写进本地 `pending/`，凑满或等满才打包传。
  所以不存在「因为还没凑齐一容器而丢数据」—— 最坏后果只是**晚一点进桶**，晚多久 = `ARCHIVER_BATCH_MAX_AGE_MS`（默认 120s）。
  归档器崩了/重启/桶挂了，pending 里的东西原样还在，重启后继续分组继续传。
- 容器是**单个 gzip 流**（不是几个 gzip 首尾相接）：同一个 deflate 窗口正好吃掉跨行重复出现的历史
  （agent 每轮重发的整段上下文），也不用每条各付一份 gzip 头尾，所以省的不只是 PUT 次数，存储字节同样降。
- **图片永远不进容器** —— `images.refs[].key` 指向的必须是能直接 GET 的内容寻址对象，塞进容器就取不出来了。
- 分组键：`session_id` → 没有就 `user_id` → 两个都没有（谁都不认识）就**不空等**，立刻单独成容器。
  `window` 模式则完全不分会话，攒够就打包。
- 容器名 = 最老成员的时间戳 + 主机 + 成员文件名排序后的 sha256 前 16 位 → **对同一组成员是确定的**。
  PUT 成功但没来得及删本地文件的窗口里，重试会 PUT 出逐字节相同的对象覆盖自己，不积累重复。

| 旋钮 | 默认 | 作用 |
|---|---|---|
| `ARCHIVER_BATCH_MODE` | `session` | `off`=一条一个对象（v1.2 的 key 布局，一落地就进桶）；`window`=不分会话打包 |
| `ARCHIVER_BATCH_MAX_AGE_MS` | `120000` | 「桶里最新记录有多新」的唯一旋钮：一个会话最多等这么久。`0` = 每轮立刻传（只在积压时才聚合） |
| `ARCHIVER_BATCH_MAX_RECORDS` | `100` | 一个容器最多几条；超过就在下一条前切断，剩下的下一轮传 |
| `ARCHIVER_BATCH_MAX_BYTES` | `4194304` | 一个容器最多原始字节（同时也是构建时的内存上限）；单条就超限的记录仍会单独成容器 |

内部还有两个写死的常数（不给旋钮，免得旋钮泛滥）：每轮最多读 300 个 pending 文件来决定分组
（深积压时 session 分组自然退化成按窗口分组），以及两次分组之间至少隔 250ms。

看聚合效果：

```bash
journalctl -u sub2api-archiver --since '-1 h' | grep -ac ' batch_uploaded '                 # 容器数（=PUT 数）
journalctl -u sub2api-archiver --since '-1 h' | grep -ao 'batch_uploaded.*records=[0-9]*' | grep -o 'records=[0-9]*' | tail
archiverctl status   # 「聚合」那行：containers/records/oldest_wait_ms（最老的一条已经等了多久）
```

## 桶侧注意

生命周期规则如果只匹配 `*.json.gz`，`images/` 下的图片对象**和 `batches/` 下的容器都永远不会过期**
（它们分别是 `.png/.jpg` 和 `.jsonl.gz`，不是那个后缀）。要按天清就各补一条：
`<prefix>images/*`、`<prefix>batches/*`；CAM 策略按 `<prefix>*` 授权的已经覆盖这两处。

聚合开着的时候**桶里最新一条记录平均晚 2 分钟**（`ARCHIVER_BATCH_MAX_AGE_MS`）—— 这不是坏了，
本地 `pending/` 里非空是常态。要「一落地就能在桶里查到」：`ARCHIVER_BATCH_MAX_AGE_MS=0`（只在积压时聚合）
或 `ARCHIVER_BATCH_MODE=off`（回到一条一个对象）。

## 运维

```bash
archiverctl status|check|check-identity|verify-bucket|stats|unwrap 文件|logs [N]|tail|smoke|pause|resume|version
node /opt/sub2api-archiver/tests/regress.mjs     # 自检：自己起假 sub2api + 随机端口，不碰线上
```

- `pause` —— 应急开关：把 Caddyfile 还原成直连 sub2api 并 reload，**sub2api 不重启**。`resume` 接回来。
- `smoke` —— 发一个假请求验证透传 + 归档链路（预期被 sub2api 拒 401）。开着聚合时它会明说
  「记录会在 pending/ 里等到凑满一容器」，别把正常的等待当成积压。
- `status` 里的 `身份` / `图片` / `聚合` 三行是这三件事的健康度；配置层面（`ARCHIVER_IDENTITY_*`、
  `ARCHIVER_BATCH_*` 有没有落文件）另打四行。`聚合` 行的 `oldest_wait_ms` 就是「桶里最新记录还能等多久」，
  超过 `max_age_ms` 30 秒以上它会直接提示去看 `upload_errors`。

日志是 **zap console 那种 `时间 级别 事件名 k=v k=v`，不是 JSON**（进程自己就是归档器，不把自己的请求也归一遍）：

```bash
journalctl -u sub2api-archiver -f                                   # 跟随
journalctl -u sub2api-archiver --since '-1 h' | grep -a ' archived ' | tail
journalctl -u sub2api-archiver --since '-1 h' | grep -a ' archived ' | grep -acE ' user=- '   # 关联掉了几条（null 打成 -）
journalctl -u sub2api-archiver --since '-1 h' | grep -aE ' (warn|error|fatal) '                # 只看异常
```

一条 `archived` 行（请求路径上打的，代表已经落进本地 pending/，**不代表已经进桶**）：

```
INFO  archived id=b697043b-… path=/v1/messages status=200 stream=true model=claude-sonnet-5
      user=1 sess=3f1a2b9c-42d req_b=354614 res_b=9657 tools=1 dur_ms=5411 file=…json.gz
```

一条 `batch_uploaded` 行（后台上传打的，这条才代表对象已经在桶里）：

```
INFO  batch_uploaded key=sub2api-requests/batches/2026/09/29/20260929T031200Z_api-01_b0a1c2d3e4f5a6b7.jsonl.gz
      records=7 raw_bytes=184320 bytes=41512
```

（没开聚合时打的是 `uploaded key=… bytes=…`，一条记录一个对象。）

事件名逐个解释、以及「症状 → 查什么 → 根因」的表在 **[DEPLOY.md](DEPLOY.md) §9**。

## 更新（以及怎么同步到其他服务器）

改动推仓库，每台机器 `git pull` 升级。桶凭据永远只在各机的 `/etc` 里，仓库里一份都没有。

```bash
# ① 改代码这台：先自检再推（195 条断言，全绿才推）
cd /opt/sub2api-archiver
node tests/regress.mjs
git status                    # 确认没把 archiver.env* / backups/ 带进来
git add -A && git commit -m 'feat: …'
git tag -a v<版本> -m '…'      # 发版才打；VERSION 先改对
git push origin main --follow-tags

# ② 任意一台跑着 archiver 的机器
cd /opt/sub2api-archiver
git pull --ff-only
node tests/regress.mjs                 # 换机器先跑一次，确认这台的捕获链路也是好的
sudo ./install.sh --apply               # 探测差异；不动任何服务
sudo systemctl restart sub2api-archiver # ← 这条由你执行；接线没变就不需要 reload 入口
archiverctl status
```

> 第一次从某台机器 push 之前要有 GitHub 凭据（新机器上 git 本身是空的：没身份、没 helper、没密钥）：
> `ssh-keygen` 后把公钥加到 GitHub 的 SSH keys，或者用 fine-grained PAT（只给这一个仓库、Contents: Read and write）。
> 提交身份每台各配一次即可：`git config user.name … && git config user.email …`（仓库级，不用 `--global`）。

- 配置文件在 `/etc/sub2api-archiver/archiver.env`，spool 在 `/var/lib/sub2api-archiver/`，**都不会被安装覆盖**。
  `--apply` 遇到已存在的配置只打印「本次探测结果与现有配置的差异」，不会把新增的键写进去
  —— 新键靠代码内默认值生效就够用。要显式落文件：`sudo ./install.sh --apply --force-config`
  （它会自动沿用文件里已有的桶凭据，并先写一个 `archiver.env.bak.<UTC时间戳>` 备份）。
- 只想换代码、不碰配置：`git pull` + `systemctl restart` 就行（本项目一直支持这条路，默认值都是推荐值）。
- 回滚：`git log --oneline` 找到上一个 tag/提交 → `git checkout <sha>` → restart。桶里已上传的对象不用动。
- **1.2.0 → 1.3.0 特别提示**：`ARCHIVER_BATCH_MODE` 默认 `session`，所以换完代码重启后，
  桶里会出现 `<前缀>batches/YYYY/MM/DD/*.jsonl.gz`，且最新记录平均晚 2 分钟可见（见
  [上传聚合](#上传聚合桶请求费)）。老布局的历史对象照常存在、不需要迁移；要保持「一落地就进桶」，
  在配置里显式写 `ARCHIVER_BATCH_MODE=off` 再重启。

完整步骤（含首次启动、迁移每一歩的期望输出、排障）在 **[DEPLOY.md](DEPLOY.md) §3 / §7 / §8**。
换入口机器只要重跑 `install.sh`；Caddyfile 的改动全部带 `# sub2api-archiver` 标记，`--revert` 能逐字节还原
（`lb_policy` 被改过的会记住原值 `was: xxx`）。

## 入口不是 Caddy

`--ingress none` 装完，手工把 upstream 指到 `127.0.0.1:3010`，并且必须保留两件事，否则流式会卡：

- Caddy: `flush_interval -1` + `lb_policy first` + `health_uri /health`
- nginx: `proxy_buffering off; proxy_http_version 1.1; proxy_set_header Connection ""; proxy_read_timeout 3600s;`
  并把 archiver 和 sub2api 写进同一个 upstream 组、`proxy_next_upstream error timeout http_502 http_503`
- Traefik/HAProxy 同理：主 archiver、备 sub2api，且关掉响应缓冲

反代只支持一个 upstream 时，也可以让 archiver 直接接客户端流量（`ARCHIVER_UPSTREAM_URL` 指向 sub2api）。

健康检查有个坑：Caddy 的 `health_uri /health` 只用来判断 upstream 死活，**不要**再配 `unhealthy_status` /
`fail_duration` —— LLM 网关正常业务就会返回 4xx/5xx（余额不足、上游报错），一配就把唯一的 upstream 标成
不健康，全站 502。`lb_policy first` + 默认健康检查的组合才是想要的语义：archiver 进程真没了才切直连。

## 目录里有什么

```
README.md                        本文：它是什么、记什么
DEPLOY.md                        启动 / 迁移 / 配置全表 / 故障排查 / 上线自查清单
archiver.mjs                     代理本体（唯一入口，含 --check/--verify-bucket/--stats/--detect-upstream/--check-identity/--unwrap）
bin/caddy-patch.mjs              幂等接线/还原 Caddyfile（改前备份 + caddy validate，不过就回滚）
install.sh  uninstall.sh         探测→生成配置→落 unit→（可选）启动
archiverctl                      日常运维命令（status / pause / resume / verify-bucket / unwrap / logs）
tests/regress.mjs                回归自检（假 sub2api + 随机端口 + 假桶，不碰线上）
templates/archiver.env.example   全部可调项 + 各家桶的 endpoint 抄写表
templates/sub2api-archiver.service.in  unit 模板（install.sh 填 node 绝对路径、prefix、配置路径）
VERSION                          版本号（archiver.mjs 里的 VERSION 与它一致）
.gitignore                       把下面这几类本机文件挡在仓库外 ↓

—— 以下都是本机产物，永远不该进仓库（.gitignore 已挡）：
archiver.env / archiver.env.next 本次探测将写入的配置（0600，含桶凭据）
sub2api-archiver.service         渲染好的 unit（源是 templates/…​.service.in）
backups/                         升级前的旧文件原件（v1.1.2 那批）
*.bak.* / *.preinstall.bak       各种备份
```

## 卸载

先 `archiverctl pause` 就能把归档摘掉（入口直连 sub2api，sub2api 不重启）。要连程序和 unit 一起清：

```bash
sudo /opt/sub2api-archiver/uninstall.sh                     # 只看计划，默认什么都不改
sudo /opt/sub2api-archiver/uninstall.sh --apply --reload    # 还原 Caddyfile + 停服务 + 删 unit（配置和 spool 留着）
sudo /opt/sub2api-archiver/uninstall.sh --apply --reload --purge   # 连配置和 spool 一起删
```

桶里已上传的对象**永远不删**（要清数据去桶上配生命周期规则，注意 `<prefix>images/*` 也得覆盖到）。
步骤细节见 **[DEPLOY.md](DEPLOY.md) §7.5 / §9**。

## 注意

- 归档内容含用户 prompt，属于敏感数据：配置文件 0600、spool 0700、日志在 journal 里，桶侧建议再开一层加密/生命周期策略。
- 默认 3010 端口只绑 127.0.0.1，别暴露到公网。要跨机部署 sub2api 而必须改 `ARCHIVER_LISTEN_HOST` 时，防火墙/安全组必须挡住它。
- `ARCHIVER_STORE_RAW=false` 可以退化成「只存结构和用量、不存原文」的合规模式（图片会连带被强制退回 `census`）。
- 配置文件是 **systemd 的 `EnvironmentFile`，不是 shell**：注释必须单独一行 `#` 顶格，值后面写行内 `# 注释`
  会被原样当成值的一部分（实测：`A=x   # 注释` → 值是 `x   # 注释`）。含空格的值才需要成对引号。
- **多台机器共用一个桶**是支持的（图片按内容寻址、记录名带主机名），但每台要给唯一的 `ARCHIVER_HOSTNAME`。
  跨机器去重想彻底做用 `ARCHIVER_IMAGE_DEDUP=head`（代价：每张冷图多一次 HEAD）。
- 端口/路径/对象 key 规则、全部配置项默认值：见 **[DEPLOY.md](DEPLOY.md) §2 / §5**。
