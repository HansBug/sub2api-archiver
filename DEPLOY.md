# sub2api-archiver 启动与迁移手册

> 本手册讲两件事：**怎么把归档服务起起来**，**怎么把它搬到另一台跑 sub2api 的机器上**。
> 每一步都标了会不会改系统状态。命令都在 Linux + systemd + bash 下验证过。
>
> 阅读约定（分界线是**会不会动到在跑的东西**）：
> - `[]` 放心跑：只读探测、自检、看日志、往新机器拷文件。不重启任何服务、不碰线上配置。
>   （严格说 `node tests/regress.mjs` 会起临时进程、`scp` 会写盘，但它们都用自己的临时路径/随机端口，
>   碰不到线上那份 archiver 和 sub2api。）
> - `[改]` 会动系统状态：写 `/etc`、装 unit、`systemctl`、reload 入口。跑之前看清楚那一行在做什么。
> - `# ` 开头是注释，不是要敲的。尖括号 `<…>` 是占位，要替换。
> - 所有 `sudo` 都需要 root（配置文件 0600、unit 在 `/etc/systemd/system`）。
>
> 本手册里所有 `[改]` 步骤都**由你执行** —— 这一版文档和代码的编写过程中没有重启/停止过任何线上服务
> （只跑过一次 10ms 的 `systemd-run` 临时进程，用来实测 systemd 的配置解析规则，见 §3.5 那张表）。
>
> **本机现状（2026-09-29 只读 `archiverctl status`，可直接对照 §3.8 逐项核对）**：**进程还在 v1.2.0**
> （磁盘上的代码已是 v1.3.0，按约定没有重启过服务），`proxied 131771 / captured 37288`；
> `identity: tailing` **hits 37200 / misses 88**（99.8%，缺的按 §3.8 那三条查）、`bad_lines 0 / resynced 0`；
> `images: extract` **spills 2867 / dedup_skips 70154 / 约 1006MB / errors 0**（去重命中率 96%，是图片没重复入桶的证据）；
> spool 待传 0、隔离 0、共 172K（上传在正常消费）。
> **一条要注意的**：`uploads 41019 / upload_errors 2449` —— 约 5.6% 的 PUT 失败过（9 月初这份计数还是 0）。
> 现在没有积压，说明都是重试后成功的瞬时错误；`journalctl -u sub2api-archiver | grep -a upload_retry` 能看到当时报的什么。
> 开聚合后 PUT 次数本身会掉一个数量级，这类瞬时失败的暴露面也一起掉。
> 注意 `/etc/sub2api-archiver/archiver.env` 里**没有** `ARCHIVER_IDENTITY_*` / `ARCHIVER_IMAGE_*` / `ARCHIVER_BATCH_*` 这些键 ——
> 上线走的是「换 `archiver.mjs` + 重启」，新项全部走代码默认值（默认就是推荐的）。想显式落文件见 §8.1。

---

## 0. 它是什么（30 秒）

一个装在入口（Caddy/nginx）和 sub2api 之间的 **tee 反向代理**，把完整请求异步存进 S3 兼容桶。

```
client ──▶ Caddy:443 ──▶ archiver:3010 ──▶ sub2api:3000 ──▶ 上游模型
                             │
                             ├─ 请求路径上只做：转发 + 把 body 拷进内存 + 写一个本地文件（微秒级）
                             └─ 后台循环：读 pending → 同一会话的若干条拼成一个 JSONL 容器 → 一次 gzip → SigV4 PUT → 桶
```

桶里因此有三类对象（细节见 §5.7）：`batches/YYYY/MM/DD/*_b….jsonl.gz`（多条记录打成一个，省请求费的主战场）、
`images/YYYY/MM/DD/<sha>.png`（图片必须能单独 GET，所以永远不进容器）、以及老样式/未开聚合时的 `*.json.gz`。

四条保命性质，理解了自己就知道怎么运维：

1. **archiver 挂了 ≠ 业务挂了。** Caddy 配的是 `lb_policy first` + `health_uri /health`，archiver 进程不在就自动直连 sub2api。这段时间只是不归档。
2. **桶挂了 ≠ 归档丢了。** 对象先落本地 spool（`/var/lib/sub2api-archiver/spool/pending`），后台重试；桶恢复后自动补传。spool 超 `ARCHIVER_MAX_SPOOL_BYTES`（默认 20GB）才丢最老的并打 `spool_pruned`。
3. **聚合 ≠ 丢数据。** 聚合只发生在上传侧：记录仍旧逐条原子落盘（tmp→rename），容器是「把已经落好的字节拼起来」，拼坏了最坏是这批晚一点再传，请求路径和本地那份文件都不受影响。代价是桶里最新一条平均晚 `ARCHIVER_BATCH_MAX_AGE_MS`（默认 120s）。
4. **不改 sub2api 一行代码。** 身份（`user_id`/`session_id`）靠**只读** tail sub2api 自己的日志文件拿到，不连数据库、不起额外进程。

**归档内容含用户 prompt，属于敏感数据** —— 配置 0600、spool 0700、日志在 journal 里。桶侧建议再开一层加密和生命周期策略。

---

## 1. 前置条件

| 条件 | 怎么确认 | 不满足会怎样 |
|---|---|---|
| Node ≥ 20（唯一依赖，零 npm 包） | `[] node -v` | `install.sh` 直接报错并给安装提示 |
| sub2api 在本机能访问到（容器或进程） | `[] curl -s http://127.0.0.1:3000/health` | 上游探测失败，起成一个不透传的空代理 |
| 入口是 Caddy 或 nginx，且能改 | `[] grep -l reverse_proxy /etc/caddy/Caddyfile` | 入口不认识 → 装完要手工把流量指到 3010（见 §8.5） |
| 桶凭据（S3 兼容 PUT 权限） | — | 只落本地 spool，不上传，服务照常跑 |
| sub2api 日志文件可读（只影响 `user_id`） | `[] ls -l <日志路径>` | 记录照生成，`user_id` 恒为 null |

腾讯云 COS 需要的 CAM 权限：对目标桶的 `cos:PutObject` / `cos:GetObject` / `cos:HeadObject` / `cos:DeleteObject`，
资源写 `<prefix>*` （例如 `sub2api-archiver/*`）就够了 —— 图片对象在 `<prefix>images/...`、容器在 `<prefix>batches/...` 下，
用 `<prefix>*` 授权天然覆盖。
建议用**只有该桶权限的子账号**密钥，别用主账号。

---

## 2. 路径与端口速查

| 东西 | 默认位置 | 覆盖方式 |
|---|---|---|
| 程序目录（prefix） | `/opt/sub2api-archiver/` | `install.sh --prefix` |
| 运行配置 | `/etc/sub2api-archiver/archiver.env`（0600） | `--config` |
| 本地 spool | `/var/lib/sub2api-archiver/spool/`（0700）<br>`pending/` 待传、`dead/` 隔离、`tmp/` 中转 | `--spool` |
| systemd unit | `/etc/systemd/system/sub2api-archiver.service` | `--unit` / `--unit-dir` |
| 监听 | `127.0.0.1:3010` | `--listen` |
| 运维命令 | `/usr/local/bin/archiverctl` → 软链到 prefix（`--apply` 时才建，dry-run 不动它） | — |
| 桶对象 key | 容器 `<prefix>batches/YYYY/MM/DD/<最早时间戳>_<主机名>_b<16位>.jsonl.gz`（同一会话多条打成一个，v1.3.0 默认）<br>老样式/未开聚合 `<prefix>YYYY/MM/DD/<时间戳>_<主机名>_<uuid>.json.gz`<br>图片 `<prefix>images/YYYY/MM/DD/<sha前2>/<sha>.<ext>`（永远一条一个对象） | `ARCHIVER_BUCKET_PREFIX`、`ARCHIVER_BATCH_MODE` |

`archiver.env.next`（在 prefix 里）= 上一次 `install.sh` 探测出来的、**下一次 `--apply` 会写入的配置**。
拿它和线上 `/etc/.../archiver.env` diff，就能在动手之前看清将要改什么。

---

## 3. 首次启动（一台全新机器，从零到在跑）

### 3.1 把工具包放上去

```bash
# A. 从版本库拉（推荐：干净、只有该带的东西，日后升级就是 git pull）
git clone https://github.com/wangbhan/sub2api-archiver.git /opt/sub2api-archiver

# B. 从已有的机器拷（好处是自带桶配置，能省掉重填）
scp -r /opt/sub2api-archiver newhost:/opt/
```

仓库里**没有桶凭据**（`archiver.env` / `archiver.env.next` / `backups/` / 渲染好的 unit 都在 `.gitignore` 里），
所以走 A 之后必须自己填一次桶（§3.5）；走 B 则 `install.sh` 会自动继承拷过来的 `archiver.env`。
`scp -r` 还会把 `archiver.env.next`、`backups/`（升级前的原件）一起拖过去 —— 不影响运行，只是脏。
两种方式都要求目录里有：`archiver.mjs  install.sh  archiverctl  uninstall.sh  VERSION  bin/  templates/  tests/`。

### 3.2 自检捕获链路（不碰线上，30 秒）

```bash
cd /opt/sub2api-archiver
[] node tests/regress.mjs
# 期望最后一行：结果: 195 通过, 0 失败
```

它自己起一个假 sub2api + 随机端口（聚合那段还起一个假桶），把「透传 / SSE 重组 / 工具调用 / 截断 / 身份关联 /
图片抽出 / multipart / 会话聚合与容器还原」全跑一遍。
这一步绿了就说明这台机器的 Node 和文件系统行为是对的，剩下都是配置问题。

### 3.3 探测（只读，什么都不改）

```bash
[] sudo ./install.sh
```

它会打印：找到的 node、自动探测的 sub2api 上游、入口类型、端口占用情况、**探测到的 sub2api 日志路径**，
以及「将写入的配置」和现有配置的 diff。最后停在：

```
==> dry-run 结束：系统状态零改动（配置和 unit 只写到 /opt/sub2api-archiver 下）
```

dry-run 只往**工具包目录**里写（生成的 `archiver.env.next`、渲染好的 `.service` 给自己看 diff），
不写 `/etc`、不动 unit、不 reload 入口、**也不改 `/usr/local/bin/archiverctl` 那个软链**（带 `--prefix` 试装时尤其重要）。

**核对探测结果**，尤其是上游端口。不对就带参数重跑：

```bash
[] sudo ./install.sh --upstream http://127.0.0.1:8080 --sub2api-log /真实/路径/sub2api.log
```

### 3.4 写系统文件（[改] 但不启动任何服务）

```bash
[改] sudo ./install.sh --apply
```

做了四件事：建 spool 目录（0700）、写 `/etc/sub2api-archiver/archiver.env`（0600，**已存在则只提示差异、不覆盖**）、
写 unit、把 Caddyfile 接上（改前备份、`caddy validate` 不过就回滚）。**它不会 reload、不会 restart。**

`--apply` 末尾会顺手跑一次身份自查（只读日志）：

```
==> 身份关联自查（用刚生成的配置）
      身份关联 (identity)
        enabled: true   request_id 注入: only_if_absent
        候选路径: /root/sub2api/deploy/data/logs/sub2api.log , /app/data/logs/sub2api.log , …
        path: /root/sub2api/deploy/data/logs/sub2api.log  (15165 KB, 可读)
        state: tailing  index_entries=1027  lines=2506  bad_lines=0
        样例（能查到 user_id，说明 join 通了）:
          {"key":"bbfa4065-…","user_id":1,"model":"claude-sonnet-5","platform":"anthropic","api_key_id":22,"matched_lines":7}
```

**这个自查的退出码是有意义的**（`--apply` 靠它决定要不要当场给你修复命令），三种非 0：

| 打到的是 | 意思 | 怎么办 |
|---|---|---|
| `→ 没找到可读的 sub2api 日志` | 探测候选全不可读（容器部署最常见） | `docker inspect -f '{{json .Mounts}}' <容器>` 找挂载源 → `install.sh --apply --sub2api-log /真实路径`；确实不需要身份就 `--no-identity` |
| `path: … → stat 失败: EACCES/ENOENT` | 路径写了但读不了 / 不存在 | 权限或路径 typo；确认 archiver 的运行用户（默认 root）能 `cat` 到它 |
| `→ 索引里还没有带 user_id 的行` | 文件读到了，但**内容里**没有 `user_id` | 新机器刚起、还没真流量 → 打一发 `archiverctl smoke` 再跑一次。一直如此 = sub2api 日志格式不是 zap console，或日志级别被打高，见 §9 |

`state: tailing` + 至少一条样例，才叫关联真的通了。打不出来先别上线（见 §9）。

### 3.5 填桶凭据

`install.sh` 只在一种情况下自动继承桶凭据：`/etc/.../archiver.env` **还不存在**，而工具包目录里有一份手工填过的
`archiver.env`（早期就地安装的形态）。线上配置在 `/etc` 的话 `scp -r` 拷不到它 —— 换机器请显式用
`--import-env /path/to/old/archiver.env`（见 §7.2，凭据不上命令行），或者手工填一次：

```bash
[改] sudo vi /etc/sub2api-archiver/archiver.env
```

```ini
# 入口域名，不含桶名
ARCHIVER_BUCKET_ENDPOINT=https://cos.ap-guangzhou.myqcloud.com
# 只参与签名计算，必须和桶真实区域一致
ARCHIVER_BUCKET_REGION=ap-guangzhou
# COS 必须写「名字-APPID」整体
ARCHIVER_BUCKET_NAME=sub2api-log-1300000000
# 对象前缀，自动补结尾 /
ARCHIVER_BUCKET_PREFIX=sub2api-requests/
# COS 的 SecretId / SecretKey
ARCHIVER_BUCKET_ACCESS_KEY=AKID...
ARCHIVER_BUCKET_SECRET_KEY=...
# COS/OSS/S3 用 false；R2/MinIO/自定义域名用 true
ARCHIVER_BUCKET_PATH_STYLE=false
```

> ⚠️ 这个文件是 systemd 的 `EnvironmentFile`，**不是 shell 语法**。下面三条是实测（本机 systemd 249，
> 用 `systemd-run -p EnvironmentFile=… env` 验的）：
>
> | 写法 | 实际值 |
> |---|---|
> | `A=x   # 注释` | `x   # 注释` —— **行内注释不会被剥掉**，整串成了值 |
> | `B="quoted value"` | `quoted value` —— 成对引号会被去掉，含空格的值要这么写 |
> | `C=trail␣␣␣` | `trail` —— 首尾空白会去掉 |
>
> 所以：**注释单独起一行、`#` 顶格**；不加引号的值里别放空格。写错了不会报错，只会静默地把 endpoint 变成
> `https://…myqcloud.com   # 入口域名…`，然后表现为 `ENOTFOUND`。
> 各家桶的 endpoint 抄写表在 `templates/archiver.env.example` 里（模板和线上配置都已确认没有行内注释）。

### 3.6 验桶（[改]，但只写一个测试对象，写完删掉）

```bash
[] ./archiverctl verify-bucket
#   OK 桶读写通过: sub2api-requests/_healthcheck/20260912T031500Z_myhost_a1b2c3.json.gz
#      读回内容: {"ok":true,"host":"myhost","ts":"2026-09-12T03:15:00.123Z"}
```

`PUT → GET → 解压核对内容 → DELETE` 全走一遍，是**唯一一处真写桶的自检**。成功就删干净；
中途失败会在 `<prefix>_healthcheck/` 下留一个测试对象，手动删掉即可，不影响归档。

403 `SignatureDoesNotMatch` → 九成是 `REGION` 填错；403 `AccessDenied` → CAM 权限不够；
`ENOTFOUND` → `ENDPOINT` 写错或机器没有外网 DNS。

endpoint / name / prefix / path_style 哪一处拼错了，看真正会拨的地址最直观：

```bash
[] archiverctl check | grep -a _object_url
#   "_object_url": "https://<桶名>.cos.ap-guangzhou.myqcloud.com/sub2api-requests/SAMPLE.json.gz"
```

（`archiverctl check` = `archiver.mjs --check`，密钥打码。正则是启动时编译的，写坏了这条命令会当场
`SyntaxError` —— 起服务前跑一次能提前发现，不用等 unit 进 failure 循环。）

### 3.7 起服务 + 接流量

```bash
[改] sudo ./install.sh --reload
```

= `--apply` + `systemctl daemon-reload` + 启动服务（unit 还没 enable 就 `enable --now`，已经 enable 就 `restart`）
+ **平滑 reload 入口**（用 `caddy reload`，不是 `restart` —— 不断连接、不打断正在跑的流式响应）。

> 已经在跑的机器上升级只要 `--apply` + `systemctl restart`，**不要**顺手加 `--reload`：它会连 Caddy 一起 reload。
> 接线本来就没变，reload 一次纯属多余动作（虽然幂等、无害）。

想分开做（更可控）：

```bash
[改] sudo systemctl daemon-reload
[改] sudo systemctl enable --now sub2api-archiver
[改] sudo caddy validate --config /etc/caddy/Caddyfile && sudo systemctl reload caddy
```

> **入口还没接的时候**：先只启 archiver（上面第一条），用 `archiverctl smoke` 直接打 3010 验证，
> 确认记录能落，再 reload Caddy 把真流量引进来。这样真流量从来不会经过一个没验证过的进程。

### 3.8 确认在归档

```bash
[] ./archiverctl status
[] ./archiverctl stats
[] [sudo] journalctl -u sub2api-archiver -n 30 --no-pager | grep -a archived
[] curl -s 127.0.0.1:3010/__archiver/info | head -c 400
```

真实输出长这样（本机 v1.2.0 那份，`<…>` 是脱敏掉的桶名/APPID），逐项对照：

```
==> 服务
    sub2api-archiver: active  (pid 3633316)
==> 配置: /etc/sub2api-archiver/archiver.env
    listen 127.0.0.1:3010   upstream http://127.0.0.1:3000   桶 <桶名-APPID>/…cos.ap-guangzhou.myqcloud.com
    桶凭据: 已填
    身份关联: true  日志 （自动探测）  注入 only_if_absent
    图片: 开关 true  模式 extract  去重 memory
    聚合: 模式 session  ≤100条/容器  ≤4MB  最多等 120000ms
==> 入口自检 http://127.0.0.1:3010/__archiver/info
    ok   {"version":"1.2.0", "upstream":"http://127.0.0.1:3000", …, "proxied":308, "captured":180, "uploads":194, "upload_errors":0, "in_flight":2}
    身份   {"state":"tailing", "path":"/root/sub2api/deploy/data/logs/sub2api.log", "hits":176, "misses":4, "index":3063, "bad_lines":0, "resynced":0}
    图片   {"enabled":true, "store":"extract", "dedup":"memory", "spills":6, "spill_bytes":4317000, "dedup_skips":15, "errors":0}
    聚合    （在跑的 archiver 早于 v1.3.0，还是一条记录一个对象）
==> spool /var/lib/sub2api-archiver/spool
    待传 0 个（聚合中：等凑满容器或等满 120000ms），隔离 0 个，共 16K
==> 入口接线
    Caddyfile: 已接到 archiver（127.0.0.1:3010）
```

升到 v1.3.0 并重启后，最后那行 `聚合` 会变成有数的：

```
    聚合   {"mode":"session", "containers":812, "records":3671, "max_age_ms":120000, "groups_in_flight":2, "oldest_wait_ms":41230, "scanned":9}
```

（`scanned` 是本轮扫了多少个 pending 文件；`oldest_wait_ms` 超过 `max_age_ms` 时 `status` 自己会打警告。）

- `captured` 该跟着流量涨（`proxied - captured` ≈ 管理后台/健康检查等不记的路径）。
- `uploads` 不涨、`待传` 一直堆 → 看 `upload_errors` 和 `upload_retry` 日志（桶侧问题）。
- `身份.hits/misses` 就是命中率。**`misses` 不必然是故障**：本机 187 条 `archived` 里 4 条没 `user_id`，
  这 4 条**全是 `/v1/messages/count_tokens`** —— sub2api 自己对这个端点就不打身份行，结构上 join 不上。
  真实掉率要数 `user=-`（日志里 null 打成 `-`），别只盯着 `misses` 计数 —— 未命中时代码会先「等 400ms 再查一次」，
  计入 `misses` 的是补查之后仍然没有的。`misses` 高且不是 count_tokens，看 §9。
- `图片.dedup_skips` 高是正常的（同一会话反复发同一批图，只存一次）。

`journalctl` 的行是 `时间 级别 事件名 k=v k=v`，**不是 JSON**，grep 时按 `k=v` 匹配：

```bash
[] journalctl -u sub2api-archiver -n 200 --no-pager | grep -a archived | tail -3
#  Sep 12 12:04:47 api-01 sub2api-archiver[3633316]: … INFO  archived id=b697043b-… path=/v1/messages
#  status=200 stream=true model=claude-sonnet-5 user=1 sess=3f1a2b9c-42d req_b=354614 res_b=9657 tools=1 dur_ms=5411 file=…json.gz
#  ↑ archived = 已落本地 pending，不代表进桶。进桶看这条（开聚合时打 batch_uploaded，没开打 uploaded）：
#  Sep 12 12:06:50 api-01 sub2api-archiver[3633316]: … INFO  batch_uploaded key=sub2api-requests/batches/2026/09/12/20260912T120447Z_api-01_b0a1c2d3e4f5a6b7.jsonl.gz records=7 raw_bytes=184320 bytes=41512
[] journalctl -u sub2api-archiver --since '-1 h' --no-pager | grep -a ' archived ' | grep -acE ' user=- '   # 关联掉了几条（null 打成 -）
[] journalctl -u sub2api-archiver --since '-1 h' --no-pager | grep -a ' archived ' | grep -aE ' user=- ' \
     | grep -oE 'path=[^ ]+' | sort | uniq -c                                                               # 掉在哪些端点上
[] journalctl -u sub2api-archiver --since '-1 h' --no-pager | grep -aE ' (warn|error|fatal) '               # 只看异常
```

最后从桶侧拉一条真记录看看内容（用同一套 S3 凭据）：

```bash
[] aws --endpoint-url https://cos.ap-guangzhou.myqcloud.com s3 ls s3://<桶名>/sub2api-requests/ --recursive | tail -3
[] aws --endpoint-url https://cos.ap-guangzhou.myqcloud.com s3 cp s3://<桶名>/sub2api-requests/2026/09/12/<那个文件>.json.gz - \
     | gunzip | head -c 1500
```

---

## 4. 不注册 systemd，手工跑一份（调试用）

改代码想先看效果、或者机器没有 systemd 时：

```bash
cd /opt/sub2api-archiver
# 用线上同一份配置，但改三个变量：不落线上 spool、不真上传、换端口
( set -a; . /etc/sub2api-archiver/archiver.env; set +a
  export ARCHIVER_LISTEN_PORT=3099
  export ARCHIVER_SPOOL_DIR=/tmp/ar-debug/spool
  export ARCHIVER_DRY_RUN=true          # 只落本地不上传，用来看内容
  node archiver.mjs )
```

另开一个终端打一发假请求（预期被 sub2api 拒 401，这正好证明透传通了）：

```bash
[] curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:3099/v1/messages \
     -H 'content-type: application/json' -H 'x-api-key: debug' \
     -d '{"model":"claude-sonnet-5","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}'
[] ls /tmp/ar-debug/spool/pending/ && zcat /tmp/ar-debug/spool/pending/*.json.gz | head -c 800
```

`--stats` / `--check-identity` / `--verify-bucket` 这些 flag 也直接对 `archiver.mjs` 用（需要先 source 配置，
`archiverctl` 就是替你做了这件事）。

---

## 5. 配置项全表（`/etc/sub2api-archiver/archiver.env`）

改完统一 `[改] sudo systemctl restart sub2api-archiver` 生效（这些项都是启动时读的）。
格式 `KEY=VALUE`；注释顶格单独一行、值里别写行内注释（详细规则见 §3.5 那张表）。

### 5.1 流量路径

| 键 | 默认 | 作用 / 什么时候改 |
|---|---|---|
| `ARCHIVER_LISTEN_HOST` | `127.0.0.1` | 只绑回环。**别暴露公网** —— 用户 prompt 会明文过这里 |
| `ARCHIVER_LISTEN_PORT` | `3010` | 被占就换，同时重跑 `install.sh` 接线 |
| `ARCHIVER_UPSTREAM_URL` | 空 | 空 = 启动时自动探测候选；显式填则完全不探测。跨机部署 sub2api 时必填 |
| `ARCHIVER_UPSTREAM_CANDIDATES` | `127.0.0.1:3000,8080,8000,3001` | 探测候选表，Docker 端口不常规时加进来 |
| `ARCHIVER_HOSTNAME` | `os.hostname()` | 记录名里的来源标识。**多机共用一个桶时务必给每台一个唯一值** |
| `ARCHIVER_CAPTURE_PATHS` | 只匹配模型网关路径 | 想多归档/少归档某类路径 |
| `ARCHIVER_SKIP_PATHS` | `/v1/models`、`/health`、`/__archiver/` 等 | 优先级高于 CAPTURE |

两个正则是**启动时编译**的，写坏了进程会当场 `SyntaxError` 退出 —— 改完先 `[] archiverctl check` 跑一遍再说。

### 5.2 桶

`ARCHIVER_BUCKET_*` 见 §3.5。`ARCHIVER_BUCKET_SESSION_TOKEN` 只有 STS 临时凭证才填。
桶完全不配也能跑（对象只堆本地 spool）。

### 5.3 spool 与资源保护

| 键 | 默认 | 作用 |
|---|---|---|
| `ARCHIVER_SPOOL_DIR` | `/var/lib/sub2api-archiver/spool` | 本地缓冲目录 |
| `ARCHIVER_FLUSH_INTERVAL_MS` | `1000` | 后台上传循环间隔。**每一轮最多只发起 `UPLOAD_CONCURRENCY` 个上传，然后睡这么久**（除非有新记录落盘唤醒），所以上传吞吐上限 ≈ 并发 ÷ 间隔 |
| `ARCHIVER_UPLOAD_CONCURRENCY` | `3` | 同时在传的对象数。默认 3÷1s ≈ 3 个/秒；`ARCHIVER_BATCH_MODE=off`（一条一个对象）且请求速率超过它时，本地暂存会持续积压。实测（阿里云 OSS 内网，3224 条积压）：并发 8 / 间隔 1000ms 清空要 421 秒，并发 32 / 间隔 100ms 只要 15 秒 |
| `ARCHIVER_UPLOAD_TIMEOUT_MS` | `60000` | 单个 PUT 超时 |
| `ARCHIVER_MAX_SPOOL_BYTES` | `20GB` | 超了丢最老的并打 `spool_pruned`（ERROR） |
| `ARCHIVER_MAX_BODY_BYTES` | `8MB` | **单方向**上限（请求/响应各算各的），超出保留前缀并标 `truncated` |
| `ARCHIVER_CAPTURE_BUDGET_BYTES` | 物理内存 3%（32~256MB） | 归档总内存预算，超限那个请求只存元数据 `meta_only` |
| `ARCHIVER_ARCHIVE_CONCURRENCY` | `4` | 同时做「解析+序列化+gzip」的请求数 |
| `ARCHIVER_DRY_RUN` | `false` | true = 只落本地不上传 |
| `--max-old-space` | 内存 15%（768~3072MB） | 是 install.sh 参数，落在 unit 的 `ExecStart` 里 |

### 5.4 内容与合规

| 键 | 默认 | 作用 |
|---|---|---|
| `ARCHIVER_STORE_RAW` | `true` | `false` = 只存元数据和结构摘要，不存原文（省桶、合规模式）。会连带把图片强制退回 `census` |
| `ARCHIVER_REDACT_HEADERS` | authorization,x-api-key,… | 这些头只存 sha256 前缀 |
| `ARCHIVER_NO_REDACT` | `false` | 连请求头原文一起存。**默认关，开了就别再抱怨配置里的凭据进了桶** |

### 5.5 身份（user_id / session_id）

| 键 | 默认 | 作用 |
|---|---|---|
| `ARCHIVER_IDENTITY_ENABLED` | `true` | 总开关。`false` → 不读日志、不注入头，`user_id` 恒 null |
| `ARCHIVER_SUB2API_LOG` | 空=自动探测 | 指到真实日志文件；`off`=明确关闭 |
| `ARCHIVER_IDENTITY_REQUEST_ID` | `only_if_absent` | 客户端没带 `x-request-id` 时注入自己的 id（**跨机器 100% join 的关键**）。`off`=一个头都不加 |
| `ARCHIVER_IDENTITY_INDEX_BYTES` | `32MB` | 内存里日志索引上限（约 10 万条），超出按 TTL/插入序淘汰 |
| `ARCHIVER_SESSION_DERIVE` | `true` | 完全没有会话信号时派生 `derived:<hash>` |
| `ARCHIVER_IDENTITY_POLL_MS` | `500`（内部） | 读日志的轮询间隔，一般不用动 |

日志路径自动探测顺序：显式配置 → `$DATA_DIR/logs/sub2api.log` → `/app/data/logs/…` → `/var/lib/sub2api/data/logs/…`
→ `/opt|/srv|/root/sub2api/...`。容器部署要特别小心：**容器里那个路径在宿主机上通常不存在**，
真正该读的是挂载源，`install.sh` 会用 `docker inspect` 找出来。手工确认：

```bash
[] docker inspect -f '{{json .Mounts}}' <sub2api 容器名>
```

### 5.6 图片

| 键 | 默认 | 作用 |
|---|---|---|
| `ARCHIVER_IMAGES_ENABLED` | `true` | 关掉连统计都不做（`images.mode=off` + `reason`） |
| `ARCHIVER_IMAGE_STORE` | `extract` | `extract` 抽独立对象去重 / `census` 只统计 / `off` |
| `ARCHIVER_IMAGE_INLINE_LIMIT` | `32768` | 小于此字节数的图留在正文（省对象数） |
| `ARCHIVER_IMAGE_MAX_BYTES` | `8MB` | 单图更大就不抽，标 `skipped.reason=too_large` |
| `ARCHIVER_IMAGE_MAX_PER_RECORD` | `32` | 单条记录最多抽几张 |
| `ARCHIVER_IMAGE_DEDUP` | `memory` | `memory` 进程内 / `off` / `head` 每个都先 HEAD 桶（跨机器去重，冷图多一倍请求） |

### 5.7 上传聚合（桶请求费的主要杠杆）

| 键 | 默认 | 作用 |
|---|---|---|
| `ARCHIVER_BATCH_MODE` | `session` | `session` 同一会话打成一个容器 / `window` 不分会话按时间窗打 / `off` 一条记录一个对象（v1.2 及以前的布局）。非法值回落 `session` |
| `ARCHIVER_BATCH_MAX_RECORDS` | `100` | 一个容器最多几条；凑满立刻传，不等 `MAX_AGE` |
| `ARCHIVER_BATCH_MAX_BYTES` | `4194304` | 一个容器最多多少字节（**解压后**）；超了在下条前切断，剩下的下一轮传 |
| `ARCHIVER_BATCH_MAX_AGE_MS` | `120000` | 最老的那条在 pending 里等多久必须传走。`0` = 不等待（每轮扫到什么传什么） |
| `ARCHIVER_BATCH_SCAN_LIMIT` | `300` | （fork 新增）每轮最多读多少个 pending 文件来决定分组。深积压时一轮只能圈到这么多条，容器条数被它封顶；高吞吐场景配合大 `BATCH_MAX_RECORDS` 要一起调大 |
| `ARCHIVER_BATCH_GZIP_LEVEL` | `6` | （fork 新增）容器 gzip 级别 1~9。高吞吐时容器构建是 CPU 瓶颈（128MB 容器：级别 6 约 5.4s、体积 17.6MB；级别 3 约 1.9s、21.1MB；级别 1 约 1.1s、25.3MB，同一份压测数据实测） |
| `ARCHIVER_SHUTDOWN_GRACE_MS` | `20000` | （fork 新增）收到 SIGTERM 后最多等多久，等在途请求转发完且记录落盘再退出（原版固定 5 秒后强退，可能丢刚完成请求的记录）。docker 的 `stop_grace_period` 要比它大 |

机制（为什么它不可能丢数据、以及为什么桶里会「晚两分钟」）：

- 请求路径**一个字没改**：记录照旧逐条原子写进 `pending/`（tmp→rename、gzip level 6）。
- 后台循环按 `session_id` 分组，把组内各条**解压后的原字节**用 `\n` 拼成 JSONL，**整份重新 gzip**成一个 gzip 流
  （不是把多个 gzip member 首尾相接 —— 那样重复历史不会被吃掉）。一个 deflate 窗口吃掉 agent 每轮重发的整段历史，
  实测省一半以上；PUT 次数从 N 次降到 1 次。
- 分组键降级链：`s:<session_id>` → `u:<user_id>` → `one:<文件名>`（谁都不认识的记录**立刻单独传**，绝不空等）。
- 容器名 = `<最早记录时间戳>_<主机名>_b<成员文件名 sha256 前 16 位>.jsonl.gz`，对同一组成员**完全确定** →
  「PUT 成功但删本地文件失败」时下一轮是幂等覆盖，不会传重。
- 退避/死信记在**组键**上而不是文件名上，所以 regroup 之后不会重置计数；非可重试错误 10 次后整组进 `dead/`。
- 一个容器只占一个并发名额（`ARCHIVER_UPLOAD_CONCURRENCY`），不会因为一个 100 条的容器把图片和别的会话饿死。
- 图片**永不进容器**：记录里存的是 `images.refs[].key`，那个对象必须能单独 GET。

两个写死在代码里的内部常量（不是旋钮，改了要重新想）：每轮最多扫 `300` 个 pending 文件
（积压很深时会话分组会退化成窗口分组，只是省得少，不影响正确性）；规划间隔下限 `250ms`。

读桶里的容器：`zcat xxx.jsonl.gz | jq -c`，或者不用装 jq —— `archiverctl unwrap <文件>`（也吃 stdin：`curl -s <URL> | archiverctl unwrap -`）。

**生命周期规则要一起覆盖 `batches/`**：COS 上如果只写了 `<prefix>*.json.gz` 这样的匹配，容器对象不会过期。

---

## 6. 日常运维命令

```bash
[] archiverctl status            # 服务 / 配置 / 身份 / 图片 / spool 积压 / 入口接线，一眼看全
[] archiverctl stats             # 运行计数 + spool 明细
[] archiverctl check             # 打印生效配置（密钥打码）
[] archiverctl check-identity    # 「user_id 为什么是 null」的专门诊断
[] archiverctl verify-bucket     # 桶读写一遍（会写一个测试对象再删）
[] archiverctl logs 100          # 最近 100 行 journal
[] archiverctl tail              # 跟随
[] archiverctl smoke             # 打一个假请求验证透传 + 归档链路
[] archiverctl version
[] archiverctl unwrap 容器.jsonl.gz   # 把桶里拉下来的容器还原成「一行一条 JSON」，不需要 zcat/jq
[] curl -s <对象URL> | archiverctl unwrap -   # 直接从桶读
```

`status` 里那行聚合（`archiverctl status`）长这样：`聚合: 模式 session ≤100条/容器 ≤4MB 最多等 120000ms`，
以及运行时的 `containers / records / groups_in_flight / oldest_wait_ms`。
**开着聚合时 `pending` 非空是常态**（在等凑满一个容器），别当积压；只有 `oldest_wait_ms` 明显超过
`max_age_ms`（status 会自己打一条警告）才是真堵住了 —— 十有八九是桶在报错，看 `upload_errors` 和 `upload_retry`。

控制类（会动东西）：

```bash
[改] archiverctl pause    # 应急：把入口还原成直连 sub2api 并 reload。sub2api 本身不重启，一秒都不停
[改] archiverctl resume   # 接回来。pause 期间没归档的就是没归档了；spool 里没传完的会继续传
```

`archiverctl` 找配置的顺序：`$ARCHIVER_CONFIG` → `/etc/sub2api-archiver/archiver.env` → `<prefix>/archiver.env`。
配置文件在别处就 `export ARCHIVER_CONFIG=/path/to/archiver.env`。

> 一个小坑：`status` / `verify-bucket` / `check-identity` 会读配置文件，但 **`stats` 不会**（它直接跑
> `archiver.mjs --stats`，用的是环境变量里的默认 spool 路径）。当初装的时候改过 `--spool`，这条要这么跑：
> `( set -a; . /etc/sub2api-archiver/archiver.env; set +a; archiverctl stats )`

---

## 7. 迁移到另一台 sub2api 服务器

### 7.1 三种「迁移」的边界，先想清楚是哪种

| 你想搬的东西 | 怎么搬 |
|---|---|
| 程序 + 配置模板 | `git clone https://github.com/wangbhan/sub2api-archiver.git /opt/sub2api-archiver`（干净、日后升级就是 `git pull`，但**仓库里没有桶凭据**，要重填一次）<br>或 `scp -r /opt/sub2api-archiver newhost:/opt/` → 新机跑 `install.sh`（自带 `archiver.env`，可 `--import-env` 继承） |
| **代码更新**（已经在跑的机器） | 那台机器上 `cd /opt/sub2api-archiver && git pull --ff-only && node tests/regress.mjs && sudo ./install.sh --apply`，最后**由你** `systemctl restart`。见 §8.1 |
| **桶凭据**（不想重填） | `install.sh --import-env /path/to/old/archiver.env`（凭据不上命令行，只继承 `ARCHIVER_BUCKET_*`）。运行配置在 `/etc`，`scp -r` 拷的是 `/opt`，**不会自动带上凭据**（例外见 §3.5） |
| 已归档的数据 | **不用搬**，都在桶里。只有「老机器要下线了、`pending/` 里还有没传完的」才需要搬 spool（§7.4） |
| 老机器的入口接线 | 老机器上 `archiverctl pause`（或 `uninstall.sh --apply --reload`）还原，别让两台机器同时归档同一个入口 |

### 7.2 新机完整流程

```bash
# ── 旧机器 ──
[] cd /opt/sub2api-archiver && node tests/regress.mjs          # 确认你要拷的这份代码是好的
[] sudo cp /etc/sub2api-archiver/archiver.env /tmp/import.env && sudo chmod 600 /tmp/import.env
[] scp /tmp/import.env newhost:/tmp/import.env && ssh newhost 'sudo chmod 600 /tmp/import.env'
[] ls /var/lib/sub2api-archiver/spool/pending | wc -l                          # 没传完的先数一下，>0 且老机器要下线才走 §7.4

# ── 新机器 ──
[] scp -r oldhost:/opt/sub2api-archiver /opt/     # 或 git clone https://github.com/wangbhan/sub2api-archiver.git /opt/sub2api-archiver
                                                   #   （clone 的话 /tmp/import.env 这一步就是必须的：仓库不带凭据）
[] cd /opt/sub2api-archiver && node tests/regress.mjs          # 新机 Node/文件系统自检  期望 195/0
[] sudo ./install.sh --import-env /tmp/import.env              # 只探测，核对打印
```

**核对 `install.sh` 探测出来的三件事**，这是迁移里唯一真正会出错的地方：

1. **上游地址**：探测出来会打 `自动探测到上游: http://127.0.0.1:3000   (候选: …)`，显式指定则打
   `上游（显式指定）: …`。注意 3000 是 **sub2api**，3010 是 archiver 自己的监听端口，别搞反。
   端口不对就 `--upstream http://127.0.0.1:<真实端口>`。
   sub2api 不在本机（远程/内网另一台）也必须显式给。
2. **监听端口没被占**：新机上 3010 可能已经有别的进程。换 `--listen 127.0.0.1:3011`（接线会用同一个值，不用手工改 Caddyfile）。
3. **sub2api 日志路径**：`探测到 sub2api 日志: …`。没探到就 `--sub2api-log /真实路径`，或明确不要身份 `--no-identity`。

```bash
[改] sudo ./install.sh --apply --import-env /tmp/import.env
[] sudo rm -f /tmp/import.env                                   # 别忘了删临时凭据副本
[] ./archiverctl check-identity                                 # 应打 state:tailing + 一条真 user_id 样本
[] ./archiverctl verify-bucket
[改] sudo ./install.sh --reload                                 # 起服务 + 平滑 reload 入口
[] ./archiverctl status
```

> **`--apply` 遇到已存在的 `/etc/sub2api-archiver/archiver.env` 只打印差异、不覆盖** —— 也就是说新机如果
> 以前装过（或你试跑过一次 `--apply`），`--import-env` 传进来的凭据根本不会落地。
> 要么手工 `sudo vi` 补上，要么 `--apply --force-config` 整体重写（它会沿用现有文件里的桶凭据、并先落一个
> `archiver.env.bak.*` 备份，但**其它项会被重置成探测值** —— 细节见 §8.1）。
> 拿不准就先 `[] sudo ./install.sh`（dry-run）看那段 diff 怎么写的 —— 它对比的就是「将要写的」和「现在这份」。

多机共用一个桶是支持的（对象名里带 `ARCHIVER_HOSTNAME`，图片按内容寻址不会互相踩），
但**每台机器的 `ARCHIVER_HOSTNAME` 要唯一**：

```bash
[改] printf '\nARCHIVER_HOSTNAME=backup-01\n' | sudo tee -a /etc/sub2api-archiver/archiver.env
[改] sudo systemctl restart sub2api-archiver
```

### 7.3 迁移后必查（新机器最容易悄悄不对的几项）

```bash
[] ./archiverctl status                       # 身份那行不能是 state:missing
[] curl -s 127.0.0.1:3010/__archiver/info | head -c 300
[] aws --endpoint-url ... s3 ls s3://<桶>/<prefix>/ --recursive | tail    # 真有新对象吗
[] journalctl -u sub2api-archiver --since '-10 min' | grep -ac archived
```

- **`source`/`provider` 判得不准** → 新机器的客户端组合不一样（比如多了个没见过的 UA）。功能没问题，
  想细分就改 `classifyClient` 的信号表。
- **`user_id` 全 null** → 99% 是日志路径没映射出来（容器尤其常见）。`archiverctl check-identity` 直接告诉你。
- **入口不是 Caddy** → 见 §8.5。

### 7.4 把没传完的 spool 也带走（可选）

只有一种情况需要：**老机器要下线了**，`pending/` 里还有没传进桶的对象 —— 机器一关，这些请求就永远归档不上了。
老机器继续开着的话什么都不用做，它会自己重试到传完。两台机器指向**同一个桶**时也不必搬（谁传到都是同一份数据）。

```bash
# 建议新机 archiver 还没起的时候做；万一已经在跑了也没关系 —— 同名对象 PUT 是幂等覆盖，不会存两份
[改] tar czf - -C /var/lib/sub2api-archiver spool | ssh newhost 'tar xzf - -C /var/lib/sub2api-archiver'
[改] sudo chown -R root:root /var/lib/sub2api-archiver/spool && sudo chmod -R 700 /var/lib/sub2api-archiver/spool
```

服务启动时会自己扫 `pending/` 继续传，不用做什么特殊动作。没开聚合时传成功后对象名不变 →
落在**按名字里时间戳算出的那一天的分区**（不是搬迁当天），历史日期不会乱。
开聚合时搬的是**单条记录文件**（聚合只在上传侧，落盘形状和 v1.2 一模一样），新机会按自己的会话重新分组打包；
容器名是「成员文件名集合」的哈希，同一批成员不管在哪台机器打出来都是同一个名字 → 就算两边同时在传同一批，也是幂等覆盖。
`pending/` 里的文件**别手工改名**（分组键、日期分区、去重都靠文件名里那 8 位时间戳和 UUID）。

### 7.5 老机器收尾

```bash
[改] sudo ./archiverctl pause            # 入口直连 sub2api，归档停止，sub2api 不重启
# 或者彻底卸掉：
[] sudo ./uninstall.sh                    # 先看计划
[改] sudo ./uninstall.sh --apply --reload  # 还原 Caddyfile + 停服务 + 删 unit；配置和 spool 保留
[改] sudo ./uninstall.sh --apply --reload --purge   # 连配置和 spool 一起删（桶里的对象永远不删）
```

---

## 8. 升级、回滚、特殊入口

### 8.1 升级（比如 v1.2.0 → v1.3.0）

```bash
# 旧版本目录留一份（v1.3.0 的包里已经有 backups/）
[] sudo cp -a /etc/sub2api-archiver/archiver.env /root/archiver.env.bak.$(date +%F)
[] cd /opt/sub2api-archiver && git pull --ff-only      # 或 scp -r 旧机器:/opt/sub2api-archiver /opt/
[] node tests/regress.mjs                              # 195/0 再往下走
[] sudo ./install.sh                                   # dry-run，看 diff：新版本会多出 ARCHIVER_IDENTITY_*/ARCHIVER_IMAGE_*/ARCHIVER_BATCH_*
[改] sudo ./install.sh --apply                          # 只落文件，不重启、不 reload 入口
[] ./archiverctl check-identity
[改] sudo systemctl restart sub2api-archiver           # ← 这条由你执行
[] ./archiverctl status
```

> **1.2.0 → 1.3.0 有一个默认值翻转，重启后就生效，不看这段容易懵：**
> 上传聚合默认是 `session`。升级后桶里的对象从 `<prefix>YYYY/MM/DD/*.json.gz` 变成
> `<prefix>batches/YYYY/MM/DD/*_b….jsonl.gz`，一个对象里是多条记录（JSONL）。
> 三件事自查一下：① 下游有没有脚本/BI 在按老 key 模式抓对象（有就得跟着改，或用 `zcat | jq` 读容器）；
> ② COS 生命周期规则补上 `<prefix>batches/*`；③ 桶里「最新一条」会比现在晚约 `ARCHIVER_BATCH_MAX_AGE_MS`（默认 120s）。
> 想先保持原样，在 `/etc/sub2api-archiver/archiver.env` 里加一行 `ARCHIVER_BATCH_MODE=off` 再重启，
> 之后随时可以删掉这行打开（`install.sh --batch off` 也会写这一行）。老对象不受影响，照常能读。

**入口不用 reload** —— 接线（谁指向 3010）没变，只有 archiver 自己的实现变了。

已存在的 `/etc/.../archiver.env` **不会被 `--apply` 覆盖**，所以新版本多出来的配置项不会自动出现在文件里 ——
它们走**代码内的默认值**（默认就是推荐值）。本机正是这个状态：env 里没有 `ARCHIVER_IDENTITY_*` / `ARCHIVER_IMAGE_*`，
但 `archiverctl status` 显示关联在跑、图片在抽，就是这个道理。

想把新项**显式落进文件**（便于以后审阅/审计），两条路：

```bash
# A. 只补新键，其它一个字不动（最稳，手工追加即可）
[改] printf '\nARCHIVER_IDENTITY_ENABLED=true\nARCHIVER_IMAGE_STORE=extract\n' | sudo tee -a /etc/sub2api-archiver/archiver.env
[改] sudo systemctl restart sub2api-archiver

# B. 用探测结果整体重写
[] sudo cp -a /etc/sub2api-archiver/archiver.env /root/archiver.env.bak.$(date +%F)
[改] sudo ./install.sh --apply --force-config      # 会先备份成 archiver.env.bak.<UTC 时间戳>
```

> `--force-config` **不会**抹掉桶凭据（它会自动沿用现有配置里的 `ARCHIVER_BUCKET_*`），覆盖前也会先写一个
> `archiver.env.bak.20260912-121251` 这样的备份。但它**确实会把你手工调过的其它项重置成探测值** ——
> 所以 B 之前先跑一次不带 `--force-config` 的 dry-run，看那段 diff 会不会吃掉你在意的东西。

### 8.2 回滚

```bash
[] sudo cp /opt/sub2api-archiver/backups/archiver.mjs.bak.v112.* /opt/sub2api-archiver/archiver.mjs
[改] sudo systemctl restart sub2api-archiver
[] archiverctl version && curl -s 127.0.0.1:3010/__archiver/info | head -c 200
```

新版写进桶的记录（`schema_version: 2`）老版解析器读得了吗 —— 读得了，v2 只加字段不改名不删字段；
但 v1 的老记录没有 `identity{}` / `images{}` 和那组顶层字段，下游查询要容错。

### 8.3 停服务（临时）

```bash
[改] sudo systemctl stop sub2api-archiver
```

**这只在入口已经配好 `lb_policy first` + 健康检查时安全**（Caddy 会自动直连 sub2api）。
如果你的入口只支持单个 upstream 且写死指向 archiver，那 stop = 全站 5xx —— 那种情况下先用 `archiverctl pause` 改接线。

### 8.4 让 sub2api 不受影响的前提下重启它

archiver 会透明重连，sub2api 重启期间请求返 502/503 并被记录为失败响应。不需要为 sub2api 重启做任何 archiver 侧动作。

### 8.5 入口不是 Caddy / nginx

手工把 upstream 指到 `127.0.0.1:3010`，两条**必须**保留，否则流式响应会卡：

- **关掉响应缓冲**：Caddy `flush_interval -1`；nginx `proxy_buffering off`；Traefik/HAProxy 同理
- **失败就退回 sub2api**：Caddy `lb_policy first` + `health_uri /health`；nginx 把两者写进同一个 upstream 组
  + `proxy_next_upstream error timeout http_502 http_503 http_504`；`proxy_http_version 1.1` + `Connection ""`
- 长流式：`proxy_read_timeout 3600s`（nginx）

> ⚠️ Caddy 的坑：**不要**配 `unhealthy_status` / `fail_duration`。LLM 网关正常业务就会返 4xx/5xx
> （余额不足、上游报错），一配就把唯一的 upstream 标成不健康 → 全站 502。

---

## 9. 故障排查

先看这三条，多数问题在这里就定位了：

```bash
[] archiverctl status                       # 哪一行是红的
[] archiverctl check-identity               # user_id 相关
[] journalctl -u sub2api-archiver --since '-30 min' --no-pager | grep -aE 'warn|error'
```

| 症状 | 查什么 | 根因与解法 |
|---|---|---|
| **只有 `count_tokens` 缺 `user_id`** | `journalctl … \| grep -aE ' user=- '` 里的 `path=`；记录里 `identity.resolution` | **正常，别修。** sub2api 对 `/v1/messages/count_tokens` 不走网关身份检查那条路径，日志里本来就没有身份行 → `resolution: no_identity_line`（键查到了，行里没有 `user_id`）。全店只有它缺，恰恰说明关联是好的 |
| 个别请求缺 `user_id`（非 count_tokens） | `identity.resolution` = `not_indexed` | 身份行比建树晚到。代码里已经内置一次「等 400ms → 重新读日志 → 再查」的补救，所以还报 `not_indexed` 就是**真的晚了 400ms 以上**（机器忙 / `ARCHIVER_IDENTITY_POLL_MS` 偏大 / 日志文件巨大且读不动）。`session_id` / `identity.user_key` 仍可用（不依赖日志），偶发不用管；成片出现再看下面两行 |
| 记录里 `user_id` 恒 null | `check-identity` 的 `state` | `missing`/`unreadable` → 路径不对（容器最常见，看挂载源）→ `install.sh --apply --sub2api-log /真实路径`。确认不要身份就 `--no-identity`，别留着一直 warn |
| 同上，但 `state: tailing` | `misses` 高、`bad_lines` 高 | sub2api 日志格式不是 zap console（`<ts>\tLEVEL\t<src>\t<msg>\t{json}`）→ 只能贴日志样本改解析器。或日志级别被打成 warn 以上，身份行本来就不打 |
| `identity_resync_tail` 反复出现 | `resynced` 计数 | 桶长期不可用/机器太慢，读日志追不上 → 会跳回尾部，旧请求 join 不上。修上传或调大 `ARCHIVER_IDENTITY_INDEX_BYTES` |
| 桶里 `images/` 对象一直不清理 | 生命周期规则 | 规则若只匹配 `*.json.gz`，图片对象**永不过期**（没那个后缀）→ 补一条 `<prefix>images/*`。开了聚合后同理要覆盖 `<prefix>batches/*`（后缀是 `.jsonl.gz`） |
| **桶里最新一条比现在晚 2 分钟** | `status` 的 `oldest_wait_ms`、`ARCHIVER_BATCH_MAX_AGE_MS` | **开着聚合就是正常的**，是 `MAX_AGE` 在等凑满容器，不是坏了。急着看数据：`ARCHIVER_BATCH_MAX_AGE_MS=0`（每轮扫到就传，仍然按会话打包）或 `=10000`。只有 `oldest_wait_ms` 明显超过 `max_age_ms`（status 自己会打警告）才是真堵住 |
| `pending` 一直非空、但 `uploads`/`batch_records` 在涨 | journal 里 `batch_uploaded` | 也是正常：会话还没凑满就会有一批在等着。判据是**总数在动** + `dead/` 是空的 |
| journal 有 `batch_build_failed` | 同行 + 紧邻的 `spool_write_failed` | 拼容器时读/gunzip 出错（磁盘、权限、文件被截断）。这一组不加退避计数，下一轮会重来；持续出现就是本地 spool 或磁盘有问题，`--batch off` 可退回逐个传排查 |
| `upload_errors` 涨、`pending` 堆 | journal 里 `upload_retry` / `upload_moved_to_dead` | 403→region/凭据；`EntityTooLarge`→桶策略；网络→`uploadTimeoutMs`。`dead/` 里的对象是重试耗尽的，可 `mv` 回 `pending/` 再传。开聚合后这两行日志带的是 `group=s:<会话>`（退避记在组上，不按文件名），一整组成员一起进 `dead/`、一起重试 |
| `pending` 快满 20GB | `spool_pruned` | 桶写不进去或被清空了还在产流量。先恢复上传；否则临时调大 `ARCHIVER_MAX_SPOOL_BYTES`（磁盘要够） |
| 流式响应卡住/要等结束才出 | 入口配置 | 没关响应缓冲。见 §8.5 |
| 全站 502 | `systemctl is-active`；Caddy 配置 | archiver 起不来且入口只有一个 upstream。急救：`archiverctl pause` 或 `systemctl stop sub2api-archiver` + 手工把入口指回 3000 |
| 请求体很大但 `summary`/`images` 空 | `request.truncated` | 超 `ARCHIVER_MAX_BODY_BYTES` → JSON 解析不了，图片仍会按 `raw_scan` 数出来、`images.mode` 就是 `raw_scan`。要更完整就调大上限（内存预算也跟着涨） |
| `meta_only` 记录变多 | `budget_used` vs `captureBudgetBytes` | 内存预算不够 → 调大 `ARCHIVER_CAPTURE_BUDGET_BYTES` 或减小 `MAX_BODY_BYTES`/`ARCHIVE_CONCURRENCY` |
| archiver 起不来，unit 报 `status=1/FAILURE` | `journalctl -u sub2api-archiver -n 50` | 配置缺 `EnvironmentFile` 里的项 / 正则编译失败 / 端口被占。`--check` 能复现大部分 |
| `node: --zstd is not allowed` 之类 | `node -v` | Node < 22 时 zstd 压缩的响应不能解压（会退回不解压并存原始字节）→ 升 Node ≥ 22 |

### 日志事件名对照（journal 里会出现的）

| 事件 | 级别 | 意思 |
|---|---|---|
| `archiver_listening` | info | 起来了，带 listen/upstream/spool/bucket/注入/图片模式/聚合模式（`off` 或 `session(≤N条/≤KB/等MSms)`） |
| `listen_failed` | **fatal** | 端口被占或绑不上，**进程直接退出** → unit 会进重启循环。`ss -lntp \| grep 3010` 看谁占了 |
| `shutting_down` | info | 收到 SIGTERM/SIGINT，在把 in-flight 收尾（`TimeoutStopSec=15`，别以为卡住了） |
| `stats` | info | 每 60s 一行的汇总计数（journal 里 grep `stats` 就能看趋势） |
| `upstream_autodetected` / `upstream_autodetect_unconfirmed` | info / warn | 探测结果 / 探测不出来的兜底 |
| `archived` | info | 一条记录写完本地 spool（带 id、path、status、耗时、用户、会话、图片数）。**这条不代表进桶了** |
| `uploaded` | info | 一个对象进桶成功（未开聚合 / 图片 / 认不出会话的记录） |
| `batch_uploaded` | info | 一个容器进桶成功，带 `key` `records=N` `raw_bytes` `bytes`。**桶里有没有新数据看这条** |
| `batch_build_failed` | warn | 拼容器时读文件或 gunzip 抛错（本地 spool/磁盘问题）。整组本轮不传，下一轮重来，不计退避 |
| `bucket_not_configured` | warn | 没配桶 → 只落本地 |
| `upload_retry` / `upload_loop_error` | warn / error | 上传重试 / 循环出错（聚合下带 `group=` 而不是 `file=`） |
| `upload_moved_to_dead` | error | 重试耗尽进 `dead/` |
| `spool_write_failed` / `spool_pruned` | error | 本地写失败 / 超上限丢最老 |
| `identity_disabled` | info | 明确关了关联（`user_id` 将为 null） |
| `identity_tailing` | info | 开始追日志，带 path/poll/backfill |
| `identity_log_not_found` / `identity_log_missing` / `identity_log_unreadable` / `identity_read_failed` | warn | 探不到 / 显式路径不存在 / 读不了 / IO 抛错（**容器部署看 hint 里的 `docker inspect`**） |
| `identity_log_probe_recovered` | info | 之前没有的日志后来出现了，自动开始读 |
| `identity_resync_tail` | warn | 追不上，跳回尾部 |
| `images_disabled` / `images_store_forced_census` | warn | 图片功能关了 / 合规模式下 `extract` 被强制退回 `census` |
| `archive_failed` | error | 建树出错（不影响透传，那条请求没记录） |
| `uncaught` / `unhandled_rejection` | error | 兜底捕获，进程不会因单个请求崩 |

---

## 10. 一份「上线自查」清单（照抄可用）

```bash
cd /opt/sub2api-archiver
node tests/regress.mjs                                    # ① 必须 195 通过 0 失败
sudo ./install.sh                                          # ② 核对上游 / 端口 / 日志路径 / 聚合模式
sudo ./install.sh --apply                                  # ③ 落文件（不重启任何东西）
./archiverctl check-identity                               # ④ 期望 state:tailing + 一条真 user_id
./archiverctl verify-bucket                                # ⑤ 桶通
sudo systemctl restart sub2api-archiver                    # ⑥ 入口没变就不需要 caddy reload
./archiverctl status                                       # ⑦ 身份/图片/聚合三行都得有数
journalctl -u sub2api-archiver --since '-5 min' | grep -a archived | tail -3
journalctl -u sub2api-archiver --since '-10 min' | grep -a batch_uploaded | tail -3   # ⑧ 容器真的进桶了
```

⑧ 拿到那个 key 后拉回来数一遍条数（`records=` 应该等于行数）：

```bash
[] curl -s "<对象URL>" -o /tmp/b.jsonl.gz && archiverctl unwrap /tmp/b.jsonl.gz | wc -l
```

再抽一条桶里的新记录核对：`schema_version: 2`、那 9 个顶层字段、`identity.matched_on`、
带图请求的 `images.refs[].key` 能 GET 回原图、抽过图的主记录体积明显变小。

---

## 11. 安全注意

- 配置文件 **0600**、spool **0700**、unit `UMask=0077` + `NoNewPrivileges` + `ProtectSystem=full` + `PrivateTmp`。
- `authorization` / `x-api-key` 等只存 sha256 前缀。想连头原文一起存要显式开 `ARCHIVER_NO_REDACT=true`。
- 默认只归档模型网关路径；`/api/auth/login` 这类管理路径不记 body。
- 归档里含**用户完整 prompt** → 谁都能查这个桶，就等于谁都能读全部对话。桶侧最小权限 + 加密 + 生命周期。
- 开了聚合之后，**一个容器对象 = 那个会话的整段对话**（默认上限 100 条 / 4MB 解压后）。
  所以一个预签名 URL 泄露出去，暴露面从「一条请求」变成「一整段会话」：桶必须保持私有，别给 `batches/` 开公共读，
  预签名 URL 用短有效期。
- `uninstall.sh` 不删桶里的对象；要清数据得自己去桶上配过期规则 —— 三个前缀都要覆盖：
  `<prefix>*.json.gz`（老样式/未开聚合）、`<prefix>batches/*`（容器，后缀是 `.jsonl.gz`）、`<prefix>images/*`。
  只写第一条规则的话，图片和容器**永不过期**。
- **版本库里只有代码，没有凭据。** `archiver.env` / `archiver.env.next` / `backups/` / 渲染好的 unit 全在 `.gitignore` 里，
  但 `git add -A` 之前还是看一眼 `git status`（这个仓库的 `.gitignore` 挡不住你手工 `git add -f`）。
- 端口只绑 `127.0.0.1`。真要跨机部署 sub2api、必须让 archiver 监听非回环地址时，`install.sh` 会当场警告 ——
  那时防火墙/安全组必须挡住 3010。
