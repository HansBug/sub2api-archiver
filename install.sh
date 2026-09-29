#!/usr/bin/env bash
# sub2api 请求归档器安装脚本 —— 在任何跑着 sub2api 的 Linux 服务器上通用。
#
#   ./install.sh                 # 只探测 + 把文件装进 prefix，打印计划，不碰任何系统状态
#   sudo ./install.sh --apply    # 再写 /etc 配置、systemd unit、并把 Caddyfile 接上（自动 validate）
#   sudo ./install.sh --reload   # 在 --apply 之上：daemon-reload + enable/start archiver + 平滑 reload 入口
#
# 默认不 --apply/--reload 是故意的：sub2api 在生产上跑着，先让它把要改的东西看清楚。
# 迁移到新机器： scp -r /opt/sub2api-archiver newhost:/opt/ && ssh newhost '/opt/sub2api-archiver/install.sh --reload'
set -Eeuo pipefail

SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VERSION="$(cat "$SRC/VERSION" 2>/dev/null || echo dev)"

PREFIX="/opt/sub2api-archiver"
CONFIG="/etc/sub2api-archiver/archiver.env"
SPOOL="/var/lib/sub2api-archiver/spool"
LISTEN_HOST="127.0.0.1"
LISTEN_PORT="3010"
CADDYFILE="/etc/caddy/Caddyfile"
UNIT_DIR="${ARCHIVER_UNIT_DIR:-/etc/systemd/system}"
INGRESS="auto"
UPSTREAM_ARG="auto"
EXTRA_CANDIDATES=""
NODE_ARG=""
RUN_USER="root"
IMPORT_ENV=""
BUCKET_ENDPOINT="https://cos.ap-guangzhou.myqcloud.com"
BUCKET_REGION="ap-guangzhou"
BUCKET_NAME="REPLACE-bucket-REPLACE-APPID"
BUCKET_PREFIX="sub2api-requests/"
BUCKET_ACCESS_KEY="REPLACE-SecretId"
BUCKET_SECRET_KEY="REPLACE-SecretKey"
BUCKET_PATH_STYLE="false"
MAXOLD_ARG=""
IDENTITY_ENABLED="true"
SUB2API_LOG="auto"
IMAGE_STORE="extract"
BATCH_MODE="session"
UNIT="sub2api-archiver"
APPLY=0
RELOAD=0
FORCE_CONFIG=0
CADDY_CHANGED=0
NEW_CONFIG=0

say() { printf '\033[1;36m==>\033[0m %s\n' "$*"; }
ok() { printf '\033[1;32m  ok\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m  !!\033[0m %s\n' "$*"; }
die() { printf '\033[1;31m  xx\033[0m %s\n' "$*" >&2; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

usage() {
  cat <<'EOF'
用法: install.sh [选项]
  --upstream URL|auto     sub2api 地址（默认 auto：docker/systemd/配置/端口探测）
  --listen PORT|HOST:PORT archiver 监听地址，默认 127.0.0.1:3010
  --prefix DIR            安装目录，默认 /opt/sub2api-archiver
  --config FILE           配置文件，默认 /etc/sub2api-archiver/archiver.env（已存在不覆盖）
  --spool DIR             本地 spool 目录，默认 /var/lib/sub2api-archiver/spool
  --node PATH             指定 node（>=20），默认自动找
  --ingress KIND          caddy|nginx|none，默认 auto
  --caddyfile PATH        默认 /etc/caddy/Caddyfile
  --user NAME             systemd 运行用户，默认 root
  --unit NAME             systemd unit 名，默认 sub2api-archiver
  --unit-dir DIR          unit 安装目录，默认 /etc/systemd/system（测试用；systemctl 只认默认目录）
  --max-old-space MB      node 堆上限，默认按物理内存 15%（768~3072）
  --sub2api-log PATH|auto|off
                            sub2api 日志路径（用来换 user_id/session_id）；默认 auto 探测
  --no-identity             彻底关闭身份关联（记录里 user_id 恒为 null，也不注入 x-request-id）
  --images extract|census|off
                            图片：抽出成独立对象(默认) / 只统计 / 不做
  --batch session|window|off
                            上传聚合：按会话打成一个容器对象(默认) / 不分会话 / 一条一个对象
  --import-env FILE         从旧机器的 archiver.env 继承桶配置（凭据不上命令行）
  --force-config            覆盖已存在的配置文件
  --apply                   写系统文件（配置、unit、Caddyfile 接线）
  --reload                  隐含 --apply，并启动/重启服务 + 平滑 reload 入口
  -h, --help                看这个
EOF
}

set_listen() { # "PORT" 或 "HOST:PORT"（HOST 可以是 [::1]）
  local v="$1"
  case "$v" in
    *[!0-9]*) ;;  # 含非数字 → 当作 HOST:PORT
    *) LISTEN_HOST="127.0.0.1"; LISTEN_PORT="$v"; return 0 ;;
  esac
  case "$v" in
    *:[0-9]*) LISTEN_HOST="${v%:*}"; LISTEN_PORT="${v##*:}" ;;
    *) echo "--listen 要写成 PORT 或 HOST:PORT（收到 $v）" >&2; exit 1 ;;
  esac
}

while [ $# -gt 0 ]; do
  a="$1"; shift
  case "$a" in
    --upstream) UPSTREAM_ARG="$1"; shift ;;
    --upstream=*) UPSTREAM_ARG="${a#*=}" ;;
    --listen) set_listen "$1"; shift ;;
    --listen=*) set_listen "${a#*=}" ;;
    --prefix) PREFIX="$1"; shift ;;
    --prefix=*) PREFIX="${a#*=}" ;;
    --config) CONFIG="$1"; shift ;;
    --config=*) CONFIG="${a#*=}" ;;
    --spool) SPOOL="$1"; shift ;;
    --spool=*) SPOOL="${a#*=}" ;;
    --node) NODE_ARG="$1"; shift ;;
    --node=*) NODE_ARG="${a#*=}" ;;
    --ingress) INGRESS="$1"; shift ;;
    --ingress=*) INGRESS="${a#*=}" ;;
    --caddyfile) CADDYFILE="$1"; shift ;;
    --caddyfile=*) CADDYFILE="${a#*=}" ;;
    --user) RUN_USER="$1"; shift ;;
    --user=*) RUN_USER="${a#*=}" ;;
    --max-old-space) MAXOLD_ARG="$1"; shift ;;
    --max-old-space=*) MAXOLD_ARG="${a#*=}" ;;
    --import-env) IMPORT_ENV="$1"; shift ;;
    --import-env=*) IMPORT_ENV="${a#*=}" ;;
    --candidates) EXTRA_CANDIDATES="$1"; shift ;;
    --candidates=*) EXTRA_CANDIDATES="${a#*=}" ;;
    --unit) UNIT="$1"; shift ;;
    --unit=*) UNIT="${a#*=}" ;;
    --unit-dir) UNIT_DIR="$1"; shift ;;
    --unit-dir=*) UNIT_DIR="${a#*=}" ;;
    --sub2api-log) SUB2API_LOG="$1"; shift ;;
    --sub2api-log=*) SUB2API_LOG="${a#*=}" ;;
    --no-identity) IDENTITY_ENABLED=false; SUB2API_LOG=off ;;
    --images) IMAGE_STORE="$1"; shift ;;
    --images=*) IMAGE_STORE="${a#*=}" ;;
    --batch) BATCH_MODE="$1"; shift ;;
    --batch=*) BATCH_MODE="${a#*=}" ;;
    --force-config) FORCE_CONFIG=1 ;;
    --apply) APPLY=1 ;;
    --reload) APPLY=1; RELOAD=1 ;;
    -h|--help) usage; exit 0 ;;
    *) die "未知参数: $a（--help）" ;;
  esac
done

say "sub2api-archiver $VERSION 安装"

# ── 1. node（唯一硬依赖）────────────────────────────────────────────────────
find_node() {
  local c
  for c in "$NODE_ARG" "$(command -v node 2>/dev/null || true)" /usr/local/bin/node /usr/bin/node \
           /opt/node/bin/node "$HOME"/.nvm/versions/node/*/bin/node; do
    [ -n "$c" ] && [ -x "$c" ] || continue
    if "$c" -e 'process.exit(process.versions.node.split(".")[0]>=20?0:1)' 2>/dev/null; then printf '%s\n' "$c"; return 0; fi
  done
  return 1
}
NODE="$(find_node || true)"
[ -n "$NODE" ] || die "找不到 Node >= 20。先装一个（nodejs.org / nvm install 22 / apt install nodejs）再重跑。本归档器零 npm 依赖。"
ok "node: $NODE ($("$NODE" -v))"

# ── 2. sub2api 上游 ─────────────────────────────────────────────────────────
CANDS="$EXTRA_CANDIDATES"
add_cand() {
  case "$1" in *:*) : ;; *) return 0 ;; esac
  CANDS="${CANDS:+$CANDS,}$1"
}
if [ "$UPSTREAM_ARG" != auto ] && [ -n "$UPSTREAM_ARG" ]; then
  UPSTREAM="$UPSTREAM_ARG"
  case "$UPSTREAM" in http*) : ;; *) UPSTREAM="http://$UPSTREAM" ;; esac
  ok "上游（显式指定）: $UPSTREAM"
else
  if have docker; then
    for cid in $(docker ps --format '{{.ID}} {{.Names}}' 2>/dev/null | awk 'tolower($2) ~ /sub2api|sub2/ {print $1}'); do
      for p in $(docker inspect -f '{{range $k, $v := .NetworkSettings.Ports}}{{if $v}}{{(index $v 0).HostPort}} {{end}}{{end}}' "$cid" 2>/dev/null); do
        add_cand "127.0.0.1:$p"
      done
    done
  fi
  if have systemctl; then
    for p in $(systemctl show -p Environment --value "$UNIT" sub2api 2>/dev/null | grep -oE 'SERVER_PORT=[0-9]+' | cut -d= -f2); do
      add_cand "127.0.0.1:$p"
    done
  fi
  for f in /root/sub2api/deploy/.env /opt/sub2api/deploy/.env /etc/sub2api/.env \
           /etc/sub2api/config.yaml /root/sub2api/deploy/config.yaml /opt/sub2api/deploy/config.yaml; do
    [ -f "$f" ] || continue
    for p in $(grep -oE '^(SERVER_PORT|PORT|server_port)[[:space:]]*[:=][[:space:]]*[0-9]+' "$f" 2>/dev/null | grep -oE '[0-9]+$'); do
      add_cand "127.0.0.1:$p"
    done
    for p in $(awk '/^[[:space:]]*server:/{s=1;next} s && /^[^[:space:]]/{s=0} s && /^[[:space:]]+port:/{gsub(/[^0-9]/,""); if ($0) print}' "$f" 2>/dev/null); do
      add_cand "127.0.0.1:$p"
    done
  done
  add_cand "127.0.0.1:3000"; add_cand "127.0.0.1:8080"; add_cand "127.0.0.1:8000"; add_cand "127.0.0.1:3001"
  CANDS="$(printf '%s' "$CANDS" | tr ',' '\n' | grep -v ":${LISTEN_PORT}\$" | awk 'NF && !seen[$0]++' | paste -sd, - || true)"
  [ -n "$CANDS" ] || CANDS="127.0.0.1:3000"
  UPSTREAM="$(ARCHIVER_UPSTREAM_CANDIDATES="$CANDS" "$NODE" "$SRC/archiver.mjs" --detect-upstream 2>/dev/null | tail -1 || true)"
  case "$UPSTREAM" in
    http://*) : ;;
    *) UPSTREAM="http://${CANDS%%,*}" ;;
  esac
  warn "自动探测到上游: $UPSTREAM   (候选: $CANDS)"
  warn "  ↑ 请核对；不对就重跑加 --upstream http://127.0.0.1:<真实端口>"
fi
UPSTREAM_HP="${UPSTREAM#http://}"
UPSTREAM_HP="${UPSTREAM_HP%/}"

# ── 2.5 sub2api 日志（只读它换 user_id，不查库、不动 sub2api）────────────────
case "$IMAGE_STORE" in
  extract | census | off) : ;;
  *) die "--images 只能是 extract|census|off（收到 $IMAGE_STORE）" ;;
esac
case "$BATCH_MODE" in
  session | window | off) : ;;
  *) die "--batch 只能是 session|window|off（收到 $BATCH_MODE）" ;;
esac
if [ "$BATCH_MODE" = off ]; then
  warn "--batch off：一条记录一个 PUT（agent 类客户端一次对话就是几十个对象，桶请求费会明显高）"
fi
LOG_FINAL=""
if [ "$IDENTITY_ENABLED" != true ]; then
  warn "--no-identity：不读 sub2api 日志、不注入 x-request-id，记录里 user_id 恒为 null"
  LOG_FINAL="off"
elif [ "$SUB2API_LOG" = off ]; then
  warn "--sub2api-log off：保留会话/来源等字段，但 user_id 恒为 null"
  LOG_FINAL="off"
elif [ "$SUB2API_LOG" != auto ] && [ -n "$SUB2API_LOG" ]; then
  if [ -r "$SUB2API_LOG" ]; then
    ok "sub2api 日志（显式指定）: $SUB2API_LOG"
    LOG_FINAL="$SUB2API_LOG"
  else
    # 显式指定就不再自动探测了（这是显式的语义）；写进配置并说清楚后果
    warn "--sub2api-log $SUB2API_LOG 现在读不到：照样写进配置，但启动后 user_id 会是 null 并持续打 identity_log_missing"
    warn "  确认容器里的映射： docker inspect -f '{{json .Mounts}}' <sub2api 容器名>"
    LOG_FINAL="$SUB2API_LOG"
  fi
else
  probe_log() {
    local f d p src cid one
    for f in /root/sub2api/deploy/.env /opt/sub2api/deploy/.env /etc/sub2api/.env; do
      [ -f "$f" ] || continue
      d="$(grep -oE '^(export )?DATA_DIR=[^ ]+' "$f" 2>/dev/null | head -1 | cut -d= -f2- | tr -d "\"'")"
      [ -n "$d" ] && [ -r "$d/logs/sub2api.log" ] && { printf '%s\n' "$d/logs/sub2api.log"; return 0; }
    done
    for f in /root/sub2api/deploy/config.yaml /opt/sub2api/deploy/config.yaml /etc/sub2api/config.yaml; do
      [ -f "$f" ] || continue
      p="$(awk '/^log:/{s=1;next} s && /^[^[:space:]#]/{s=0} s && /^[[:space:]]+(file_path|path):/{sub(/^[[:space:]]+(file_path|path):[[:space:]]*/,""); print; exit}' "$f" 2>/dev/null | tr -d "\"'" | sed 's/[[:space:]]*$//')"
      [ -n "$p" ] || continue
      case "$p" in /*) : ;; *) p="$SRC_DIR/$p" ;; esac
      [ -r "$p" ] && { printf '%s\n' "$p"; return 0; }
    done
    if have docker; then
      for cid in $(docker ps --format '{{.ID}} {{.Names}}' 2>/dev/null | awk 'tolower($2) ~ /sub2api|sub2/ {print $1}'); do
        for src in $(docker inspect -f '{{range .Mounts}}{{if .Source}}{{.Source}} {{end}}{{end}}' "$cid" 2>/dev/null); do
          case "$src" in
            *sub2api.log) [ -r "$src" ] && { printf '%s\n' "$src"; return 0; } ;;
            *) [ -r "$src/logs/sub2api.log" ] && { printf '%s\n' "$src/logs/sub2api.log"; return 0; } ;;
          esac
        done
      done
    fi
    for p in /app/data/logs/sub2api.log /var/lib/sub2api/data/logs/sub2api.log /opt/sub2api/data/logs/sub2api.log \
             /srv/sub2api/data/logs/sub2api.log /root/sub2api/deploy/data/logs/sub2api.log \
             /var/lib/sub2api/logs/sub2api.log /opt/sub2api/logs/sub2api.log; do
      [ -r "$p" ] && { printf '%s\n' "$p"; return 0; }
    done
    return 1
  }
  SRC_DIR=""
  for one in /root/sub2api/deploy /opt/sub2api/deploy /etc/sub2api; do
    [ -d "$one" ] && { SRC_DIR="$one"; break; }
  done
  LOG_FINAL="$(probe_log || true)"
  if [ -n "$LOG_FINAL" ]; then
    ok "探测到 sub2api 日志: $LOG_FINAL"
    warn "  ↑ 只读这一个文件；确认它确实是 sub2api 在写的日志（tail -n2 能看到 request_id/user_id）"
  else
    LOG_FINAL=""
    warn "没探测到 sub2api 日志 —— 记录照样生成，但 user_id 会是 null"
    warn "  找到后重跑： sudo $PREFIX/install.sh --apply --sub2api-log /真实/路径/sub2api.log"
    warn "  容器部署看挂载源： docker inspect -f '{{json .Mounts}}' <sub2api 容器名>"
  fi
fi

# ── 3. 入口（ingress）───────────────────────────────────────────────────────
if [ "$INGRESS" = auto ]; then
  if [ -f "$CADDYFILE" ] && grep -q 'reverse_proxy' "$CADDYFILE" 2>/dev/null; then
    INGRESS=caddy
  elif have nginx && grep -rqs "proxy_pass http://\(127\.0\.0\.1\|localhost\):${UPSTREAM_HP##*:}" /etc/nginx 2>/dev/null; then
    INGRESS=nginx
  else
    INGRESS=none
  fi
fi
ok "入口: $INGRESS"
if [ "$INGRESS" = none ]; then
  warn "  没认出 Caddy/nginx —— 装完需手工把入口指到 $LISTEN_HOST:$LISTEN_PORT（README 有写法）"
fi

# ── 4. 端口占用 ─────────────────────────────────────────────────────────────
case "$LISTEN_HOST" in
  127.*|localhost|::1|[::1]) ;;
  *) warn "监听地址 $LISTEN_HOST 不是回环地址：archiver 会把用户 prompt 明文过一遍本地，确保这是你想要的（防火墙要挡住）" ;;
esac
PORT_BUSY=0
if (ss -ltn 2>/dev/null || netstat -ltn 2>/dev/null || true) | grep -qE "[[:space:]]([0-9.]+:)?${LISTEN_PORT}[[:space:]]"; then
  PORT_BUSY=1
fi
if [ "$PORT_BUSY" = 1 ]; then
  if systemctl is-active -q "$UNIT" 2>/dev/null; then
    ok "$LISTEN_PORT 由本服务占用（重新部署，--reload 时会重启它）"
  elif [ "$RELOAD" = 1 ]; then
    die "$LISTEN_HOST:$LISTEN_PORT 已被别的进程占用：--listen 127.0.0.1:<别的端口> 重跑"
  else
    warn "$LISTEN_PORT 端口已被占用（dry-run 不当错误）"
  fi
fi

# ── 5. 文件装进 prefix ──────────────────────────────────────────────────────
MEM_KB="$(awk '/MemTotal/{print $2; exit}' /proc/meminfo)"
MAXOLD="${MAXOLD_ARG:-$(( MEM_KB / 1000 * 15 / 100 ))}"
if [ "$MAXOLD" -lt 768 ]; then MAXOLD=768; fi
if [ "$MAXOLD" -gt 3072 ]; then MAXOLD=3072; fi

install -d -m 755 "$PREFIX" "$PREFIX/bin" "$PREFIX/templates" "$PREFIX/tests"
copy_as() { # <mode> <相对路径>
  local s="$SRC/$2" d="$PREFIX/$2" rs rd
  [ -f "$s" ] || return 0
  rs="$(readlink -f "$s")"
  rd="$(readlink -f "$d" 2>/dev/null || true)"
  if [ "$rs" = "$rd" ]; then return 0; fi   # 就地安装，源就是目标
  install -m "$1" "$s" "$d"
}
for f in archiver.mjs VERSION README.md DEPLOY.md bin/caddy-patch.mjs; do copy_as 644 "$f"; done
for f in install.sh uninstall.sh archiverctl; do copy_as 755 "$f"; done
copy_as 755 tests/regress.mjs
copy_as 644 templates/archiver.env.example
copy_as 644 templates/sub2api-archiver.service.in
if [ "$(readlink -f "$PREFIX")" = "$(readlink -f "$SRC")" ]; then
  ok "就地安装（prefix 就是本目录）"
else
  ok "文件已复制到 $PREFIX"
fi
# 只在 --apply 时改全局命令：dry-run（尤其带 --prefix 试装）不该把机器上 archiverctl 指到别处去
if [ "$APPLY" = 1 ] && [ -w /usr/local/bin ]; then
  ln -sf "$PREFIX/archiverctl" /usr/local/bin/archiverctl 2>/dev/null && ok "命令: archiverctl -> $PREFIX/archiverctl"
elif [ "$APPLY" != 1 ] && [ "$(readlink -f /usr/local/bin/archiverctl 2>/dev/null || true)" != "$(readlink -f "$PREFIX/archiverctl")" ]; then
  warn "（dry-run 不动 /usr/local/bin/archiverctl；--apply 时会指向 $PREFIX/archiverctl）"
fi
ok "node 堆上限: ${MAXOLD}MB（物理内存 $((MEM_KB/1024))MB 的 15%）"

# ── 6. 生成配置与 unit ──────────────────────────────────────────────────────
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

put_kv() { # <file> <KEY> <value>
  awk -v k="$2" -v v="$3" '
    BEGIN { done = 0 }
    /^[[:space:]]*#/ { print; next }
    index($0, k "=") == 1 { print k "=" v; done = 1; next }
    { print }
    END { if (!done) print k "=" v }
  ' "$1" > "$1.new" && mv "$1.new" "$1"
}

GEN="$TMP/archiver.env"
sed -e "s|@LISTEN_PORT@|$LISTEN_PORT|g" \
    -e "s|@LISTEN_HOST@|$LISTEN_HOST|g" \
    -e "s|@UPSTREAM_CANDIDATES@|$CANDS|g" \
    -e "s|@UPSTREAM@|$UPSTREAM|g" \
    -e "s|@SPOOL@|$SPOOL|g" \
    -e "s|@BUCKET_ENDPOINT@|$BUCKET_ENDPOINT|g" \
    -e "s|@BUCKET_REGION@|$BUCKET_REGION|g" \
    -e "s|@BUCKET_NAME@|$BUCKET_NAME|g" \
    -e "s|@BUCKET_PREFIX@|$BUCKET_PREFIX|g" \
    -e "s|@BUCKET_ACCESS_KEY@|$BUCKET_ACCESS_KEY|g" \
    -e "s|@BUCKET_SECRET_KEY@|$BUCKET_SECRET_KEY|g" \
    -e "s|@BUCKET_PATH_STYLE@|$BUCKET_PATH_STYLE|g" \
    -e "s|@IDENTITY_ENABLED@|$IDENTITY_ENABLED|g" \
    -e "s|@IMAGE_STORE@|$IMAGE_STORE|g" \
    -e "s|@BATCH_MODE@|$BATCH_MODE|g" \
    "$SRC/templates/archiver.env.example" > "$GEN"
# 日志路径单独用 put_kv：值里可能带 @ 或 |，不该被 sed 的定界符吃掉
put_kv "$GEN" ARCHIVER_SUB2API_LOG "$LOG_FINAL"
if [ "$UPSTREAM_ARG" != auto ] && [ -n "$UPSTREAM_ARG" ]; then
  put_kv "$GEN" ARCHIVER_UPSTREAM_CANDIDATES "${UPSTREAM_HP##*:}"
fi
# 老机器上手工填过的配置（就地装在 prefix 里、还没迁到 /etc 的）自动继承，不用重填桶
if [ -z "$IMPORT_ENV" ] && [ ! -f "$CONFIG" ] && [ -f "$SRC/archiver.env" ]; then
  IMPORT_ENV="$SRC/archiver.env"
  warn "发现 $IMPORT_ENV，将继承其中的桶配置（--import-env 可指定别的来源）"
fi
# --force-config 会整体重写现有配置，而探测出来的桶值只是 REPLACE-* 占位符。
# 不特殊处理的话「覆盖配置」= 顺手把线上桶凭据抹掉：服务看着在跑，其实从此只落本地 spool，很难发现。
if [ -z "$IMPORT_ENV" ] && [ "$FORCE_CONFIG" = 1 ] && [ -f "$CONFIG" ]; then
  IMPORT_ENV="$CONFIG"
  warn "--force-config: 沿用 $CONFIG 里已有的桶凭据（确实要重置就手工删掉 ARCHIVER_BUCKET_* 那几行再跑）"
fi
if [ -n "$IMPORT_ENV" ]; then
  [ -f "$IMPORT_ENV" ] || die "--import-env $IMPORT_ENV 不存在"
  chmod 600 "$IMPORT_ENV" 2>/dev/null || true
  while IFS='=' read -r k v; do
    if [ -n "$v" ]; then put_kv "$GEN" "$k" "$v"; fi
  done < <(grep -E '^ARCHIVER_BUCKET_[A-Z_]+=' "$IMPORT_ENV" | grep -v 'REPLACE-' || true)
  ok "已从 $IMPORT_ENV 继承桶配置"
fi

UNIT_OUT="$TMP/$UNIT.service"
sed -e "s|@NODE@|$NODE|g" -e "s|@PREFIX@|$PREFIX|g" -e "s|@CONFIG@|$CONFIG|g" -e "s|@MAXOLD@|$MAXOLD|g" -e "s|@USER@|$RUN_USER|g" \
    "$SRC/templates/sub2api-archiver.service.in" > "$UNIT_OUT"
cp "$UNIT_OUT" "$PREFIX/$UNIT.service"
cp "$GEN" "$PREFIX/archiver.env.next"
chmod 600 "$PREFIX/archiver.env.next"

if [ -f "$CONFIG" ] && [ "$FORCE_CONFIG" = 0 ]; then
  NEW_CONFIG=0
  ok "已存在配置，保持不动: $CONFIG（要覆盖用 --force-config）"
  say "本次探测结果与现有配置的差异（桶凭据不显示）"
  if ! diff -u <(sed -E 's/(ACCESS_KEY|SECRET_KEY)=.*/\1=***/' "$CONFIG") <(sed -E 's/(ACCESS_KEY|SECRET_KEY)=.*/\1=***/' "$GEN") | grep -E '^[+-][^+-]' | sed 's/^/    /' | head -30; then
    ok "  （无差异）"
  fi
else
  NEW_CONFIG=1
  say "将创建配置: $CONFIG (0600)"
fi

# ── 7. Caddyfile 接线 ───────────────────────────────────────────────────────
if [ "$INGRESS" = caddy ]; then
  say "Caddyfile 接线: $CADDYFILE"
  if [ "$APPLY" = 1 ]; then
    set +e
    "$NODE" "$PREFIX/bin/caddy-patch.mjs" --caddyfile "$CADDYFILE" --upstream "$UPSTREAM_HP" --archiver "$LISTEN_HOST:$LISTEN_PORT" --apply
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] && [ "$rc" -ne 10 ]; then
      die "caddy-patch 失败 (exit $rc)：见上面提示（多后端块需要手工处理）"
    fi
    if [ "$rc" -eq 10 ]; then CADDY_CHANGED=1; fi
  else
    "$NODE" "$PREFIX/bin/caddy-patch.mjs" --caddyfile "$CADDYFILE" --upstream "$UPSTREAM_HP" --archiver "$LISTEN_HOST:$LISTEN_PORT" || true
  fi
elif [ "$INGRESS" = nginx ]; then
  say "入口是 nginx：不自动改配置，手工把站点的 proxy_pass 换成下面这样"
  cat <<EOF
    # archiver 优先，挂了直连 sub2api
    location / {
        proxy_pass http://$LISTEN_HOST:$LISTEN_PORT;
        proxy_next_upstream error timeout http_502 http_503 http_504;   # 需要 upstream 组写法时见 README
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_buffering off;        # 等价于 Caddy 的 flush_interval -1，SSE 必须
        proxy_read_timeout 3600s;   # 长流式响应
    }
    # 然后: nginx -t && systemctl reload nginx
EOF
fi

# ── 8. dry-run 到此为止 ─────────────────────────────────────────────────────
if [ "$APPLY" != 1 ]; then
  say "dry-run 结束：系统状态零改动（配置和 unit 只写到 $PREFIX 下）"
  cat <<EOF

  下一步：
    sudo $PREFIX/install.sh --apply${NEW_CONFIG:+}      # 写配置/unit、接 Caddyfile（不重启任何服务）
    sudo $PREFIX/install.sh --reload     # 上面 + 启动 archiver + 平滑 reload 入口
  桶凭据： 编辑 $CONFIG 里的 ARCHIVER_BUCKET_*（或用 --import-env 从旧机器带过来）
  验证：   $PREFIX/archiverctl verify-bucket && $PREFIX/archiverctl status
EOF
  exit 0
fi

# ── 9. 落系统 ───────────────────────────────────────────────────────────────
if [ "$(id -u)" != 0 ]; then die "--apply 需要 root（写 /etc 和 systemd）"; fi
install -d -m 700 "$(dirname "$SPOOL")"
install -d -m 700 -o "$RUN_USER" "$SPOOL"
ok "spool: $SPOOL (0700, $RUN_USER)"

install -d -m 755 "$(dirname "$CONFIG")"
if [ "$NEW_CONFIG" = 1 ] || [ "$FORCE_CONFIG" = 1 ]; then
  if [ -f "$CONFIG" ]; then
    cp -p "$CONFIG" "$CONFIG.bak.$(date -u +%Y%m%d-%H%M%S)" && ok "覆盖前先备份: $CONFIG.bak.*"
  fi
  install -m 600 -o root -g root "$GEN" "$CONFIG"
  if grep -q 'REPLACE-' "$CONFIG"; then
    ok "配置: $CONFIG (0600) —— 记得把 ARCHIVER_BUCKET_* 的 REPLACE- 占位换成真凭据"
  else
    ok "配置: $CONFIG (0600)"
  fi
fi

install -d -m 755 "$UNIT_DIR"
install -m 644 "$UNIT_OUT" "$UNIT_DIR/$UNIT.service"
ok "systemd unit: $UNIT_DIR/$UNIT.service"

# 身份关联自查：只读探测（解析日志路径、试读、打索引里的新鲜样本），不碰任何服务、不写桶
if [ "$IDENTITY_ENABLED" = true ] && [ "$LOG_FINAL" != off ]; then
  say "身份关联自查（用刚生成的配置）"
  set +e
  ( set -a; . "$GEN"; set +a; "$NODE" "$PREFIX/archiver.mjs" --check-identity ) 2>&1 | sed 's/^/    /'
  ID_RC=${PIPESTATUS[0]}
  set -e
  if [ "$ID_RC" != 0 ]; then
    warn "关联自检没通过 —— 记录照样生成，只是 user_id 为 null。"
    warn "  指对日志： sudo $PREFIX/install.sh --apply --sub2api-log /真实/路径/sub2api.log"
    warn "  明确关掉： sudo $PREFIX/install.sh --apply --no-identity"
  fi
fi

if [ "$RELOAD" != 1 ]; then
  say "--apply 完成；按约定没有动任何服务"
  RELOAD_HINT=""
  if [ "$INGRESS" = caddy ]; then
    # 文件本来接好也没用：线上那份可能还是旧配置，必须 reload 才生效
    RELOAD_HINT="    sudo caddy validate --config $CADDYFILE && sudo systemctl reload caddy   # 用 reload，不要 restart"
  fi
  cat <<EOF
  接上流量：
    sudo systemctl daemon-reload && sudo systemctl enable --now $UNIT
$RELOAD_HINT
  先验桶： $PREFIX/archiverctl verify-bucket
EOF
  exit 0
fi

say "启动服务"
systemctl daemon-reload
if systemctl is-enabled -q "$UNIT" 2>/dev/null; then
  systemctl restart "$UNIT"
else
  systemctl enable --now "$UNIT"
fi
sleep 1
UNIT_OK=0
if systemctl is-active -q "$UNIT"; then
  ok "$UNIT 运行中"; UNIT_OK=1
else
  warn "$UNIT 状态异常：journalctl -u $UNIT -n 50 --no-pager"
fi

if [ "$INGRESS" = caddy ] && [ "$UNIT_OK" != 1 ]; then
  # 入口还没必要接上：archiver 没起来就别动 Caddy（起来后再跑一次 --reload 即可）
  warn "archiver 没起来，跳过入口 reload（先把 $UNIT 跑起来，再 sudo $PREFIX/install.sh --reload）"
elif [ "$INGRESS" = caddy ]; then
  # 即使文件本来就已接好也要 reload：线上配置可能是旧的（例如接线只落在文件里）。
  # caddy reload 是幂等的，配置没变就是原地换汤不换药，不会掐断连接。
  # 护栏：caddy reload --config X 是把 X 灌进**正在运行**的服务器，不管 X 是不是线上那份。
  if [ "$(readlink -f "$CADDYFILE" 2>/dev/null || echo x)" != "$(readlink -f /etc/caddy/Caddyfile 2>/dev/null || echo y)" ]; then
    warn "$CADDYFILE 不是线上 /etc/caddy/Caddyfile，不自动 reload（reload 会把它变成线上配置）"
  elif have caddy && caddy reload --config "$CADDYFILE" 2>/dev/null; then
    ok "caddy 已平滑 reload（不断连接、不打断在跑的流式响应）"
  elif systemctl reload caddy 2>/dev/null; then
    ok "systemctl reload caddy"
  else
    warn "自动 reload caddy 失败，手工执行: sudo systemctl reload caddy（不要用 restart）"
  fi
fi

cat <<EOF

—— 装完自查 ——
  archiverctl status            # 服务 / spool / 入口接线 / 桶
  archiverctl verify-bucket     # 往桶写一个测试对象再读回
  archiverctl logs              # archived / uploaded 日志
  archiverctl pause             # 紧急摘掉归档（入口直连 sub2api，不重启 sub2api）
EOF
ok "完成"
