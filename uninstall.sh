#!/usr/bin/env bash
# 卸载 sub2api-archiver。默认只打印将要做的事；--apply 才真动。
# 数据不会被动：桶里的归档对象、本地 spool、配置文件，都要 --purge 才删。
set -Eeuo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UNIT="sub2api-archiver"
CONFIG="/etc/sub2api-archiver/archiver.env"
SPOOL="/var/lib/sub2api-archiver/spool"
PREFIX="/opt/sub2api-archiver"
CADDYFILE="/etc/caddy/Caddyfile"
APPLY=0 PURGE=0 DO_RELOAD=0

while [ $# -gt 0 ]; do
  case "$1" in
    --apply) APPLY=1 ;;
    --purge) PURGE=1 ;;
    --reload) DO_RELOAD=1 ;;
    --unit) UNIT="$2"; shift ;;
    --config) CONFIG="$2"; shift ;;
    --spool) SPOOL="$2"; shift ;;
    --prefix) PREFIX="$2"; shift ;;
    --caddyfile) CADDYFILE="$2"; shift ;;
    -h|--help) echo "用法: uninstall.sh [--apply] [--reload] [--purge] [--config F] [--spool D] [--caddyfile F]"; exit 0 ;;
    *) echo "未知参数 $1" >&2; exit 1 ;;
  esac
  shift
done

say() { printf '\033[1;36m==>\033[0m %s\n' "$*"; }
have() { command -v "$1" >/dev/null 2>&1; }
NODE=""
for c in "$(command -v node 2>/dev/null || true)" /usr/local/bin/node /usr/bin/node "$HOME"/.nvm/versions/node/*/bin/node; do
  if [ -n "$c" ] && [ -x "$c" ]; then NODE="$c"; break; fi
done

# 从配置里读回 listen/upstream，才能精确地把 Caddyfile 还原
HOST=127.0.0.1 PORT=3010 UP=""
if [ -f "$CONFIG" ]; then
  HOST="$(grep -E '^ARCHIVER_LISTEN_HOST=' "$CONFIG" 2>/dev/null | tail -1 | cut -d= -f2- | tr -d "\"'" || true)"
  PORT="$(grep -E '^ARCHIVER_LISTEN_PORT=' "$CONFIG" 2>/dev/null | tail -1 | cut -d= -f2- | tr -d "\"'" || true)"
  UP="$(grep -E '^ARCHIVER_UPSTREAM_URL=' "$CONFIG" 2>/dev/null | tail -1 | cut -d= -f2- | tr -d "\"'" || true)"
  HOST="${HOST:-127.0.0.1}"; PORT="${PORT:-3010}"
fi
HP="${UP#http://}"; HP="${HP%/}"
CADDY_REVERT=0
if [ -n "$HP" ] && [ -f "$CADDYFILE" ] && [ -n "$NODE" ]; then CADDY_REVERT=1; fi

say "将执行"
if [ "$CADDY_REVERT" = 1 ]; then say "  1. 还原 $CADDYFILE：reverse_proxy $HP（去掉 archiver 和我们加的行）"; fi
say "  2. systemctl disable --now $UNIT; rm /etc/systemd/system/$UNIT.service; daemon-reload"
say "  3. rm $PREFIX $UNIT.service 软链 /usr/local/bin/archiverctl"
if [ "$PURGE" = 1 ]; then say "  4. --purge: 删配置 $CONFIG 和 spool $SPOOL"; else say "  4. 保留配置 $CONFIG 与 spool $SPOOL（--purge 才删）"; fi
say "  桶里已上传的归档对象不受影响。"

if [ "$APPLY" != 1 ]; then say "dry-run：加 --apply 才执行"; exit 0; fi
[ "$(id -u)" = 0 ] || { echo "需要 root" >&2; exit 1; }

if [ -n "$HP" ] && [ -f "$CADDYFILE" ] && [ -n "$NODE" ]; then
  say "还原 Caddyfile"
  "$NODE" "$PREFIX/bin/caddy-patch.mjs" --caddyfile "$CADDYFILE" --upstream "$HP" --archiver "$HOST:$PORT" --revert --apply || true
  # 关键护栏：caddy reload --config X 会把 X 灌进**正在运行**的服务器，
  # 不管 X 是不是线上那份。所以默认不 reload，只提示；--reload 且配置路径是线上路径才动。
  if [ "$DO_RELOAD" = 1 ]; then
    if [ "$(readlink -f "$CADDYFILE")" != "$(readlink -f /etc/caddy/Caddyfile)" ]; then
      warn "拒绝 reload：$CADDYFILE 不是线上配置 /etc/caddy/Caddyfile，reload 会把它变成线上配置。"
    elif have caddy && caddy reload --config "$CADDYFILE" 2>/dev/null; then
      say "caddy 已平滑 reload"
    elif have systemctl; then
      systemctl reload caddy || warn "systemctl reload caddy 失败，手工执行"
    else
      warn "没找到 caddy/systemctl，手工 reload 入口才会生效"
    fi
  else
    say "Caddyfile 已还原，但按约定没有 reload —— 要立刻让线上生效： sudo caddy reload --config $CADDYFILE"
  fi
fi

if have systemctl; then
  systemctl disable --now "$UNIT" 2>/dev/null || true
  rm -f "/etc/systemd/system/$UNIT.service"
  systemctl daemon-reload
fi
rm -f /usr/local/bin/archiverctl
rm -rf "$PREFIX"
if [ "$PURGE" = 1 ]; then rm -rf "$CONFIG" "$(dirname "$CONFIG")" "$SPOOL"; fi
say "已卸载。$( [ "$PURGE" = 1 ] && echo '配置与 spool 已删除' || echo "配置 $CONFIG 和 spool $SPOOL 仍在，需要的话手工 rm -rf" )"
