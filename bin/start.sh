#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LARK="$ROOT/.venv/bin/lark"
DATA_DIR="${LARKX_HOME:-$HOME/.larkx}"
RUN_DIR="$DATA_DIR/run"
mkdir -p "$RUN_DIR"

export PATH="$ROOT/.venv/bin:$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

MODE="gateway"
FG=0
CAFFEINATE="${LARKX_CAFFEINATE:-0}"
GW_HOST="${LARKX_GATEWAY_HOST:-127.0.0.1}"
GW_PORT="${LARKX_GATEWAY_PORT:-8766}"
WEB_HOST="127.0.0.1"
WEB_PORT="8765"
NO_LISTENER=0

usage() {
  cat <<EOF
用法: $0 [gateway|web|listen] [选项]

模式:
  gateway            启动极简飞书传输网关（默认，仅监听 127.0.0.1:8766，零本地推理）
  web                启动本机 Web 控制台（127.0.0.1:8765，用于扫码登录或看本地消息）
  listen             上游单机监听模式（直接在本机调用本地 coding agent）

选项:
  --caffeinate       通过 caffeinate -i 防止 Mac 休眠断连（也可设 LARKX_CAFFEINATE=1）
  --fg               前台运行（默认后台运行并记录日志到 ~/.larkx/run/）
  --host HOST        监听地址（gateway 强制回环，默认 127.0.0.1）
  --port PORT        监听端口（gateway 默认 8766，web 默认 8765）
  --no-listener      仅 gateway 模式有效：不建飞书长连接（用于链路健康检查）
  -h, --help         显示帮助
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    gateway|web|listen) MODE="$1"; shift ;;
    --caffeinate) CAFFEINATE=1; shift ;;
    --fg) FG=1; shift ;;
    --host) GW_HOST="$2"; WEB_HOST="$2"; shift 2 ;;
    --port) GW_PORT="$2"; WEB_PORT="$2"; shift 2 ;;
    --no-listener) NO_LISTENER=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "未知参数: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ ! -x "$LARK" ]]; then
  echo "未找到 $LARK，请先初始化 .venv" >&2
  exit 1
fi

PID_FILE="$RUN_DIR/$MODE.pid"
LOG_FILE="$RUN_DIR/$MODE.log"

if [[ -f "$PID_FILE" ]]; then
  OLD_PID="$(cat "$PID_FILE" 2>/dev/null || true)"
  if [[ -n "$OLD_PID" ]] && kill -0 "$OLD_PID" 2>/dev/null; then
    echo "LarkAgentX ($MODE) 已在运行 (PID $OLD_PID)，日志: $LOG_FILE"
    exit 0
  fi
  rm -f "$PID_FILE"
fi

if [[ "$MODE" == "gateway" ]]; then
  CMD=("$LARK" gateway --host "$GW_HOST" --port "$GW_PORT")
  if [[ "$NO_LISTENER" == "1" ]]; then
    CMD+=(--no-listener)
  fi
elif [[ "$MODE" == "web" ]]; then
  CMD=("$LARK" web --host "$WEB_HOST" --port "$WEB_PORT" --no-autostart)
else
  CRED_FILE="$DATA_DIR/credentials.json"
  if [[ ! -f "$CRED_FILE" ]]; then
    echo "未找到飞书登录凭证: $CRED_FILE，请先运行 .venv/bin/lark auth qr 扫码" >&2
    exit 1
  fi
  CMD=("$LARK" listen --agent)
fi

if [[ "$CAFFEINATE" == "1" ]] && command -v caffeinate >/dev/null 2>&1; then
  CMD=(caffeinate -i "${CMD[@]}")
fi

cd "$ROOT"

if [[ "$FG" == "1" ]]; then
  echo "前台启动 LarkAgentX ($MODE): ${CMD[*]}"
  exec "${CMD[@]}"
fi

nohup "${CMD[@]}" >>"$LOG_FILE" 2>&1 < /dev/null &
NEW_PID=$!
echo "$NEW_PID" > "$PID_FILE"
sleep 1

if ! kill -0 "$NEW_PID" 2>/dev/null; then
  echo "启动失败，最近日志：" >&2
  tail -n 30 "$LOG_FILE" >&2 || true
  rm -f "$PID_FILE"
  exit 1
fi

echo "LarkAgentX ($MODE) 已后台启动 (PID $NEW_PID)"
if [[ "$MODE" == "gateway" ]]; then
  echo "网关地址: http://${GW_HOST}:${GW_PORT} （仅本机回环 + Bearer Token 鉴权，零大模型推理）"
  echo "Token 文件: $DATA_DIR/gateway.token"
  if [[ ! -f "$DATA_DIR/credentials.json" ]]; then
    echo "提示: 尚未扫码登录飞书，网关已在等待凭证。运行 .venv/bin/lark auth qr 扫码后将自动建连。"
  fi
elif [[ "$MODE" == "web" ]]; then
  echo "控制台地址: http://${WEB_HOST}:${WEB_PORT}/console"
fi
echo "日志文件: $LOG_FILE"
