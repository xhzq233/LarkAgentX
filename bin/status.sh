#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LARK="$ROOT/.venv/bin/lark"
DATA_DIR="${LARKX_HOME:-$HOME/.larkx}"
RUN_DIR="$DATA_DIR/run"
GW_PORT="${LARKX_GATEWAY_PORT:-8766}"

export PATH="$ROOT/.venv/bin:$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

check_proc() {
  local name="$1"
  local pid_file="$RUN_DIR/$name.pid"
  if [[ -f "$pid_file" ]]; then
    local pid
    pid="$(cat "$pid_file" 2>/dev/null || true)"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      echo "  $name: 运行中 (PID $pid)  日志: $RUN_DIR/$name.log"
      return
    fi
  fi
  echo "  $name: 未运行"
}

echo "=== LarkAgentX Local Gateway 状态 ==="
check_proc gateway
check_proc web
check_proc listen

echo "=== 本机环境与安全检查 ==="
if [[ -f "$DATA_DIR/credentials.json" ]]; then
  echo "  飞书凭证: 已存在 ($DATA_DIR/credentials.json，仅留本机)"
else
  echo "  飞书凭证: 未登录（运行 .venv/bin/lark auth qr 扫码）"
fi

if [[ -f "$DATA_DIR/gateway.token" ]]; then
  echo "  网关令牌: 已生成 ($DATA_DIR/gateway.token)"
else
  echo "  网关令牌: 尚未生成（首次启动 gateway 时自动生成 0600 令牌）"
fi

if nc -z -w 1 127.0.0.1 "$GW_PORT" >/dev/null 2>&1; then
  echo "  网关端口: 127.0.0.1:$GW_PORT 监听中"
  if [[ -f "$DATA_DIR/gateway.token" ]]; then
    TOK="$(cat "$DATA_DIR/gateway.token" | tr -d "\r\n")"
    HEALTH="$(curl -fsS -H "Authorization: Bearer $TOK" "http://127.0.0.1:$GW_PORT/health" 2>/dev/null || true)"
    if [[ -n "$HEALTH" ]]; then
      echo "  网关健康: $HEALTH"
    fi
  fi
else
  echo "  网关端口: 127.0.0.1:$GW_PORT 未监听"
fi

if [[ -x "$LARK" ]]; then
  cd "$ROOT"
  "$ROOT/.venv/bin/python" -c '
from larkx.config import load_config
c = load_config()
print("  生效配置: backend=%s mark_read=%s ack_reaction=%s" % (
    c.get("agent_backend", ""), c.get("mark_read", False), c.get("ack_reaction", False),
))
'
fi

for name in gateway web; do
  if [[ -f "$RUN_DIR/$name.log" ]]; then
    echo "=== 最近 $name 日志 (最后 5 行) ==="
    tail -n 5 "$RUN_DIR/$name.log" || true
  fi
done
