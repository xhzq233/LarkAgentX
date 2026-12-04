#!/usr/bin/env bash
set -euo pipefail

RUN_DIR="${LARKX_HOME:-$HOME/.larkx}/run"
TARGET="${1:-all}"

stop_one() {
  local name="$1"
  local pid_file="$RUN_DIR/$name.pid"
  if [[ ! -f "$pid_file" ]]; then
    echo "$name: 未运行"
    return 0
  fi
  local pid
  pid="$(cat "$pid_file" 2>/dev/null || true)"
  if [[ -z "$pid" ]] || ! kill -0 "$pid" 2>/dev/null; then
    rm -f "$pid_file"
    echo "$name: 进程已不存在（已清理残留 PID 文件）"
    return 0
  fi
  echo "停止 $name (PID $pid)..."
  pkill -TERM -P "$pid" 2>/dev/null || true
  kill -TERM "$pid" 2>/dev/null || true
  for _ in {1..25}; do
    if ! kill -0 "$pid" 2>/dev/null; then
      rm -f "$pid_file"
      echo "$name: 已停止"
      return 0
    fi
    sleep 0.2
  done
  pkill -KILL -P "$pid" 2>/dev/null || true
  kill -KILL "$pid" 2>/dev/null || true
  rm -f "$pid_file"
  echo "$name: 已强制停止"
}

case "$TARGET" in
  all)
    stop_one gateway
    stop_one listen
    stop_one web
    ;;
  gateway|listen|web)
    stop_one "$TARGET"
    ;;
  -h|--help)
    echo "用法: $0 [all|gateway|web|listen]"
    ;;
  *)
    echo "未知目标: $TARGET（支持 all|gateway|web|listen）" >&2
    exit 2
    ;;
esac
