#!/bin/bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SERVER="$ROOT/.tools/llama/llama-b12701/llama-server"
MODEL="$ROOT/.tools/model"
PIDS="$ROOT/.tools/run"
LOGS="$ROOT/logs/backend"
ALIAS="T-Decision-1-2B-Q4_K_M"
PROBE='{"state":"Вакансия: проверка\n\nРабота только в офисе.","questions":{"work_format":{"type":"choice","instructions":"Формат работы?","criteria":{"офис":"офис","удалённо":"удалённо"}}}}'

running() {
  [[ -f "$PIDS/$1.pid" ]] && kill -0 "$(cat "$PIDS/$1.pid")" 2> /dev/null
}

wait_for() {
  local what="$1"
  shift
  for _ in $(seq 1 180); do
    if "$@" > /dev/null 2>&1; then
      echo "$what отвечает"
      return
    fi
    sleep 1
  done
  echo "$what не ответил за 180 с, причина в $LOGS" >&2
  exit 1
}

start() {
  mkdir -p "$PIDS" "$LOGS"
  if ! running llama-server; then
    "$SERVER" -m "$MODEL/$ALIAS.gguf" --alias "$ALIAS" --host 127.0.0.1 --port 30000 \
      --ctx-size 8192 --batch-size 8192 --ubatch-size 8192 --parallel 1 \
      --no-cache-prompt --no-context-shift --n-gpu-layers 999 --flash-attn on \
      >> "$LOGS/llama-server.log" 2>&1 &
    echo $! > "$PIDS/llama-server.pid"
  fi
  wait_for "llama-server на порту 30000" curl -sf http://127.0.0.1:30000/health
  if ! running adapter; then
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 "$ROOT/.venv/bin/python" -I "$MODEL/src/tdecision_adapter.py" \
      --backend llama --url http://127.0.0.1:30000 --model-path "$MODEL/tokenizer" --port 8000 \
      >> "$LOGS/adapter.log" 2>&1 &
    echo $! > "$PIDS/adapter.pid"
  fi
  wait_for "адаптер /v1/systemone на порту 8000" curl -sf -H 'Content-Type: application/json' -d "$PROBE" http://127.0.0.1:8000/v1/systemone
}

stop() {
  for name in adapter llama-server; do
    if running "$name"; then
      kill "$(cat "$PIDS/$name.pid")"
      echo "$name остановлен"
    fi
    rm -f "$PIDS/$name.pid"
  done
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  *)
    echo "запуск: scripts/model.sh start | stop" >&2
    exit 1
    ;;
esac
