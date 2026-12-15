#!/bin/bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PY=.venv/bin/python
BACKEND="${1:-regex}"
NAME="${2:-$BACKEND}"

case "$BACKEND" in
  regex | model) ;;
  *)
    echo "запуск: scripts/run.sh [regex|model] [имя прогона]" >&2
    exit 1
    ;;
esac

scripts/kafka.sh
"$PY" -m pipeline.prepare | tee logs/prepare.log
if [[ "$BACKEND" == "model" ]]; then
  scripts/model.sh start
  "$PY" -m pipeline.long_test
fi
"$PY" -m pipeline.run_stream --name "$NAME" --backend "$BACKEND" --reset
"$PY" -m pipeline.check --name "$NAME"
