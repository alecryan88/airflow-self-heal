#!/bin/bash
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
export AIRFLOW_HOME="$SCRIPT_DIR/airflow_home"
export PATH="$SCRIPT_DIR/venv/bin:$PATH"

if [[ "${1:-}" == "standalone" ]]; then
    set -a
    source "$SCRIPT_DIR/.env"
    set +a
    cd "$SCRIPT_DIR"
    uvicorn webhook_server:app --port 8888 &
    WEBHOOK_PID=$!
    trap 'kill "$WEBHOOK_PID" 2>/dev/null || true' EXIT INT TERM
fi

airflow "$@"
