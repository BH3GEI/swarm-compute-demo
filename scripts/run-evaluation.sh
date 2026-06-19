#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

GO_BIN="${GO:-/opt/homebrew/opt/go/bin/go}"
PORT="${SWARM_COMPUTE_EVAL_PORT:-18080}"
STATE_PATH="$(mktemp -t swarm-compute-eval-state.XXXXXX.json)"
OUT_DIR="${1:-outputs/evaluation}"
LOG_PATH="/tmp/swarm-compute-eval-master-${PORT}.log"
FINAL_LOG_PATH="${OUT_DIR}/master.log"
rm -f "$STATE_PATH"
mkdir -p "$OUT_DIR"
: >"$LOG_PATH"

cleanup() {
  if [[ -n "${MASTER_PID:-}" ]] && kill -0 "$MASTER_PID" 2>/dev/null; then
    kill "$MASTER_PID" 2>/dev/null || true
    wait "$MASTER_PID" 2>/dev/null || true
  fi
  rm -f "$STATE_PATH"
}
trap cleanup EXIT

make build >/dev/null

env \
  SWARM_COMPUTE_ADDR="127.0.0.1:${PORT}" \
  SWARM_COMPUTE_STATE_PATH="$STATE_PATH" \
  SWARM_COMPUTE_BROKER="${SWARM_COMPUTE_BROKER:-memory}" \
  SWARM_COMPUTE_RABBITMQ_URL="${SWARM_COMPUTE_RABBITMQ_URL:-amqp://guest:guest@127.0.0.1:5672/}" \
  SWARM_COMPUTE_RABBITMQ_QUEUE_PREFIX="${SWARM_COMPUTE_RABBITMQ_QUEUE_PREFIX:-swarm_compute_eval_tasks}" \
  SWARM_COMPUTE_TASK_LEASE=300ms \
  SWARM_COMPUTE_WORKER_TTL=300ms \
  SWARM_COMPUTE_WORKER_RETENTION=2s \
  SWARM_COMPUTE_MAX_ATTEMPTS=3 \
  "$GO_BIN" run ./cmd/master >"$LOG_PATH" 2>&1 &
MASTER_PID="$!"

READY=0
for _ in $(seq 1 50); do
  if curl -fsS "http://127.0.0.1:${PORT}/api/health" >/dev/null 2>&1; then
    READY=1
    break
  fi
  if ! kill -0 "$MASTER_PID" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

if [[ "$READY" != "1" ]]; then
  echo "master did not become healthy; log follows:" >&2
  ps -p "$MASTER_PID" -o pid,stat,command >&2 || true
  tail -120 "$LOG_PATH" >&2 || true
  exit 1
fi

"$GO_BIN" run ./cmd/evaluate \
  -base-url "http://127.0.0.1:${PORT}" \
  -workers "${SWARM_COMPUTE_EVAL_WORKERS:-4}" \
  -lines "${SWARM_COMPUTE_EVAL_LINES:-240}" \
  -chunk-size "${SWARM_COMPUTE_EVAL_CHUNK_SIZE:-6}" \
  -lease-wait "${SWARM_COMPUTE_EVAL_LEASE_WAIT:-900ms}" \
  -out "$OUT_DIR"

cp "$LOG_PATH" "$FINAL_LOG_PATH"
echo "master log: $FINAL_LOG_PATH"
