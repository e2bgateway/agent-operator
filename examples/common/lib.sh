#!/usr/bin/env bash
# Shared helpers for example run.sh scripts. Source, don't execute.
set -euo pipefail
EXAMPLES_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "$EXAMPLES_ROOT/.." && pwd)"
CLUSTER="${EXAMPLES_CLUSTER:-agent-examples}"
KCTX="kind-$CLUSTER"
EVENT_API_PORT="${EVENT_API_PORT:-18082}"
PF_PID=""
PF_PIDS=()
_PF_TRAP_SET=0

k() { kubectl --context "$KCTX" "$@"; }

ensure_cluster() {
  if ! kubectl config get-contexts -o name | grep -qx "$KCTX"; then
    echo "ERROR: cluster $CLUSTER not found. Run examples/common/cluster-up.sh first." >&2
    exit 1
  fi
}

ensure_llm_secret() {
  : "${ANTHROPIC_BASE_URL:?Set ANTHROPIC_BASE_URL (source ~/.zshrc) before running this example}"
  : "${ANTHROPIC_MODEL:?Set ANTHROPIC_MODEL (source ~/.zshrc) before running this example}"
  local token="${ANTHROPIC_AUTH_TOKEN:-${ANTHROPIC_API_KEY:-}}"
  if [ -z "$token" ]; then
    echo "ERROR: set ANTHROPIC_AUTH_TOKEN (or ANTHROPIC_API_KEY) in your shell first." >&2
    exit 1
  fi
  MODEL_ENDPOINT="$ANTHROPIC_BASE_URL"
  MODEL_NAME="$ANTHROPIC_MODEL"
  # Key material goes env -> API server only; never written to disk.
  k create secret generic llm-credentials -n default \
    --from-literal=apiKey="$token" \
    --dry-run=client -o yaml | k apply -f -
}

apply_llm_manifest() {
  local f
  for f in "$@"; do
    sed -e "s|__MODEL_ENDPOINT__|${MODEL_ENDPOINT}|g" \
        -e "s|__MODEL_NAME__|${MODEL_NAME}|g" "$f" | k apply -f -
  done
}

build_and_load() { # IMAGE DOCKERFILE CONTEXT
  docker build -t "$1" -f "$2" "$3"
  kind load docker-image "$1" --name "$CLUSTER"
}

wait_agent_ready() {
  k wait --for=jsonpath='{.status.phase}'=Ready "managedagent/$1" -n "${2:-default}" --timeout=300s
}
wait_task_succeeded() {
  k wait --for=jsonpath='{.status.phase}'=Succeeded "agenttask/$1" -n "${2:-default}" --timeout=300s
}
task_output() { k get agenttask "$1" -n "${2:-default}" -o jsonpath='{.status.output}'; }
reset_task() { k delete agenttask "$1" -n "${2:-default}" --ignore-not-found; }

restart_agent() { # NAME [NS]
  # A same-tag image rebuild does not change the StatefulSet spec, so kind's
  # new image would never reach the running pod — and name-keyed in-memory
  # task state would serve stale outputs idempotently. Restart the pod so
  # every run uses the freshly built image and a clean task map.
  k rollout restart "statefulset/$1" -n "${2:-default}"
  k rollout status "statefulset/$1" -n "${2:-default}" --timeout=300s
  wait_agent_ready "$1" "${2:-default}"
}

_pf_cleanup() {
  local pid
  for pid in ${PF_PIDS[@]+"${PF_PIDS[@]}"}; do
    kill "$pid" 2>/dev/null || true
  done
}

pf_start() { # SVC NS LOCAL_PORT REMOTE_PORT — sets PF_PID to the new forward
  # Background kubectl directly, NOT via the k() function: backgrounding a
  # function forks a subshell, and killing that subshell on EXIT orphans the
  # kubectl child (leaked port-forward).
  kubectl --context "$KCTX" -n "$2" port-forward "svc/$1" "$3:$4" >"/tmp/pf-$1.log" 2>&1 &
  PF_PID=$!
  PF_PIDS+=("$PF_PID")
  # Single EXIT trap owner for every forward: install once, kill all PIDs on
  # both success and failure paths. run.sh scripts must not set their own trap.
  if [ "$_PF_TRAP_SET" -eq 0 ]; then
    trap _pf_cleanup EXIT
    _PF_TRAP_SET=1
  fi
}

event_api_start() {
  pf_start agent-event-api agent-system "$EVENT_API_PORT" 8082
  EVENT_API="http://127.0.0.1:$EVENT_API_PORT"
  local i
  for i in $(seq 1 30); do
    # If our forward died (e.g. port already bound by a stale process), fail
    # loudly instead of probing a foreign listener on the same port.
    if ! kill -0 "$PF_PID" 2>/dev/null; then
      echo "ERROR: event-api port-forward exited early (port $EVENT_API_PORT in use?)" >&2; exit 1
    fi
    curl -sf "$EVENT_API/healthz" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "ERROR: event-api port-forward not ready" >&2; exit 1
}

session_stream_id() { k get agentsession "$1" -n "${2:-default}" -o jsonpath='{.status.sessionID}'; }
events_get() { curl -sf "$EVENT_API/v1/sessions/$1/events?namespace=${2:-default}"; }
post_event() { # SID TYPE PAYLOAD_JSON [NS]
  curl -sf -X POST "$EVENT_API/v1/sessions/$1/events?namespace=${4:-default}" \
    -H 'Content-Type: application/json' \
    -d "{\"type\":\"$2\",\"payload\":$3}"
}
