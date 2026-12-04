#!/usr/bin/env bash
# harness example: platform-provided image, zero user code, real LLM,
# two turns in one session (turn 2 proves multi-turn memory), then two
# direct queries through the example-level agent gateway (same session).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-harness:dev runtime/Dockerfile "$REPO_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready harness-agent
restart_agent harness-agent

# Both turns share harness-session: the runtime persists history only for
# session tasks, so the first turn must be in the session for the second
# turn to recall it ("the same prices" is only knowable from history).
k apply -f agentsession.yaml
reset_task harness-task
k apply -f agenttask.yaml
wait_task_succeeded harness-task
echo "Turn 1 response:"; task_output harness-task; echo

# Session continuity: second turn sees the first turn's history.
reset_task harness-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded harness-session-task
echo "Turn 2 response (same session):"; task_output harness-session-task; echo

task_output harness-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output harness-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output harness-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output harness-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }

# 3. Direct query via the agent gateway (bypasses operator dispatch).
# Reuses harness-session: the gateway path shares the PVC-backed history
# with the AgentTask turns above, and the runtime's per-session lock
# serializes both paths. No own EXIT trap here — lib.sh's pf_start owns it.
build_and_load example-harness-gateway:dev gateway/Dockerfile "$EXAMPLES_ROOT"
k apply -f gateway-deployment.yaml
# Same-tag rebuild: restart so the freshly built gateway image is picked up.
k rollout restart deployment/agent-gateway
k rollout status deployment/agent-gateway --timeout=300s
pf_start agent-gateway default 18090 8080
GW="http://127.0.0.1:18090"
for i in $(seq 1 30); do
  if ! kill -0 "$PF_PID" 2>/dev/null; then
    echo "ERROR: gateway port-forward exited early (port 18090 in use?)" >&2; exit 1
  fi
  curl -sf "$GW/healthz" >/dev/null 2>&1 && break
  sleep 1
done
curl -sf "$GW/healthz" >/dev/null 2>&1 || { echo "ERROR: gateway port-forward not ready" >&2; exit 1; }

GW_QUERY="$GW/v1/agents/harness-agent/sessions/harness-session/query"
gw1=$(curl -sS --max-time 180 -X POST "$GW_QUERY" -H 'Content-Type: application/json' \
  -d '{"prompt":"Notebooks cost 3 yuan each and pens cost 2 yuan each. I bought 7 items in total and paid exactly 18 yuan. How many notebooks and how many pens did I buy? Think it through, then reply with exactly one line in the form: NOTEBOOKS=<n> PENS=<n>"}')
echo "Gateway turn 1 response:"; echo "$gw1"; echo
gw2=$(curl -sS --max-time 180 -X POST "$GW_QUERY" -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}')
echo "Gateway turn 2 response (same session):"; echo "$gw2"; echo

echo "$gw1" | grep -q 'NOTEBOOKS=4' || { echo "ERROR: gateway turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
echo "$gw1" | grep -q 'PENS=3' || { echo "ERROR: gateway turn 1 missing PENS=3" >&2; exit 1; }
echo "$gw2" | grep -q 'DIFF=2' || { echo "ERROR: gateway turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "HARNESS EXAMPLE OK"
