#!/usr/bin/env bash
# agentscope example: AgentScope ReActAgent bridged through the runtime
# contract, real LLM, two turns in one session (turn 2 proves multi-turn
# memory via the agent's native InMemoryMemory), then two direct queries
# through the shared agent gateway (same session).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-agentscope:dev "$EXAMPLES_ROOT/agentscope-agent/Dockerfile" "$EXAMPLES_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready agentscope-agent
# Same-tag rebuilds never reach the running pod otherwise; restart also
# clears the shim's name-keyed in-memory task state.
restart_agent agentscope-agent

# Both turns share agentscope-session: the shim keys one ReActAgent by the
# session id, and its InMemoryMemory carries turn 1 into turn 2 ("the same
# prices" is only knowable from history).
k apply -f agentsession.yaml
reset_task agentscope-task
k apply -f agenttask.yaml
wait_task_succeeded agentscope-task
echo "Turn 1 response:"; task_output agentscope-task; echo

reset_task agentscope-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded agentscope-session-task
echo "Turn 2 response (same session):"; task_output agentscope-session-task; echo

task_output agentscope-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output agentscope-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output agentscope-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output agentscope-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
# Direct queries via the shared agent gateway (examples/common/gateway),
# reusing agentscope-session: the gateway path shares the same per-session
# history as the AgentTask turns above. No own EXIT trap — lib.sh owns it.
ensure_gateway
GW_QUERY="$GATEWAY_URL/v1/agents/agentscope-agent/sessions/agentscope-session/query"
gw1=$(curl -sS --max-time 190 -X POST "$GW_QUERY" -H 'Content-Type: application/json' \
  -d '{"prompt":"Notebooks cost 3 yuan each and pens cost 2 yuan each. I bought 7 items in total and paid exactly 18 yuan. How many notebooks and how many pens did I buy? Think it through, then reply with exactly one line in the form: NOTEBOOKS=<n> PENS=<n>"}')
echo "Gateway turn 1 response:"; echo "$gw1"; echo
gw2=$(curl -sS --max-time 190 -X POST "$GW_QUERY" -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}')
echo "Gateway turn 2 response (same session):"; echo "$gw2"; echo
echo "$gw1" | grep -q 'NOTEBOOKS=4' || { echo "ERROR: gateway turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
echo "$gw1" | grep -q 'PENS=3' || { echo "ERROR: gateway turn 1 missing PENS=3" >&2; exit 1; }
echo "$gw2" | grep -q 'DIFF=2' || { echo "ERROR: gateway turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "AGENTSCOPE EXAMPLE OK"
