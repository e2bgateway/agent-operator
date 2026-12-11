#!/usr/bin/env bash
# a2a example: a2a-sdk agent dispatched natively through an AgentRuntime
# (protocol a2a), real LLM, two turns in one session (turn 2 proves
# multi-turn memory), then two SDK queries via query-cli (same session).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-a2a:dev "$EXAMPLES_ROOT/a2a-agent/Dockerfile" "$EXAMPLES_ROOT"
k apply -f agentruntime.yaml
apply_llm_manifest managedagent.yaml
wait_agent_ready a2a-agent
# A same-tag rebuild does not change the StatefulSet spec, so kind's new
# image would never reach the running pod. Restart so every run uses the
# freshly built image and a clean in-memory task store.
restart_agent a2a-agent

# Both turns share a2a-session: the operator's A2A adapter maps the session
# id to the A2A contextId, and the executor's per-context transcript carries
# turn 1 into turn 2 ("the same prices" is only knowable from history).
k apply -f agentsession.yaml
reset_task a2a-task
k apply -f agenttask.yaml
wait_task_succeeded a2a-task
echo "Turn 1 response:"; task_output a2a-task; echo

reset_task a2a-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded a2a-session-task
echo "Turn 2 response (same session):"; task_output a2a-session-task; echo

task_output a2a-task | grep -q '"text"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output a2a-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output a2a-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output a2a-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
# SDK queries through query-cli (session-scoped AgentTasks), reusing
# a2a-session: the same per-context transcript as the AgentTask turns above.
# No own EXIT trap — lib.sh's pf_start owns it.
event_api_start
q1=$(agent_query a2a-agent a2a-session "Notebooks cost 3 yuan each and pens cost 2 yuan each. I bought 7 items in total and paid exactly 18 yuan. How many notebooks and how many pens did I buy? Think it through, then reply with exactly one line in the form: NOTEBOOKS=<n> PENS=<n>")
echo "SDK query turn 1 response:"; echo "$q1"; echo
q2=$(agent_query a2a-agent a2a-session "Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>")
echo "SDK query turn 2 response (same session):"; echo "$q2"; echo
echo "$q1" | grep -q 'NOTEBOOKS=4' || { echo "ERROR: query turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
echo "$q1" | grep -q 'PENS=3' || { echo "ERROR: query turn 1 missing PENS=3" >&2; exit 1; }
echo "$q2" | grep -q 'DIFF=2' || { echo "ERROR: query turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "A2A EXAMPLE OK"
