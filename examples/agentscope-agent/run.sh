#!/usr/bin/env bash
# agentscope example: AgentScope ReActAgent served by agentscope-runtime's
# AgentApp and dispatched natively through an AgentRuntime (protocol
# agentscope), real LLM, two turns in one session (turn 2 proves multi-turn
# memory via the agent's native InMemoryMemory), then two SDK queries via
# query-cli (same session).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-agentscope:dev "$EXAMPLES_ROOT/agentscope-agent/Dockerfile" "$EXAMPLES_ROOT"
k apply -f agentruntime.yaml
apply_llm_manifest managedagent.yaml
wait_agent_ready agentscope-agent
# Same-tag rebuilds never reach the running pod otherwise; restart also
# clears the in-process per-session memories.
restart_agent agentscope-agent

# Both turns share agentscope-session: the Agent API session_id keys one
# ReActAgent, and its InMemoryMemory carries turn 1 into turn 2 ("the same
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

task_output agentscope-task | grep -q '"text"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output agentscope-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output agentscope-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output agentscope-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
# SDK queries through query-cli (session-scoped AgentTasks), reusing
# agentscope-session: the same per-session memory as the AgentTask turns
# above. No own EXIT trap — lib.sh owns it.
event_api_start
q1=$(agent_query agentscope-agent agentscope-session "Notebooks cost 3 yuan each and pens cost 2 yuan each. I bought 7 items in total and paid exactly 18 yuan. How many notebooks and how many pens did I buy? Think it through, then reply with exactly one line in the form: NOTEBOOKS=<n> PENS=<n>")
echo "SDK query turn 1 response:"; echo "$q1"; echo
q2=$(agent_query agentscope-agent agentscope-session "Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>")
echo "SDK query turn 2 response (same session):"; echo "$q2"; echo
echo "$q1" | grep -q 'NOTEBOOKS=4' || { echo "ERROR: query turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
echo "$q1" | grep -q 'PENS=3' || { echo "ERROR: query turn 1 missing PENS=3" >&2; exit 1; }
echo "$q2" | grep -q 'DIFF=2' || { echo "ERROR: query turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "AGENTSCOPE EXAMPLE OK"
