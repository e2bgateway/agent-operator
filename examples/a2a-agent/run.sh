#!/usr/bin/env bash
# a2a example: a2a-sdk agent bridged through the runtime contract, real LLM,
# two turns in one session (turn 2 proves multi-turn memory).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-a2a:dev "$EXAMPLES_ROOT/a2a-agent/Dockerfile" "$EXAMPLES_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready a2a-agent
# A same-tag rebuild does not change the StatefulSet spec, so kind's new
# image would never reach the running pod — and the shim's in-memory task
# state (keyed by task name) would serve stale outputs idempotently.
# Restart the pod so every run uses the freshly built image.
k rollout restart statefulset/a2a-agent
k rollout status statefulset/a2a-agent --timeout=300s
wait_agent_ready a2a-agent

# Both turns share a2a-session: the shim maps the session id to the A2A
# contextId, and the executor's per-context transcript carries turn 1 into
# turn 2 ("the same prices" is only knowable from history).
k apply -f agentsession.yaml
reset_task a2a-task
k apply -f agenttask.yaml
wait_task_succeeded a2a-task
echo "Turn 1 response:"; task_output a2a-task; echo

reset_task a2a-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded a2a-session-task
echo "Turn 2 response (same session):"; task_output a2a-session-task; echo

task_output a2a-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output a2a-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output a2a-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output a2a-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "A2A EXAMPLE OK"
