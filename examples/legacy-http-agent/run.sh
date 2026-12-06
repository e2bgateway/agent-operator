#!/usr/bin/env bash
# legacy-http example: one-shot task, event-mode session lifecycle, the
# three session execution modes, and a direct query through the shared
# agent gateway. No LLM credentials needed (mock runtime).
# No EXIT trap here on purpose: lib.sh's event_api_start owns the EXIT trap
# that cleans up the event-api port-forward.
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster

echo "== 1. apply agent + tool + builtin catalog =="
k apply -f agenttool.yaml -f managedagent.yaml -f builtin-tools/
wait_agent_ready demo

echo "== 2. one-shot legacy task =="
reset_task demo-task
k apply -f agenttask.yaml
wait_task_succeeded demo-task
task_output demo-task; echo

echo "== 3. event-mode session (sandbox + event API) =="
k apply -f sandboxtemplate.yaml -f agentenvironment.yaml -f agentsession-eventmode.yaml
k wait --for=jsonpath='{.status.phase}'=Running agentsession/demo-event-session --timeout=300s
event_api_start
SID="$(session_stream_id demo-event-session)"
post_event "$SID" user.message '{"text":"hello from run.sh"}'
# sed instead of head: head exits early and would SIGPIPE the pipeline
# under `set -o pipefail`.
events_get "$SID" | python3 -m json.tool | sed -n '1,40p'

echo "== 4. append-to-session task =="
reset_task demo-append
k apply -f agenttask-append.yaml
wait_task_succeeded demo-append
EVENTS="$(events_get "$SID")"
grep -q 'append-to-session says hello' <<<"$EVENTS"

echo "== 5. pause / resume =="
k patch agentsession demo-event-session --type=merge -p '{"spec":{"desiredState":"Paused"}}'
k wait --for=jsonpath='{.status.phase}'=Paused agentsession/demo-event-session --timeout=120s
k patch agentsession demo-event-session --type=merge -p '{"spec":{"desiredState":"Running"}}'
k wait --for=jsonpath='{.status.phase}'=Running agentsession/demo-event-session --timeout=120s

echo "== 6. interrupt =="
reset_task demo-interrupt
k apply -f agenttask-interrupt.yaml
wait_task_succeeded demo-interrupt
EVENTS="$(events_get "$SID")"
grep -q 'session.interrupted' <<<"$EVENTS"

echo "== 7. create-session task =="
# Step 6 left demo-event-session Paused (interrupt sets desiredState=Paused).
# create-session provisions its own <task>-sess session, so it is independent
# of that pause — no resume patch needed here (pkg/task/session_mode.go).
reset_task demo-create
k apply -f agenttask-create.yaml
wait_task_succeeded demo-create
k get agentsession demo-create-sess -o jsonpath='{.status.phase}'; echo

echo "== 8. direct query via the agent gateway =="
# demo-session is a plain (non-event-mode) session; the mock runtime echoes
# the input back under an "echo" key. No own EXIT trap — lib.sh owns it.
k apply -f agentsession.yaml
ensure_gateway
GW_OUT="$(curl -sS --max-time 190 -X POST "$GATEWAY_URL/v1/agents/demo/sessions/demo-session/query" \
  -H 'Content-Type: application/json' -d '{"prompt":"hello via gateway"}')"
echo "$GW_OUT"
grep -q 'echo' <<<"$GW_OUT" || { echo "ERROR: gateway response missing echo" >&2; exit 1; }

echo "LEGACY-HTTP EXAMPLE OK"
