# Legacy HTTP Runtime Contract — the baseline agent

This is integration type 5 of the six agent integration types: the operator
talks to the agent over a plain HTTP contract, and **any container image that
implements the five-endpoint contract below is an agent** — no SDK, no
framework, no sidecar required. This example uses the repo's mock runtime
(`runtime/`): it accepts a task, echoes the input back as
`{"echo": <input>}`, and reports success. No LLM and no API keys are needed.

## How it works

One-shot (legacy) task flow:

```
kubectl apply AgentTask
        |
        v
operator task controller ── POST /tasks ──> mock-runtime Pod (ManagedAgent "demo")
        |                                        |
        |<──── GET /tasks/{id} polling ──────────┘  (phase: running -> succeeded)
        v
AgentTask status.phase: Succeeded
AgentTask status.output: {"echo":{"msg":"hello from e2e"}}
```

Event-mode session flow (the second track this example exercises):

```
AgentSession + AgentEnvironment (+ SandboxTemplate)
        |
        v
session controller ──> sandbox Pod (agent-sandbox controller)
        |
        |  appends lifecycle events (session.created, sandbox.provisioning,
        |  session.started, session.paused, ...) and user.message events
        v
event store ──> agent-event-api  (GET /v1/sessions/{id}/events, SSE stream)
```

Session-mode AgentTasks (`append-to-session`, `create-session`, interrupt)
never call the runtime: they append events to the session's stream and
succeed once the event is durably stored.

## Prerequisites

- docker, kind, helm, kubectl installed locally
- the shared examples cluster up (once per machine):

  ```bash
  examples/common/cluster-up.sh
  ```

  This creates the kind cluster `agent-examples`, builds and loads the
  operator / toolserver / event-api / mock-runtime images, installs the
  operator via Helm and the agent-sandbox controller.

- **No LLM credentials needed** — the mock runtime echoes input.

All `kubectl` commands below assume the examples context. Either switch to
it once:

```bash
kubectl config use-context kind-agent-examples
```

or add `--context kind-agent-examples` to every command (`run.sh` does this
automatically via the `k` helper in `examples/common/lib.sh`).

## One command

```bash
./run.sh
```

Expected final line:

```
LEGACY-HTTP EXAMPLE OK
```

The script is idempotent — re-running it resets the tasks and re-applies the
manifests. It walks through the seven stages below, then finishes with a
direct query through the shared agent gateway (stage 8, see
[Via the agent gateway](#via-the-agent-gateway)).

## Manual walkthrough

### 1. Apply the agent, its tool, and the builtin tool catalog

```bash
kubectl apply -f agenttool.yaml -f managedagent.yaml -f builtin-tools/
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/demo --timeout=300s
```

The operator renders a StatefulSet + Service for `demo`. Check the workload:

```bash
kubectl get pods -l app.kubernetes.io/name=managed-agent,agent.managed.io/agent=demo
# NAME     READY   STATUS    RESTARTS   AGE
# demo-0   1/1     Running   0          30s
```

### 2. One-shot legacy task

```bash
kubectl apply -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/demo-task --timeout=300s
kubectl get agenttask demo-task -o jsonpath='{.status.output}'; echo
```

Expected output (the mock runtime echoes the task input):

```json
{"echo":{"msg":"hello from e2e"}}
```

`kubectl get agenttask demo-task -o yaml` shows `status.phase: Succeeded`.

### 3. Event-mode session (sandbox + event API)

```bash
kubectl apply -f sandboxtemplate.yaml -f agentenvironment.yaml -f agentsession-eventmode.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Running agentsession/demo-event-session --timeout=300s
```

The session controller provisions a sandbox Pod from the `mock-sandbox`
template and publishes lifecycle events. Reach the event API:

```bash
kubectl -n agent-system port-forward svc/agent-event-api 18082:8082 &
SID=$(kubectl get agentsession demo-event-session -o jsonpath='{.status.sessionID}')
curl -s "http://127.0.0.1:18082/v1/sessions/$SID/events?namespace=default" | python3 -m json.tool
```

The stream key is the session's `status.sessionID` (e.g.
`sess_fa9a2823-...`), and the `namespace` query parameter is required.
Expected: a JSON object `{"events": [...]}` containing, in order,
`session.created`, `sandbox.provisioning`, `session.started`.

Post a user message into the stream:

```bash
curl -s -X POST "http://127.0.0.1:18082/v1/sessions/$SID/events?namespace=default" \
  -H 'Content-Type: application/json' \
  -d '{"type":"user.message","payload":{"text":"hello from curl"}}'
# {"eventId":"evt_...","sequence":4}
```

### 4. append-to-session task

```bash
kubectl apply -f agenttask-append.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/demo-append --timeout=300s
kubectl get agenttask demo-append -o jsonpath='{.status.output}'; echo
# {"eventId":"evt_...","sequence":5,"sessionRef":"demo-event-session"}
curl -s "http://127.0.0.1:18082/v1/sessions/$SID/events?namespace=default" \
  | grep -o 'append-to-session says hello'
```

The task's input lands in the session stream as a `user.message` event; the
task output points at the stored event instead of a runtime result.

### 5. Pause / resume

```bash
kubectl patch agentsession demo-event-session --type=merge -p '{"spec":{"desiredState":"Paused"}}'
kubectl wait --for=jsonpath='{.status.phase}'=Paused agentsession/demo-event-session --timeout=120s
kubectl patch agentsession demo-event-session --type=merge -p '{"spec":{"desiredState":"Running"}}'
kubectl wait --for=jsonpath='{.status.phase}'=Running agentsession/demo-event-session --timeout=120s
```

`spec.desiredState` is declarative: the session controller owns the phase
transition and appends `session.paused` / `session.resumed` events.

### 6. Interrupt

```bash
kubectl apply -f agenttask-interrupt.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/demo-interrupt --timeout=300s
curl -s "http://127.0.0.1:18082/v1/sessions/$SID/events?namespace=default" \
  | grep -o 'session.interrupted'
kubectl get agentsession demo-event-session -o jsonpath='{.status.phase}'; echo
# Paused
```

An interrupt task (`execution.interrupt: true`) appends a
`session.interrupted` event and sets the session's `desiredState` to
`Paused`. The session stays Paused afterwards — resume it with the patch
from step 5 if you want it Running again.

### 7. create-session task

```bash
kubectl apply -f agenttask-create.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/demo-create --timeout=300s
kubectl get agentsession demo-create-sess -o jsonpath='{.status.phase}'; echo
# Running
```

`create-session` provisions its own session named `<task>-sess`
(`demo-create-sess`), independent of the paused `demo-event-session`. The
session carries the label `agent.managed.io/task=demo-create` and outlives
the task (no ownerReference). `create-session` tasks must use
`environmentRef`, not `sessionRef` (enforced by CEL validation).

## Via the agent gateway

Stage 8 of `run.sh` applies `agentsession.yaml` (`demo-session`) and sends
one query through the shared **agent gateway** (`examples/common/gateway`,
deployed by `ensure_gateway` in `examples/common/lib.sh`), bypassing
AgentTask dispatch. The mock runtime echoes the input back under an `echo`
key. With the port-forward up (`127.0.0.1:18091`):

```bash
curl -sS -X POST http://127.0.0.1:18091/v1/agents/demo/sessions/demo-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"hello via gateway"}'
# {"echo":{"prompt":"hello via gateway"}}
```

See the [selection guide](../README.md#choosing-agenttask-vs-agent-gateway)
for when to use which path.

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `demo` | The agent workload (StatefulSet + Service, mock-runtime image) |
| `agenttool.yaml` | AgentTool | `echo` | HTTP tool the agent may call |
| `builtin-tools/` | AgentTool (+ Secret) | `bash`, `read`, `write`, ... | Builtin tool catalog served by the toolserver |
| `agenttask.yaml` | AgentTask | `demo-task` | One-shot task, `execution.mode: legacy` (the default) |
| `agenttask-append.yaml` | AgentTask | `demo-append` | `append-to-session`: append input as `user.message` to `sessionRef` |
| `agenttask-interrupt.yaml` | AgentTask | `demo-interrupt` | `append-to-session` + `interrupt: true`: append `session.interrupted`, pause the session |
| `agenttask-create.yaml` | AgentTask | `demo-create` | `create-session`: provision `<task>-sess` from `environmentRef`, then append |
| `agentsession.yaml` | AgentSession | `demo-session` | Legacy-track session (Active/Idle semantics, no event stream) — applied by `run.sh` stage 8 for the gateway query |
| `agentsession-eventmode.yaml` | AgentSession | `demo-event-session` | Event-mode session (`execution.mode: asynchronous`): sandbox + event stream |
| `agentenvironment.yaml` | AgentEnvironment | `demo-environment` | Sandbox environment: template ref, network policy, idle/lifetime limits |
| `sandboxtemplate.yaml` | SandboxTemplate | `mock-sandbox` | Pod blueprint for sandboxes (agent-sandbox CRD) |
| `agentpolicy.yaml` | AgentPolicy | `restricted` | Optional governance — see below |
| `agentquota.yaml` | AgentQuota | `default` | Optional governance — see below |

AgentSession is dual-track: without `spec.execution` it keeps the legacy
Active/Idle lifecycle; with `execution.mode: asynchronous` it gets the
event-mode lifecycle (sandbox, event stream, `desiredState` pause/resume).

Optional governance (not applied by `run.sh`):

```bash
kubectl apply -f agentpolicy.yaml -f agentquota.yaml
```

- The `restricted` AgentPolicy selects agents labeled `tier: restricted`.
  `demo` has no such label, so the policy does **not** restrict it by
  default — label an agent to opt in.
- The AgentQuota named `default` is the one enforced by admission gates
  (agents, concurrent tasks, tokens per day); quotas with other names are
  aggregated but not enforced.

## Contract reference

The five endpoints every runtime image must implement (see
`pkg/runtime/client.go` for the operator-side client):

| Endpoint | Success codes | Purpose |
|---|---|---|
| `POST /tasks` | 200 / 202 | Accept a task (async — return immediately) |
| `GET /tasks/{id}` | 200 (404 = unknown task) | Poll task status |
| `DELETE /tasks/{id}` | 200 / 204 / 404 | Cancel / clean up a task |
| `GET /tasks` | 200 | List known task IDs |
| `GET /healthz` | 200 | Readiness probe |

`POST /tasks` request body:

```json
{
  "taskId": "demo-task",
  "input": {"msg": "hello from e2e"},
  "session": {"id": "...", "dir": "/data/sessions/..."},
  "tools": [ ... ],
  "policy": { ... },
  "sandbox": {"endpoint": "http://..."}
}
```

`session`, `tools`, `policy`, and `sandbox` are optional. `input` is the
AgentTask's `spec.input` verbatim.

`GET /tasks/{id}` response body:

```json
{
  "phase": "succeeded",
  "output": {"echo": {"msg": "hello from e2e"}},
  "error": "",
  "usage": {"inputTokens": 0, "outputTokens": 7}
}
```

`phase` is one of `running`, `succeeded`, `failed`. `output` is copied into
the AgentTask's `status.output`; on `failed`, `error` becomes the failure
message. `usage` is optional token accounting.

`GET /tasks` response body: a JSON array of task ID strings, e.g.
`["demo-task"]`. The operator uses the AgentTask's name as the `taskId`.
The mock runtime lists only in-flight tasks, so it returns `[]` when idle.

To try the contract by hand against the running agent:

```bash
kubectl port-forward svc/demo 18080:8080 &
curl -s http://127.0.0.1:18080/healthz
curl -s -X POST http://127.0.0.1:18080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"taskId":"manual-1","input":{"msg":"hi"}}'
curl -s http://127.0.0.1:18080/tasks/manual-1
# {"phase":"succeeded","output":{"echo":{"msg":"hi"}},...}
```

## Troubleshooting

- **Agent never becomes Ready** — `kubectl describe managedagent demo` and
  check the Conditions; then
  `kubectl get pods -l agent.managed.io/agent=demo` and
  `kubectl logs demo-0`. Image pull errors usually mean `mock-runtime:dev`
  was not loaded into kind (re-run `examples/common/cluster-up.sh`).
- **Task stuck or Failed** — `kubectl get agenttask <name> -o yaml` (read
  the `status.conditions` messages), then the runtime pod logs:
  `kubectl logs demo-0`. Session-mode tasks requeue with
  `SessionNotRunning` while the session is explicitly paused — resume it
  (step 5) or check `status.sessionID` is assigned.
- **Sandbox stays Pending / session never Running** — is the agent-sandbox
  controller installed?
  `kubectl get pods -n agent-sandbox-system`. `cluster-up.sh` installs it
  via `hack/install-agent-sandbox.sh`.
- **event-api returns 404** — the `?namespace=default` query parameter is
  required, and the stream key must be the session's `status.sessionID`
  (`sess_...`), not the AgentSession object name.
- **`port-forward ... address already in use`** — a stale forward from an
  earlier run holds port 18082: `pkill -f 'port-forward svc/agent-event-api'`
  and retry. `run.sh` fails loudly in this case instead of silently reusing
  a foreign listener.

## Cleanup

Delete in dependency order — tasks, then sessions, then environment and
sandbox template, then the agent and tools:

```bash
kubectl delete -f agenttask.yaml -f agenttask-append.yaml -f agenttask-interrupt.yaml -f agenttask-create.yaml --ignore-not-found
kubectl delete agentsession demo-create-sess --ignore-not-found   # created by the task, no manifest
kubectl delete -f agentsession-eventmode.yaml -f agentsession.yaml --ignore-not-found
kubectl delete -f agentenvironment.yaml -f sandboxtemplate.yaml --ignore-not-found
kubectl delete -f managedagent.yaml -f agenttool.yaml -f builtin-tools/ --ignore-not-found
kubectl delete -f agentpolicy.yaml -f agentquota.yaml --ignore-not-found
```

(`kubectl delete -f .` also works but deletes in arbitrary order; sessions
may linger briefly while finalizers run.)

Tear down the whole cluster when done with all examples:

```bash
kind delete cluster --name agent-examples
```
