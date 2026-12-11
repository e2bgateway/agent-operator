# A2A SDK agent (type 2)

Native integration: an `AgentRuntime` (`protocol: a2a`) selected via
`ManagedAgent.spec.runtimeRef` makes the operator speak **A2A v0.3
JSON-RPC directly to your pod** — `message/send` (non-blocking) to submit,
`tasks/get` to poll, `tasks/cancel` to cancel. Your pod runs a **real A2A
endpoint** built with the [a2a-sdk](https://pypi.org/project/a2a-sdk/);
there is no contract shim in front of it.

This is integration type 2 of the six agent integration types: an agent
built on an **existing agent framework/protocol SDK**. Like the
[harness example](../harness-agent/README.md) it performs a **real LLM round-trip**
against an Anthropic-compatible gateway and demonstrates **multi-turn
session memory** — the model call happens inside an a2a-sdk
`AgentExecutor`, reached through the A2A protocol.

The scenario is a two-turn word problem: turn 1 solves a system of linear
equations (notebooks/pens prices and counts), turn 2 asks a follow-up that
only makes sense with turn 1's history ("using the same prices…"). Both
turns run as real A2A `message/send` calls in the same A2A context.

## How it works

```
operator (task controller, A2A adapter)
        |
        |  JSON-RPC message/send (blocking=false) + tasks/get
        |  (A2A protocol, pod IP :9000)
        v
A2A endpoint :9000  (a2a-sdk: AgentCard + DefaultRequestHandler
        |            + LLMAgentExecutor, served by uvicorn)
        |
        |  POST {endpoint}/v1/messages  (Authorization: Bearer <key>)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, `agent.py`:

- serves the **A2A endpoint on 0.0.0.0:9000**: an `AgentCard` (name
  `example-a2a-agent`, one `chat` skill, no streaming), a
  `DefaultRequestHandler` with an `InMemoryTaskStore`, and an
  `LLMAgentExecutor` whose `execute()` calls the real LLM via
  [`llm.chat`](../common/shim/llm.py);
- drives each turn as an **A2A Task lifecycle** with `TaskUpdater`:
  `start_work()` → LLM call → `add_artifact([TextPart(reply)])` →
  `complete()`. The operator's adapter submits with `blocking=false` and
  polls `tasks/get`, extracting the reply from the completed task's
  artifacts — a bare final `Message` (no Task) could never be polled;
- on LLM failure, marks the task `failed` with the error text (the
  adapter surfaces it as the AgentTask's failure message);
- serves a minimal **`GET /healthz` on :8080** — the operator's pod
  readiness/liveness probe port. It is a health endpoint only, not a
  task bridge.

The operator renders a StatefulSet + Service for `a2a-agent`, sets
`AGENT_MODEL_ENDPOINT` / `AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from
`spec.model` and the `llm-credentials` Secret, exposes the runtime port
9000 on the Service, and mounts the config (`systemPrompt`) and a
sessions PVC. The executor's system prompt mirrors `spec.systemPrompt`.
Dispatch waits for the `AgentRuntime` to be Ready
(`ManagedAgent` condition `RuntimeReady`).

### How session memory works

Memory is carried by the **A2A `contextId`**, end to end:

1. Both AgentTasks reference `a2a-session`; the operator's A2A adapter
   sets the message's `contextId` to the session name.
2. The a2a-sdk propagates a client-supplied `contextId` verbatim into
   the task and `RequestContext.context_id` (verified against 0.3.26).
3. The executor keeps a **per-context transcript** (`_histories`, keyed
   by `context_id`): it appends the user turn, replays the whole
   transcript to the LLM, and appends the assistant reply. Turn 2's "the
   same prices" is answered from turn 1's history. A per-context
   `asyncio.Lock` is held across the **whole turn** (append user → LLM
   call → append assistant), so concurrent turns in one session queue
   instead of interleaving into non-alternating roles; if the LLM call
   fails, the user turn is dropped so no dangling message poisons the
   next turn.

> **Honesty note on the mechanism:** the SDK's `InMemoryTaskStore` does
> **not** replay history across `message/send` calls (history replay is
> a Task-lifecycle feature the executor does not use), so the transcript
> is maintained by the executor itself, keyed by the protocol's
> `contextId` — not by the SDK. It lives **in process only**: a pod
> restart forgets it (the harness example persists to its PVC; this one
> does not use the session directory). Within a running pod, any number
> of turns in the same session share one transcript.

## Prerequisites

- docker, kind, helm, kubectl installed locally
- Go 1.26+ (the SDK query CLI runs via `go run` from the repo root)
- the shared examples cluster up (once per machine):

  ```bash
  examples/common/cluster-up.sh
  ```

- **LLM credentials in your shell** — the gateway env comes from `~/.zshrc`:

  ```bash
  source ~/.zshrc   # sets ANTHROPIC_BASE_URL, ANTHROPIC_AUTH_TOKEN, ANTHROPIC_MODEL
  ```

> **Warning — key handling:** `run.sh` creates the Kubernetes Secret
> `llm-credentials` from your shell environment (env → API server only).
> The key is **never stored in this repo**. Do not paste API keys into
> manifests, and do not commit rendered manifests with real values.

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

Expected output (abridged):

```
Turn 1 response:
{"artifacts":[...],"text":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"artifacts":[...],"text":"DIFF=2"}

SDK query turn 1 response:
{"artifacts":[...],"text":"NOTEBOOKS=4 PENS=3"}

SDK query turn 2 response (same session):
{"artifacts":[...],"text":"DIFF=2"}

A2A EXAMPLE OK
```

Turn 1 asks the model to solve "7 items, 18 yuan, notebooks 3 yuan / pens
2 yuan" and answer `NOTEBOOKS=<n> PENS=<n>` (the solution is 4 notebooks +
3 pens: 4×3 + 3×2 = 18). Turn 2 asks, **in the same session**, how much
more 2 notebooks cost than 2 pens "using the same prices" — the prices are
not restated, so the correct answer `DIFF=2` (2×3 − 2×2) proves the
executor replayed turn 1 from its per-context transcript. `run.sh`
machine-asserts `NOTEBOOKS=4`, `PENS=3`, and `DIFF=2`. The task output is
the A2A adapter's normalized shape: `text` (concatenated artifact text)
plus the raw `artifacts`. The script is idempotent — re-running it resets
the tasks and re-applies the manifests. The first build takes a few
minutes (pip installs the a2a-sdk and its HTTP server dependencies).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs
`common/shim/llm.py` and `a2a-agent/agent.py`):

```bash
docker build -t example-a2a:dev -f Dockerfile ..
kind load docker-image example-a2a:dev --name agent-examples
```

### 2. Create the LLM credentials Secret

```bash
kubectl create secret generic llm-credentials -n default \
  --from-literal=apiKey="$ANTHROPIC_AUTH_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -
```

### 3. Apply the AgentRuntime, then the ManagedAgent

`managedagent.yaml` contains `__MODEL_ENDPOINT__` / `__MODEL_NAME__`
placeholders that `run.sh` substitutes from your shell env. By hand:

```bash
kubectl apply -f agentruntime.yaml
sed -e "s|__MODEL_ENDPOINT__|$ANTHROPIC_BASE_URL|g" \
    -e "s|__MODEL_NAME__|$ANTHROPIC_MODEL|g" managedagent.yaml | kubectl apply -f -
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/a2a-agent --timeout=300s
```

The agent becomes Ready only once the `AgentRuntime` is Ready
(`RuntimeReady` condition) and the pod passes its probes.

### 4. Turn 1 (inside the session)

Both turns share `a2a-session`: the adapter maps the session name to the
A2A `contextId`, and the executor's per-context transcript is what lets
turn 2 recall turn 1.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/a2a-task --timeout=300s
kubectl get agenttask a2a-task -o jsonpath='{.status.output}'; echo
# {"artifacts":[...],"text":"NOTEBOOKS=4 PENS=3"}
```

### 5. Turn 2 — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/a2a-session-task --timeout=300s
kubectl get agenttask a2a-session-task -o jsonpath='{.status.output}'; echo
# {"artifacts":[...],"text":"DIFF=2"}
```

The second prompt ("Using the same prices…") never restates the prices;
the correct answer proves the executor replayed turn 1 from the transcript
keyed by the shared `contextId`.

### 6. Discover the AgentCard

The Service exposes the runtime port 9000, so the card is reachable
through a port-forward:

```bash
kubectl port-forward svc/a2a-agent 19000:9000 &
curl -s http://127.0.0.1:19000/.well-known/agent-card.json
```

The card's `url` field mirrors the request Host (through the port-forward
above it is `http://127.0.0.1:19000/`). The operator ignores it — it dials
the pod IP directly.

You can also send a raw A2A `message/send` — exactly what the operator's
adapter does (it adds `configuration.blocking: false` and polls
`tasks/get`):

```bash
curl -s -X POST http://127.0.0.1:19000/ -H 'Content-Type: application/json' -d '{
  "jsonrpc": "2.0", "id": "1", "method": "message/send",
  "params": {"message": {"role": "user", "messageId": "manual-1",
                         "parts": [{"kind": "text", "text": "Say hello."}]}}}'
```

## Via the SDK query CLI

`run.sh` finishes by sending the same two turns through
[`query-cli`](../common/query-cli/main.go) — a small Go CLI on the
[pkg/sdk](../../pkg/sdk/) client. It creates a session-scoped AgentTask
in the default dispatch mode (creating an event-mode AgentSession when
the named one does not exist), waits for the terminal phase, and prints
the task output JSON. Unlike the legacy [agent gateway](../README.md#choosing-agenttask-vs-agent-gateway),
this path **is** operator dispatch: admission, retries, and audit apply.
The queries reuse `a2a-session`, so they read and append the same
per-context transcript as the AgentTask turns above.

query-cli creates an event-mode session when the named one is absent,
but event-mode sessions stay Pending unless the agent (or session) has
an `environmentRef` — so this example, which has no environment, applies
`agentsession.yaml` up front. Each auto-create yields a fresh
generated-name session (`<agent>-<random>`): no cross-call continuity
unless the named session already exists.

From the repo root, with the event API port-forwarded
(`kubectl port-forward -n agent-system svc/agent-event-api 18082:8082`):

```bash
go run ./examples/common/query-cli \
  -namespace default -agent a2a-agent -session a2a-session \
  -event-api http://127.0.0.1:18082 \
  -prompt "Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"
# {"artifacts":[...],"text":"DIFF=2"}
```

`run.sh` wires the port-forward and the examples kube context
automatically (`event_api_start` + `agent_query` in `common/lib.sh`).

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `agentruntime.yaml` | AgentRuntime | `a2a-runtime` | Protocol selection: `a2a` on pod port 9000 |
| `managedagent.yaml` | ManagedAgent | `a2a-agent` | The agent workload (StatefulSet + Service, a2a image, model config, `runtimeRef: a2a-runtime`) |
| `agentsession.yaml` | AgentSession | `a2a-session` | Legacy-track session (Active/Idle semantics) shared by both turns |
| `agenttask.yaml` | AgentTask | `a2a-task` | Turn 1: notebooks/pens word problem, `sessionRef: a2a-session` |
| `agenttask-session.yaml` | AgentTask | `a2a-session-task` | Turn 2: "using the same prices… DIFF=?", same session |

## Troubleshooting

- **pip pin drift / `ImportError: A2AStarletteApplication`** — the example
  pins `a2a-sdk[http-server]==0.3.26` (the latest 0.3.x at implementation
  time). The 1.x line restructured the server surface: `a2a.server.apps`
  and `A2AStarletteApplication` were removed in favor of FastAPI route
  helpers and protobuf-derived types, so the 0.3.x API used here does not
  exist there. If you bump the pin to 1.x, expect to rewrite the server
  against the new API. The `[http-server]` extra is required — plain
  `a2a-sdk` does not pull in `starlette` / `sse-starlette` and
  `A2AStarletteApplication` raises `ImportError` without them.
- **Task stuck Running / `tasks/get` returns `submitted` forever** —
  executor completion semantics. The adapter polls `tasks/get` until a
  terminal state, so the executor must drive the Task to `completed`
  (or `failed`): `TaskUpdater.complete()` enqueues the final
  `TaskStatusUpdateEvent(completed, final=True)`. If you change the
  executor to enqueue a bare final `Message` instead, `message/send`
  returns a Message with no task id and dispatch fails.
- **Task Failed with an A2A JSON-RPC error** — the A2A endpoint rejected
  the request; the error is in the task conditions. Check the pod logs
  and try the raw `message/send` curl above to isolate operator
  vs. protocol problems.
- **Task Failed with an LLM HTTP error (401/404)** — same gateway issues as
  the [harness example](../harness-agent/README.md#troubleshooting): 401 means the
  Secret holds a stale token (re-run `run.sh` to refresh it); 404 means
  `spec.model.endpoint` is not the gateway **base** URL (the client appends
  `/v1/messages`).
- **Task Failed / stuck** — read the task conditions, then the pod logs:

  ```bash
  kubectl get agenttask a2a-task -o yaml   # status.conditions messages
  kubectl logs a2a-agent-0
  ```

- **Agent never becomes Ready** — `kubectl describe managedagent a2a-agent`
  and check the Conditions: `RuntimeReady=False` means `a2a-runtime` is
  missing or not Ready (`kubectl get agentruntime a2a-runtime -o yaml`).
  Image pull errors usually mean `example-a2a:dev` was not loaded into
  kind (step 1). A pod that never passes its probe is usually missing the
  :8080 `/healthz` listener.
- **Turn 2 fails the `DIFF=2` assertion / answers incoherently** — session
  history was not carried. Confirm both tasks have
  `sessionRef: a2a-session` and that the pod did not restart between turns
  (the transcript is in-process only — `kubectl get pod a2a-agent-0` shows
  RESTARTS). Then check that the executor keys `_histories` by
  `task.context_id`.
- **Re-run serves stale behavior after you changed the code** — the image
  tag `example-a2a:dev` is reused, so a rebuild does not change the
  StatefulSet spec and no rollout happens; `run.sh` therefore restarts the
  statefulset after applying. If you drive the steps by hand after a
  rebuild, restart it yourself.

## Cleanup

Delete in dependency order — tasks, then session, then the agent and its
runtime:

```bash
kubectl delete -f agenttask.yaml -f agenttask-session.yaml --ignore-not-found
kubectl delete -f agentsession.yaml --ignore-not-found
kubectl delete -f managedagent.yaml --ignore-not-found
kubectl delete -f agentruntime.yaml --ignore-not-found
```

The `llm-credentials` Secret is shared with the other LLM examples — delete
it only when you are done with all of them:

```bash
kubectl delete secret llm-credentials --ignore-not-found
```

Tear down the whole cluster when done with all examples:

```bash
kind delete cluster --name agent-examples
```
