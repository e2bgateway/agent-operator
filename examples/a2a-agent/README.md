# A2A SDK agent (type 2)

> **Honesty note:** the *native* platform integration — an `AgentRuntime` CRD
> with an A2A adapter selected via `ManagedAgent.spec.runtimeRef`, where the
> operator speaks A2A to your agent directly — is **Phase 2.5 and not
> implemented yet** (the field is reserved; see
> `docs/unimplemented-features.md`). This example is the closest equivalent
> today: your pod runs a **real A2A endpoint** built with the
> [a2a-sdk](https://pypi.org/project/a2a-sdk/), and the shared Python
> [contract shim](../common/shim/contract_shim.py) bridges operator tasks to
> A2A `message/send` calls **inside the pod**. The A2A protocol traffic is
> real (JSON-RPC over HTTP, AgentCard discovery); only the transport boundary
> differs from the future native adapter.

This is integration type 2 of the six agent integration types: an agent
built on an **existing agent framework/protocol SDK**. Like the
[harness example](../harness-agent/README.md) it performs a **real LLM round-trip**
against an Anthropic-compatible gateway and demonstrates **multi-turn
session memory** — but the model call happens inside an a2a-sdk
`AgentExecutor`, reached through the A2A protocol rather than directly.

The scenario is a two-turn word problem: turn 1 solves a system of linear
equations (notebooks/pens prices and counts), turn 2 asks a follow-up that
only makes sense with turn 1's history ("using the same prices…"). Both
turns run as real A2A `message/send` calls in the same A2A context.

## How it works

```
operator (task controller)
        |
        |  POST /tasks  (legacy runtime contract)
        v
contract shim :8080  (examples/common/shim/contract_shim.py)
        |
        |  JSON-RPC message/send  (A2A protocol, loopback)
        v
A2A endpoint :9000  (a2a-sdk: AgentCard + DefaultRequestHandler
        |            + LLMAgentExecutor, served by uvicorn)
        |
        |  POST {endpoint}/v1/messages  (Authorization: Bearer <key>)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, `agent.py`:

- starts an **A2A server on 127.0.0.1:9000** in a background thread: an
  `AgentCard` (name `example-a2a-agent`, one `chat` skill, no streaming),
  a `DefaultRequestHandler` with an `InMemoryTaskStore`, and an
  `LLMAgentExecutor` whose `execute()` calls the real LLM via
  [`llm.chat`](../common/shim/llm.py) and enqueues the reply as an agent
  `Message`;
- serves the five-endpoint runtime contract on **:8080** via
  `ContractServer(run)` (`POST /tasks`, `GET /tasks/{id}`, `DELETE /tasks/{id}`,
  `GET /tasks`, `GET /healthz` — see the
  [contract reference](../legacy-http-agent/README.md#contract-reference));
- on each task, `run()` sends a JSON-RPC `message/send` request to the local
  A2A endpoint — setting the A2A **`contextId` from the operator's session
  id** when the task carries a session — and extracts the text from the
  response (it handles both possible result shapes: a `Message` with
  `parts`, or a `Task` with `artifacts` / `status.message`), returning
  `{"response": <text>, "protocol": "a2a"}` as the task output.

The operator does the same thing as for every agent image: it renders a
StatefulSet + Service for `a2a-agent`, sets `AGENT_MODEL_ENDPOINT` /
`AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from `spec.model` and the
`llm-credentials` Secret, and mounts the config (`systemPrompt`) and a
sessions PVC. The executor's system prompt mirrors `spec.systemPrompt`.

### How session memory works

Memory is carried by the **A2A `contextId`**, end to end:

1. Both AgentTasks reference `a2a-session`; the operator sends the shim
   `session: {id: a2a-session, dir: /data/sessions}`.
2. `run()` puts that id into the A2A message's `contextId` field. The
   a2a-sdk propagates a client-supplied `contextId` verbatim into
   `RequestContext.context_id` (verified against 0.3.26).
3. The executor keeps a **per-context transcript** (`_histories`, keyed by
   `context_id`): it appends the user turn, replays the whole transcript to
   the LLM, and appends the assistant reply. Turn 2's "the same prices" is
   answered from turn 1's history. A per-context `asyncio.Lock` is held
   across the **whole turn** (append user → LLM call → append assistant),
   so concurrent AgentTask + gateway turns in one session queue instead of
   interleaving into non-alternating roles; if the LLM call fails, the
   user turn is dropped so no dangling message poisons the next turn.

> **Honesty note on the mechanism:** the SDK's `InMemoryTaskStore` does
> **not** replay history across `message/send` calls that return a plain
> `Message` (history replay is a Task-lifecycle feature), so the transcript
> is maintained by the executor itself, keyed by the protocol's `contextId`
> — not by the SDK. It lives **in process only**: a pod restart forgets it
> (the harness example persists to its PVC; this one does not use the
> session directory). Within a running pod, any number of turns in the same
> session share one transcript.

## Prerequisites

- docker, kind, helm, kubectl installed locally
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
{"protocol":"a2a","response":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"protocol":"a2a","response":"DIFF=2"}

Gateway turn 1 response:
{"protocol":"a2a","response":"NOTEBOOKS=4 PENS=3"}

Gateway turn 2 response (same session):
{"protocol":"a2a","response":"DIFF=2"}

A2A EXAMPLE OK
```

Turn 1 asks the model to solve "7 items, 18 yuan, notebooks 3 yuan / pens
2 yuan" and answer `NOTEBOOKS=<n> PENS=<n>` (the solution is 4 notebooks +
3 pens: 4×3 + 3×2 = 18). Turn 2 asks, **in the same session**, how much
more 2 notebooks cost than 2 pens "using the same prices" — the prices are
not restated, so the correct answer `DIFF=2` (2×3 − 2×2) proves the
executor replayed turn 1 from its per-context transcript. `run.sh`
machine-asserts `NOTEBOOKS=4`, `PENS=3`, and `DIFF=2`. Each reply travels
operator → shim → A2A `message/send` → executor → LLM and back. The script
is idempotent — re-running it resets the tasks and re-applies the manifests.
The first build takes a few minutes (pip installs the a2a-sdk and its HTTP
server dependencies).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs both
`common/shim/` and `a2a-agent/`):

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

### 3. Apply the ManagedAgent (substitute the model placeholders)

`managedagent.yaml` contains `__MODEL_ENDPOINT__` / `__MODEL_NAME__`
placeholders that `run.sh` substitutes from your shell env. By hand:

```bash
sed -e "s|__MODEL_ENDPOINT__|$ANTHROPIC_BASE_URL|g" \
    -e "s|__MODEL_NAME__|$ANTHROPIC_MODEL|g" managedagent.yaml | kubectl apply -f -
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/a2a-agent --timeout=300s
```

### 4. Turn 1 (inside the session)

Both turns share `a2a-session`: the shim maps the session id to the A2A
`contextId`, and the executor's per-context transcript is what lets turn 2
recall turn 1.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/a2a-task --timeout=300s
kubectl get agenttask a2a-task -o jsonpath='{.status.output}'; echo
# {"protocol":"a2a","response":"NOTEBOOKS=4 PENS=3"}
```

### 5. Turn 2 — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/a2a-session-task --timeout=300s
kubectl get agenttask a2a-session-task -o jsonpath='{.status.output}'; echo
# {"protocol":"a2a","response":"DIFF=2"}
```

The second prompt ("Using the same prices…") never restates the prices;
the correct answer proves the executor replayed turn 1 from the transcript
keyed by the shared `contextId`.

### 6. Discover the AgentCard inside the pod

The A2A endpoint listens on loopback **inside the pod** (it is not exposed
by the agent Service — the operator only talks to the shim on :8080). The
AgentCard is served at the well-known A2A discovery path:

```bash
kubectl exec a2a-agent-0 -- \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:9000/.well-known/agent-card.json').read().decode())"
```

You can also send a raw A2A `message/send` from inside the pod, bypassing
the shim entirely — this is exactly what a future native A2A adapter
(Phase 2.5) would do from outside:

```bash
kubectl exec a2a-agent-0 -- python -c "
import json, urllib.request
rpc = {'jsonrpc': '2.0', 'id': '1', 'method': 'message/send',
       'params': {'message': {'role': 'user', 'messageId': 'manual-1',
                              'parts': [{'kind': 'text', 'text': 'Say hello.'}]}}}
req = urllib.request.Request('http://127.0.0.1:9000/',
    data=json.dumps(rpc).encode(),
    headers={'Content-Type': 'application/json'}, method='POST')
print(urllib.request.urlopen(req, timeout=120).read().decode())
"
```

## Via the agent gateway

`run.sh` finishes by sending the same two turns through the shared **agent
gateway** (`examples/common/gateway`, deployed by `ensure_gateway` in
`examples/common/lib.sh`) — a synchronous HTTP front door that bypasses
AgentTask dispatch. The queries reuse `a2a-session`, so they read and
append the same per-context transcript as the AgentTask turns above. With
the port-forward up (`127.0.0.1:18091`):

```bash
curl -sS -X POST http://127.0.0.1:18091/v1/agents/a2a-agent/sessions/a2a-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}'
# {"protocol":"a2a","response":"DIFF=2"}
```

See the [selection guide](../README.md#choosing-agenttask-vs-agent-gateway)
for when to use which path.

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `a2a-agent` | The agent workload (StatefulSet + Service, a2a image, model config) |
| `agentsession.yaml` | AgentSession | `a2a-session` | Legacy-track session (Active/Idle semantics) shared by both turns |
| `agenttask.yaml` | AgentTask | `a2a-task` | Turn 1: notebooks/pens word problem, `sessionRef: a2a-session` |
| `agenttask-session.yaml` | AgentTask | `a2a-session-task` | Turn 2: "using the same prices… DIFF=?", same session |

## Troubleshooting

- **pip pin drift / `ImportError: A2AStarletteApplication`** — the example
  pins `a2a-sdk[http-server]==0.3.26` (the latest 0.3.x at implementation
  time). The 1.x line restructured the server surface: `a2a.server.apps`
  and `A2AStarletteApplication` were removed in favor of FastAPI route
  helpers and protobuf-derived types, so the 0.3.x API used here does not
  exist there. If you bump the pin to 1.x, expect to rewrite
  `start_a2a_server()` against the new API. The `[http-server]` extra is
  required — plain `a2a-sdk` does not pull in `starlette` / `sse-starlette`
  and `A2AStarletteApplication` raises `ImportError` without them.
- **Task Failed with `no text in A2A response`** — executor completion
  semantics. With a2a-sdk 0.3.x, enqueuing a final agent `Message` makes
  `message/send` return that `Message` directly. If you change the executor
  to create a **Task** (e.g. enqueue `TaskStatusUpdateEvent` with
  `state=working`), you must also enqueue a final
  `TaskStatusUpdateEvent(status=TaskStatus(state=TaskState.completed),
  final=True)` — otherwise the call hangs or returns a Task stuck in
  `submitted`/`working` with no text. `run()` already extracts text from
  `artifacts` and `status.message` for the Task shape.
- **Task Failed with `A2A JSON-RPC error`** — the A2A endpoint rejected the
  request; the error payload is included in the task output. Check the pod
  logs and try the raw `message/send` exec command above to isolate shim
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
  and check the Conditions. Image pull errors usually mean
  `example-a2a:dev` was not loaded into kind (step 1).
- **Turn 2 fails the `DIFF=2` assertion / answers incoherently** — session
  history was not carried. Confirm both tasks have
  `sessionRef: a2a-session` and that the pod did not restart between turns
  (the transcript is in-process only — `kubectl get pod a2a-agent-0` shows
  RESTARTS). Then check that `run()` still sets `contextId` from the session
  id and that the executor keys `_histories` by `context.context_id`.
- **Re-run serves stale outputs (e.g. an old answer after you changed the
  code)** — two compounding causes, both handled by `run.sh`: (1) the image
  tag `example-a2a:dev` is reused, so a rebuild does not change the
  StatefulSet spec and no rollout happens — `run.sh` therefore runs
  `kubectl rollout restart statefulset/a2a-agent` after applying; (2) the
  shim's task store is in-memory and keyed by task **name**, and the
  operator reuses the name as the runtime taskId — a deleted-and-recreated
  AgentTask hitting the same live pod would get the cached output
  idempotently. The restart clears that state. If you drive the steps by
  hand after a rebuild, restart the statefulset yourself.

## Cleanup

Delete in dependency order — tasks, then session, then the agent:

```bash
kubectl delete -f agenttask.yaml -f agenttask-session.yaml --ignore-not-found
kubectl delete -f agentsession.yaml --ignore-not-found
kubectl delete -f managedagent.yaml --ignore-not-found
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
