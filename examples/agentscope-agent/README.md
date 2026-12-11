# AgentScope agent (type 3)

Native integration: an `AgentRuntime` (`protocol: agentscope`) selected
via `ManagedAgent.spec.runtimeRef` makes the operator speak the
**agentscope-runtime Agent API directly to your pod** — `POST /process`
with an `AgentRequest`, consuming the SSE `AgentResponse` stream. Your
pod runs a **real [AgentScope](https://pypi.org/project/agentscope/)
`ReActAgent`** served by
[agentscope-runtime](https://pypi.org/project/agentscope-runtime/)'s
`AgentApp`; there is no contract shim in front of it.

This is integration type 3 of the six agent integration types: an agent
built on an **existing agent framework SDK**. Like the
[harness example](../harness-agent/README.md) it performs a **real LLM round-trip**
against an Anthropic-compatible gateway and demonstrates **multi-turn
session memory** — the model call happens inside AgentScope's
`ReActAgent` → `AnthropicChatModel` pipeline, not in hand-written code.

The scenario is a two-turn word problem: turn 1 solves a system of linear
equations (notebooks/pens prices and counts), turn 2 asks a follow-up that
only makes sense with turn 1's history ("using the same prices…"). Both
turns run against the same `ReActAgent` instance, keyed by the Agent API
`session_id` (the operator's session name).

## How it works

```
operator (task controller, AgentScope adapter)
        |
        |  POST /process  (AgentRequest JSON -> SSE AgentResponse frames)
        v
agentscope-runtime AgentApp :8090  (FastAPI/uvicorn)
        |
        |  @app.query handler: input msgs -> ReActAgent(session_id)
        v
AgentScope ReActAgent  (one per session_id, native InMemoryMemory)
        |
        |  AnthropicChatFormatter + AnthropicChatModel (anthropic SDK)
        |  POST {endpoint}/v1/messages  (x-api-key: <key>)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, `agent.py`:

- builds one **`ReActAgent` per `session_id`** (`_agents` dict):
  `AnthropicChatModel` (non-streaming, `base_url` pointed at the gateway
  via `client_kwargs`), `AnthropicChatFormatter`, and a native
  **`InMemoryMemory`** — the SDK's own conversation history, not a
  hand-rolled transcript;
- serves the Agent API with **`AgentApp`** (agentscope-runtime) on
  **0.0.0.0:8090**: the `@app.query(framework="agentscope")` handler
  receives the request's input already converted to agentscope `Msg`s,
  runs the session's agent, and yields the reply; the runtime streams it
  as SSE frames (`response created/in_progress`, message + content
  frames, terminal `response completed` with the output message);
- yields the reply as a **TextBlock list**
  (`[{"type": "text", "text": ...}]`): the runtime's stream adapter
  emits the terminal *completed content* frame — which the operator's
  adapter aggregates into the task output — only for block-list
  content, not for plain string content;
- serves a minimal **`GET /healthz` on :8080** — the operator's pod
  readiness/liveness probe port. It is a health endpoint only, not a
  task bridge.

The operator renders a StatefulSet + Service for `agentscope-agent`, sets
`AGENT_MODEL_ENDPOINT` / `AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from
`spec.model` and the `llm-credentials` Secret, exposes the runtime port
8090 on the Service, and mounts the config (`systemPrompt`) and a
sessions PVC. The agent's `sys_prompt` mirrors `spec.systemPrompt`.
Dispatch waits for the `AgentRuntime` to be Ready (`ManagedAgent`
condition `RuntimeReady`). The adapter aggregates the stream's completed
content into the task output `{"text": ..., "content": [...]}` and reads
token usage from the terminal response frame when present.

### How session memory works

Memory is carried by **AgentScope's native `InMemoryMemory`**, end to end:

1. Both AgentTasks reference `agentscope-session`; the operator's
   AgentScope adapter sends `session_id: agentscope-session` in the
   `AgentRequest`.
2. The handler keys `_agents` by `request.session_id`, so both turns hit
   the **same `ReActAgent`** and therefore the same `InMemoryMemory`.
3. `ReActAgent.reply()` records the user `Msg` in memory, replays the
   whole history through `AnthropicChatFormatter` to the model, and
   records the assistant reply. Turn 2's "the same prices" is answered
   from turn 1's history.

**Cleanup on exception:** `reply()` appends the user turn *before* the
model call. If the call fails, `ask()` deletes every message the failed
turn added (snapshot of message ids before the call, `memory.delete(added)`
on exception), so a failed turn never leaves a dangling user message to
poison the next turn. The handler's exception surfaces as a
`response failed` SSE frame, which the adapter maps to a Failed
AgentTask.

Everything runs on uvicorn's single event loop, so the async
Anthropic/httpx client keeps its pooled connections on one loop; a
per-session `asyncio.Lock` serializes turns so concurrent requests in one
session cannot interleave their memory writes.

> **Honesty note on the mechanism:** the history lives **in process only**:
> a pod restart forgets it (the harness example persists to its PVC; this
> one does not use the session directory). Within a running pod, any
> number of turns in the same session share one agent and one memory.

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
{"content":[{"text":"NOTEBOOKS=4 PENS=3","type":"text"}],"text":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"content":[{"text":"DIFF=2","type":"text"}],"text":"DIFF=2"}

SDK query turn 1 response:
{"content":[{"text":"NOTEBOOKS=4 PENS=3","type":"text"}],"text":"NOTEBOOKS=4 PENS=3"}

SDK query turn 2 response (same session):
{"content":[{"text":"DIFF=2","type":"text"}],"text":"DIFF=2"}

AGENTSCOPE EXAMPLE OK
```

Turn 1 asks the model to solve "7 items, 18 yuan, notebooks 3 yuan / pens
2 yuan" and answer `NOTEBOOKS=<n> PENS=<n>` (the solution is 4 notebooks +
3 pens: 4×3 + 3×2 = 18). Turn 2 asks, **in the same session**, how much
more 2 notebooks cost than 2 pens "using the same prices" — the prices are
not restated, so the correct answer `DIFF=2` (2×3 − 2×2) proves the
`ReActAgent` replayed turn 1 from its `InMemoryMemory`. `run.sh`
machine-asserts `NOTEBOOKS=4`, `PENS=3`, and `DIFF=2`. The script is
idempotent — re-running it resets the tasks and re-applies the manifests.
The first build takes a few minutes (pip installs AgentScope,
agentscope-runtime, and their fairly large dependency trees).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs
`agentscope-agent/`):

```bash
docker build -t example-agentscope:dev -f Dockerfile ..
kind load docker-image example-agentscope:dev --name agent-examples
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
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/agentscope-agent --timeout=300s
```

The agent becomes Ready only once the `AgentRuntime` is Ready
(`RuntimeReady` condition) and the pod passes its probes.

### 4. Turn 1 (inside the session)

Both turns share `agentscope-session`: the handler keys one `ReActAgent`
by the `session_id`, and its `InMemoryMemory` is what lets turn 2 recall
turn 1.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/agentscope-task --timeout=300s
kubectl get agenttask agentscope-task -o jsonpath='{.status.output}'; echo
# {"content":[{"text":"NOTEBOOKS=4 PENS=3","type":"text"}],"text":"NOTEBOOKS=4 PENS=3"}
```

### 5. Turn 2 — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/agentscope-session-task --timeout=300s
kubectl get agenttask agentscope-session-task -o jsonpath='{.status.output}'; echo
# {"content":[{"text":"DIFF=2","type":"text"}],"text":"DIFF=2"}
```

The second prompt ("Using the same prices…") never restates the prices;
the correct answer proves the agent replayed turn 1 from the memory keyed
by the shared `session_id`.

### 6. Watch the agent work / call /process by hand

AgentScope prints each reasoning step to stdout (the Dockerfile sets
`PYTHONUNBUFFERED=1`):

```bash
kubectl logs agentscope-agent-0 | tail -20
```

The Service exposes the runtime port 8090, so the Agent API is reachable
through a port-forward — this is exactly what the operator's adapter
calls:

```bash
kubectl port-forward svc/agentscope-agent 18090:8090 &
curl -sN -X POST http://127.0.0.1:18090/process -H 'Content-Type: application/json' \
  -d '{"input":[{"role":"user","content":[{"type":"text","text":"Say hello."}]}],"session_id":"manual","stream":true}'
```

The response is an SSE stream of `data:` JSON frames ending with the
terminal `response completed` frame (the operator's adapter also accepts
a `data: [DONE]` terminator, which the mock runtime emits).

## Via the SDK query CLI

`run.sh` finishes by sending the same two turns through
[`query-cli`](../common/query-cli/main.go) — a small Go CLI on the
[pkg/sdk](../../pkg/sdk/) client. It creates a session-scoped AgentTask
in the default dispatch mode (creating an event-mode AgentSession when
the named one does not exist), waits for the terminal phase, and prints
the task output JSON. Unlike the legacy [agent gateway](../README.md#choosing-agenttask-vs-agent-gateway),
this path **is** operator dispatch: admission, retries, and audit apply.
The queries reuse `agentscope-session`, so they read and append the same
per-session `InMemoryMemory` as the AgentTask turns above.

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
  -namespace default -agent agentscope-agent -session agentscope-session \
  -event-api http://127.0.0.1:18082 \
  -prompt "Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"
# {"content":[{"text":"DIFF=2","type":"text"}],"text":"DIFF=2"}
```

`run.sh` wires the port-forward and the examples kube context
automatically (`event_api_start` + `agent_query` in `common/lib.sh`).

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `agentruntime.yaml` | AgentRuntime | `agentscope-runtime` | Protocol selection: `agentscope` on pod port 8090 |
| `managedagent.yaml` | ManagedAgent | `agentscope-agent` | The agent workload (StatefulSet + Service, agentscope image, model config, `runtimeRef: agentscope-runtime`) |
| `agentsession.yaml` | AgentSession | `agentscope-session` | Legacy-track session (Active/Idle semantics) shared by both turns |
| `agenttask.yaml` | AgentTask | `agentscope-task` | Turn 1: notebooks/pens word problem, `sessionRef: agentscope-session` |
| `agenttask-session.yaml` | AgentTask | `agentscope-session-task` | Turn 2: "using the same prices… DIFF=?", same session |

## Troubleshooting

- **`ImportError: cannot import name 'streamablehttp_client'` at pod
  startup** — mcp 2.x removed that symbol, but agentscope 1.0.21 imports it
  at package load. `requirements.txt` pins `mcp==1.30.0` for exactly this
  reason; if you bump agentscope, re-check the mcp constraint.
- **`ModuleNotFoundError: No module named 'tqdm'`** — agentscope 1.0.21
  imports tqdm (via `agentscope.evaluate`) without declaring it as a
  dependency. The pin in `requirements.txt` covers it.
- **`ImportError: The SQLAlchemy asyncio module requires ... greenlet`** —
  agentscope imports `sqlalchemy.ext.asyncio` at package load, and
  sqlalchemy 2.1 made greenlet an optional extra. `requirements.txt`
  therefore pins greenlet explicitly.
- **agentscope-runtime version drift** — the example pins
  `agentscope-runtime==1.1.6.post2`, verified against agentscope 1.0.21:
  `AgentApp` + `@app.query(framework="agentscope")` serve `POST /process`
  with the frame sequence the operator's adapter consumes. Newer releases
  may change the handler signature or stream adapter; re-verify the
  frames (the curl in step 6) before bumping.
- **Task succeeds but `text` is empty** — the handler yielded the reply
  as plain string content. The runtime's stream adapter emits the
  completed content frame the operator aggregates only for block-list
  content; keep the `[{"type": "text", "text": ...}]` form.
- **`client_args` deprecation warning / `TypeError`** — AgentScope 1.x
  renamed the `AnthropicChatModel` passthrough kwarg from `client_args` to
  `client_kwargs` (the old name still works but warns). This example uses
  `client_kwargs={"base_url": ...}`, which goes straight to
  `anthropic.AsyncAnthropic`.
- **Auth: x-api-key vs Bearer** — the anthropic SDK sends `x-api-key`, not
  `Authorization: Bearer` (which the stdlib [`llm.chat`](../common/shim/llm.py)
  helper uses). The example gateway accepts both. If your gateway only
  accepts Bearer, add
  `default_headers={"Authorization": "Bearer " + key}` to `client_kwargs`.
- **Task Failed with an LLM HTTP error (401/404)** — same gateway issues as
  the [harness example](../harness-agent/README.md#troubleshooting): 401 means the
  Secret holds a stale token (re-run `run.sh` to refresh it); 404 means
  `spec.model.endpoint` is not the gateway **base** URL (the anthropic SDK
  appends `/v1/messages`).
- **Pod logs empty although tasks succeed** — AgentScope prints its
  reasoning steps to stdout, which is block-buffered when piped. The
  Dockerfile sets `PYTHONUNBUFFERED=1`; keep it if you build your own
  image, otherwise `kubectl logs` stays empty until the process exits.
- **Task Failed / stuck** — read the task conditions, then the pod logs:

  ```bash
  kubectl get agenttask agentscope-task -o yaml   # status.conditions messages
  kubectl logs agentscope-agent-0
  ```

- **Agent never becomes Ready** — `kubectl describe managedagent agentscope-agent`
  and check the Conditions: `RuntimeReady=False` means `agentscope-runtime`
  is missing or not Ready (`kubectl get agentruntime agentscope-runtime -o yaml`).
  Image pull errors usually mean `example-agentscope:dev` was not loaded
  into kind (step 1). A pod that never passes its probe is usually missing
  the :8080 `/healthz` listener.
- **Turn 2 fails the `DIFF=2` assertion / answers incoherently** — session
  history was not carried. Confirm both tasks have
  `sessionRef: agentscope-session` and that the pod did not restart between
  turns (the memory is in-process only — `kubectl get pod agentscope-agent-0`
  shows RESTARTS). Then check that `agent_for()` still keys `_agents` by
  `request.session_id`.
- **Re-run serves stale behavior after you changed the code** — the image
  tag `example-agentscope:dev` is reused, so a rebuild does not change the
  StatefulSet spec and no rollout happens; `run.sh` therefore restarts the
  statefulset after applying (which also clears the session memories). If
  you drive the steps by hand after a rebuild, restart it yourself.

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
