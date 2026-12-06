# AutoGen agent (type 4b)

> **Honesty note:** unlike types 2 and 3, there is no missing native
> integration here — **framework agents are first-class today**. The
> framework lives **in your image**: the operator renders a StatefulSet +
> Service for it and speaks the same five-endpoint runtime contract it
> speaks to every agent, never seeing AutoGen itself. The only caveat
> this example carries is about **memory**: the per-session
> `AssistantAgent` and its model context are **in-process only** — a pod
> restart forgets every session (see
> [How session memory works](#how-session-memory-works)).

This is integration type 4b of the six agent integration types: an agent
built on an **existing agent framework**, running as a plain agent image.
Like the [LangGraph sibling](../langgraph-agent/README.md) (type 4a) it
performs a **real LLM round-trip** against an Anthropic-compatible gateway
and demonstrates **multi-turn session memory** — but the model call happens
inside AutoGen's `AssistantAgent` → `AnthropicChatCompletionClient`
pipeline, and the history is carried by the agent's own **model context**,
not hand-rolled code.

The scenario is a two-turn word problem: turn 1 solves a system of linear
equations (notebooks/pens prices and counts), turn 2 asks a follow-up that
only makes sense with turn 1's history ("using the same prices…"). Both
turns run against the same `AssistantAgent` instance, keyed by the
operator's session id — each `.run()` appends to the same context.

## How it works

```
operator (task controller)
        |
        |  POST /tasks  (legacy runtime contract)
        v
contract shim :8080  (examples/common/shim/contract_shim.py)
        |
        |  agent.run(task=<prompt>)  (in-process, one AssistantAgent
        |            per session id)
        v
AutoGen AssistantAgent  (native model_context = conversation history)
        |
        |  AnthropicChatCompletionClient (autogen-ext, anthropic SDK)
        |  POST {endpoint}/v1/messages  (x-api-key + Bearer)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, `agent.py`:

- builds one **`AnthropicChatCompletionClient`** (`base_url` pointed at the
  gateway, `max_tokens` 1024). The gateway's model name is not in AutoGen's
  built-in model registry, so `model_info` declares the capabilities
  explicitly;
- keeps a **dict of `AssistantAgent`s keyed by the operator's session id**
  (guarded by a lock). AutoGen's native persistence lives inside each
  agent: `run()` appends the user turn and the assistant reply to the
  agent's `model_context`, and the next `run()` replays that whole history
  to the model;
- serves the five-endpoint runtime contract on **:8080** via
  `ContractServer(run)` (`POST /tasks`, `GET /tasks/{id}`, `DELETE /tasks/{id}`,
  `GET /tasks`, `GET /healthz` — see the
  [contract reference](../legacy-http-agent/README.md#contract-reference));
- on each task, `run()` looks up (or creates) the session's agent and
  returns `{"response": <text>, "framework": "autogen"}` as the task
  output. Tasks without a session get a fresh throwaway agent, i.e.
  stateless behavior.

The operator does the same thing as for every agent image: it renders a
StatefulSet + Service for `autogen-agent`, sets `AGENT_MODEL_ENDPOINT` /
`AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from `spec.model` and the
`llm-credentials` Secret, and mounts the config (`systemPrompt`) and a
sessions PVC. The agent's system prompt mirrors `spec.systemPrompt`.

### The asyncio bridge

The shim runs each task in its own thread, but the AutoGen model client is
async (`AsyncAnthropic` under the hood). Calling `asyncio.run()` per task
would give every turn a fresh event loop while the httpx connection pool
stays bound to the old (closed) loop. Instead — exactly as in the
[AgentScope example](../agentscope-agent/agent.py) — one **persistent
event loop** runs in a background thread, and every task submits its
coroutine with `asyncio.run_coroutine_threadsafe`. All per-session agents
share the one model client, which is safe because every call runs on that
single loop.

### How session memory works

Memory is carried by **AutoGen's native `AssistantAgent` model context**,
end to end:

1. Both AgentTasks reference `autogen-session`; the operator sends the
   shim `session: {id: autogen-session, dir: /data/sessions}`.
2. `run()` keys the agent dict by `session["id"]`, so both turns hit the
   **same `AssistantAgent`**.
3. Turn 1's `agent.run(task=...)` appends `[user(notebooks/pens),
   assistant(NOTEBOOKS=4 PENS=3)]` to the agent's `model_context`. Turn 2's
   `run()` replays that history plus the new user turn to the model. "The
   same prices" is answered from turn 1's history.

A per-session `asyncio.Lock` serializes turns within a session, so
concurrent tasks cannot interleave their context writes.

**Cleanup on exception:** `AssistantAgent.run()` appends the user turn to
the model context *before* the model call, so a failed run still leaves the
user message behind. `ask()` snapshots the agent with `save_state()` before
each run and calls `load_state()` on any exception — the failed turn leaves
no dangling user message, and **earlier turns survive** (unlike a full
reset). This uses AutoGen's own state API, not private internals.

> **Honesty note on the mechanism:** the agent dict and every model context
> live **in process only**: a pod restart forgets them (the harness example
> persists to its PVC; this one does not use the session directory).
> AutoGen's `save_state()`/`load_state()` pair is the swap point for durable
> memory — the state dicts are JSON-serializable and could be written to the
> session directory or an external store — but this example deliberately
> stays dependency-light. Within a running pod, any number of turns in the
> same session share one agent and one history.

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
{"framework":"autogen","response":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"framework":"autogen","response":"DIFF=2"}

Gateway turn 1 response:
{"framework":"autogen","response":"NOTEBOOKS=4 PENS=3"}

Gateway turn 2 response (same session):
{"framework":"autogen","response":"DIFF=2"}

AUTOGEN EXAMPLE OK
```

Turn 1 asks the model to solve "7 items, 18 yuan, notebooks 3 yuan / pens
2 yuan" and answer `NOTEBOOKS=<n> PENS=<n>` (the solution is 4 notebooks +
3 pens: 4×3 + 3×2 = 18). Turn 2 asks, **in the same session**, how much
more 2 notebooks cost than 2 pens "using the same prices" — the prices are
not restated, so the correct answer `DIFF=2` (2×3 − 2×2) proves the agent
replayed turn 1 from its model context. `run.sh` machine-asserts
`NOTEBOOKS=4`, `PENS=3`, and `DIFF=2`. Each reply travels operator → shim →
`AssistantAgent` → `AnthropicChatCompletionClient` → LLM and back. The
script is idempotent — re-running it resets the tasks and re-applies the
manifests. The first build takes a few minutes (pip installs
autogen-agentchat, autogen-ext, and their dependency tree).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs both
`common/shim/` and `autogen-agent/`):

```bash
docker build -t example-autogen:dev -f Dockerfile ..
kind load docker-image example-autogen:dev --name agent-examples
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
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/autogen-agent --timeout=300s
```

### 4. Turn 1 (inside the session)

Both turns share `autogen-session`: the shim keys one `AssistantAgent` by
the session id, and its model context is what lets turn 2 recall turn 1.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/autogen-task --timeout=300s
kubectl get agenttask autogen-task -o jsonpath='{.status.output}'; echo
# {"framework":"autogen","response":"NOTEBOOKS=4 PENS=3"}
```

### 5. Turn 2 — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/autogen-session-task --timeout=300s
kubectl get agenttask autogen-session-task -o jsonpath='{.status.output}'; echo
# {"framework":"autogen","response":"DIFF=2"}
```

The second prompt ("Using the same prices…") never restates the prices;
the correct answer proves the agent replayed turn 1 from the model context
keyed by the shared session id.

### 6. Inspect the agent inside the pod

The AutoGen objects live in the shim process inside the pod. You can
query the contract directly:

```bash
kubectl logs autogen-agent-0 | tail -20
kubectl exec autogen-agent-0 -- \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/tasks').read().decode())"
```

Note the model context lives in the **serving process**, so a separate
`python -c` process cannot see it; to watch the history, add a log line in
`ask()` (e.g. `print(len((await agent.save_state())["llm_context"]["messages"]))`)
and rebuild.

## Via the agent gateway

`run.sh` finishes by sending the same two turns through the shared **agent
gateway** (`examples/common/gateway`, deployed by `ensure_gateway` in
`examples/common/lib.sh`) — a synchronous HTTP front door that bypasses
AgentTask dispatch. The queries reuse `autogen-session`, so they read and
append the same model context as the AgentTask turns above. With the
port-forward up (`127.0.0.1:18091`):

```bash
curl -sS -X POST http://127.0.0.1:18091/v1/agents/autogen-agent/sessions/autogen-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}'
# {"framework":"autogen","response":"DIFF=2"}
```

See the [selection guide](../README.md#choosing-agenttask-vs-agent-gateway)
for when to use which path.

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `autogen-agent` | The agent workload (StatefulSet + Service, autogen image, model config) |
| `agentsession.yaml` | AgentSession | `autogen-session` | Legacy-track session (Active/Idle semantics) shared by both turns |
| `agenttask.yaml` | AgentTask | `autogen-task` | Turn 1: notebooks/pens word problem, `sessionRef: autogen-session` |
| `agenttask-session.yaml` | AgentTask | `autogen-session-task` | Turn 2: "using the same prices… DIFF=?", same session |

## Troubleshooting

- **`TypeError: ... unexpected keyword argument 'temperature'`** —
  autogen-ext 0.7.5 always sends `temperature` on `messages.create`, but
  anthropic SDK ≥ 1.0 removed that parameter. `requirements.txt` pins
  `anthropic==0.125.0`, the last release that still accepts it; do not
  upgrade it without a matching autogen-ext release.
- **`ModuleNotFoundError: tiktoken`** — autogen-ext's anthropic client
  imports tiktoken at module load but only declares it under the
  openai/ollama extras. `requirements.txt` pins it explicitly.
- **`ValueError: model_info is required when model name is not
  recognized`** — the gateway's model name is not in AutoGen's built-in
  registry. `agent.py` passes an explicit `model_info`; keep it when
  changing the client construction.
- **Auth: x-api-key vs Bearer** — the anthropic SDK (under autogen-ext)
  sends `x-api-key`; this example also sets
  `default_headers={"Authorization": "Bearer " + key}` so Bearer-only
  gateways work too. The example gateway accepts both.
- **Task Failed with an LLM HTTP error (401/404)** — same gateway issues as
  the [harness example](../harness-agent/README.md#troubleshooting): 401 means the
  Secret holds a stale token (re-run `run.sh` to refresh it); 404 means
  `spec.model.endpoint` is not the gateway **base** URL (the anthropic SDK
  appends `/v1/messages`).
- **Turn 2 fails the `DIFF=2` assertion / answers incoherently** — session
  history was not carried. Confirm both tasks have
  `sessionRef: autogen-session` and that the pod did not restart between
  turns (the agents are in-process only — `kubectl get pod autogen-agent-0`
  shows RESTARTS). Then check that `agent_for()` still keys the dict by
  `session["id"]`.
- **Task Failed / stuck** — read the task conditions, then the pod logs:

  ```bash
  kubectl get agenttask autogen-task -o yaml   # status.conditions messages
  kubectl logs autogen-agent-0
  ```

- **Agent never becomes Ready** — `kubectl describe managedagent autogen-agent`
  and check the Conditions. Image pull errors usually mean
  `example-autogen:dev` was not loaded into kind (step 1).
- **Re-run serves stale outputs (e.g. an old answer after you changed the
  code)** — two compounding causes, both handled by `run.sh` via
  `restart_agent`: (1) the image tag `example-autogen:dev` is reused, so
  a rebuild does not change the StatefulSet spec and no rollout happens;
  (2) the shim's task store is in-memory and keyed by task **name**, and the
  operator reuses the name as the runtime taskId — a deleted-and-recreated
  AgentTask hitting the same live pod would get the cached output
  idempotently. The restart clears that state (and the session agents).
  If you drive the steps by hand after a rebuild, restart the statefulset
  yourself.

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
