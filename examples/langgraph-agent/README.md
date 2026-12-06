# LangGraph agent (type 4a)

> **Honesty note:** unlike types 2 and 3, there is no missing native
> integration here — **framework agents are first-class today**. The
> framework lives **in your image**: the operator renders a StatefulSet +
> Service for it and speaks the same five-endpoint runtime contract it
> speaks to every agent, never seeing LangGraph itself. The only caveat
> this example carries is about **memory**: the `MemorySaver` checkpointer
> is **in-process only** — a pod restart forgets every session (see
> [How session memory works](#how-session-memory-works)).

This is integration type 4a of the six agent integration types: an agent
built on an **existing agent framework**, running as a plain agent image.
Like the [harness example](../harness-agent/README.md) it performs a **real
LLM round-trip** against an Anthropic-compatible gateway and demonstrates
**multi-turn session memory** — but the model call happens inside a
compiled LangGraph `StateGraph` → `ChatAnthropic` pipeline, and the history
is carried by LangGraph's own **checkpointer**, not hand-rolled code. The
AutoGen (type 4b) and CrewAI (type 4c) siblings follow the same shape with
their respective frameworks.

The scenario is a two-turn word problem: turn 1 solves a system of linear
equations (notebooks/pens prices and counts), turn 2 asks a follow-up that
only makes sense with turn 1's history ("using the same prices…"). Both
turns invoke the same graph with the same `thread_id` — the operator's
session id — so turn 2 replays turn 1 from the checkpoint.

## How it works

```
operator (task controller)
        |
        |  POST /tasks  (legacy runtime contract)
        v
contract shim :8080  (examples/common/shim/contract_shim.py)
        |
        |  APP.invoke({"messages": [...]}, config={"configurable":
        |            {"thread_id": <session id>}})  (in-process)
        v
LangGraph StateGraph  (one "agent" node, MemorySaver checkpointer)
        |
        |  ChatAnthropic (langchain-anthropic, anthropic SDK)
        |  POST {endpoint}/v1/messages  (x-api-key + Bearer)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, `agent.py`:

- builds a **one-node `StateGraph`** over `MessagesState`: the `agent` node
  calls `ChatAnthropic` (`base_url` pointed at the gateway, `max_tokens`
  1024) and appends the reply to the message list;
- compiles it with a **`MemorySaver` checkpointer** — LangGraph's native
  persistence hook. Every invoke saves the full message state under a
  `thread_id`; invoking again with the same `thread_id` replays that
  history before the new user turn;
- serves the five-endpoint runtime contract on **:8080** via
  `ContractServer(run)` (`POST /tasks`, `GET /tasks/{id}`, `DELETE /tasks/{id}`,
  `GET /tasks`, `GET /healthz` — see the
  [contract reference](../legacy-http-agent/README.md#contract-reference));
- on each task, `run()` sets **`thread_id` = the operator's session id**
  (the idiomatic LangGraph mapping: one operator session = one graph
  thread) and returns `{"response": <text>, "framework": "langgraph"}` as
  the task output. Tasks without a session get a fresh throwaway
  `thread_id` (a random UUID), i.e. stateless behavior.

The operator does the same thing as for every agent image: it renders a
StatefulSet + Service for `langgraph-agent`, sets `AGENT_MODEL_ENDPOINT` /
`AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from `spec.model` and the
`llm-credentials` Secret, and mounts the config (`systemPrompt`) and a
sessions PVC. The graph's system prompt mirrors `spec.systemPrompt`; it is
prepended per model call rather than stored in state, so the checkpointed
history stays a clean user/assistant transcript.

### How session memory works

Memory is carried by **LangGraph's native `MemorySaver` checkpointer**,
end to end:

1. Both AgentTasks reference `langgraph-session`; the operator sends the
   shim `session: {id: langgraph-session, dir: /data/sessions}`.
2. `run()` passes `config={"configurable": {"thread_id": <session id>}}`
   to `APP.invoke`, so both turns hit the **same graph thread**.
3. After turn 1, the checkpoint holds `[user(notebooks/pens), ai(NOTEBOOKS=4
   PENS=3)]`. Turn 2's invoke loads that state, appends the new user
   message, and the node replays the whole transcript to the model. "The
   same prices" is answered from turn 1's history.

A per-thread `threading.Lock` serializes turns within a session (the shim
runs each task in its own thread), so concurrent tasks cannot interleave
checkpoint writes.

**Cleanup on exception:** LangGraph checkpoints the input *before* the node
runs, so a failed model call still leaves the user message in the thread.
`run()` calls `checkpointer.delete_thread(thread_id)` on any exception, so
a failed turn never leaves a dangling user message to poison the next one.
The trade-off is coarse but honest: a failed turn resets that session's
history (the next turn starts fresh).

> **Honesty note on the mechanism:** `MemorySaver` keeps checkpoints **in
> process only**: a pod restart forgets them (the harness example persists
> to its PVC; this one does not use the session directory). LangGraph's
> checkpointer interface is the swap point for durable memory — e.g.
> `langgraph-checkpoint-postgres` would survive restarts — but this example
> deliberately stays dependency-light. Within a running pod, any number of
> turns in the same session share one thread and one checkpoint history.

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
{"framework":"langgraph","response":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"framework":"langgraph","response":"DIFF=2"}

Gateway turn 1 response:
{"framework":"langgraph","response":"NOTEBOOKS=4 PENS=3"}

Gateway turn 2 response (same session):
{"framework":"langgraph","response":"DIFF=2"}

LANGGRAPH EXAMPLE OK
```

Turn 1 asks the model to solve "7 items, 18 yuan, notebooks 3 yuan / pens
2 yuan" and answer `NOTEBOOKS=<n> PENS=<n>` (the solution is 4 notebooks +
3 pens: 4×3 + 3×2 = 18). Turn 2 asks, **in the same session**, how much
more 2 notebooks cost than 2 pens "using the same prices" — the prices are
not restated, so the correct answer `DIFF=2` (2×3 − 2×2) proves the graph
replayed turn 1 from its checkpoint. `run.sh` machine-asserts
`NOTEBOOKS=4`, `PENS=3`, and `DIFF=2`. Each reply travels operator → shim →
`StateGraph` → `ChatAnthropic` → LLM and back. The script is idempotent —
re-running it resets the tasks and re-applies the manifests. The first
build takes a few minutes (pip installs LangGraph, langchain-anthropic, and
their dependency tree).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs both
`common/shim/` and `langgraph-agent/`):

```bash
docker build -t example-langgraph:dev -f Dockerfile ..
kind load docker-image example-langgraph:dev --name agent-examples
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
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/langgraph-agent --timeout=300s
```

### 4. Turn 1 (inside the session)

Both turns share `langgraph-session`: the shim runs the graph with
`thread_id` = the session id, and the `MemorySaver` checkpoint is what lets
turn 2 recall turn 1.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/langgraph-task --timeout=300s
kubectl get agenttask langgraph-task -o jsonpath='{.status.output}'; echo
# {"framework":"langgraph","response":"NOTEBOOKS=4 PENS=3"}
```

### 5. Turn 2 — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/langgraph-session-task --timeout=300s
kubectl get agenttask langgraph-session-task -o jsonpath='{.status.output}'; echo
# {"framework":"langgraph","response":"DIFF=2"}
```

The second prompt ("Using the same prices…") never restates the prices;
the correct answer proves the graph replayed turn 1 from the checkpoint
keyed by the shared session id.

### 6. Inspect the graph's checkpoints inside the pod

The LangGraph objects live in the shim process inside the pod. You can
query the contract directly, or inspect a thread's checkpointed history
with a short in-pod script:

```bash
kubectl logs langgraph-agent-0 | tail -20
kubectl exec langgraph-agent-0 -- \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/tasks').read().decode())"
```

Note the checkpoint state lives in the **serving process**, so a separate
`python -c` process cannot see it; to watch the history, add a log line in
`call_model` (e.g. `print(len(state["messages"]))`) and rebuild.

## Via the agent gateway

`run.sh` finishes by sending the same two turns through the shared **agent
gateway** (`examples/common/gateway`, deployed by `ensure_gateway` in
`examples/common/lib.sh`) — a synchronous HTTP front door that bypasses
AgentTask dispatch. The queries reuse `langgraph-session`, so they read
and append the same `MemorySaver` checkpoint as the AgentTask turns above.
With the port-forward up (`127.0.0.1:18091`):

```bash
curl -sS -X POST http://127.0.0.1:18091/v1/agents/langgraph-agent/sessions/langgraph-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}'
# {"framework":"langgraph","response":"DIFF=2"}
```

See the [selection guide](../README.md#choosing-agenttask-vs-agent-gateway)
for when to use which path.

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `langgraph-agent` | The agent workload (StatefulSet + Service, langgraph image, model config) |
| `agentsession.yaml` | AgentSession | `langgraph-session` | Legacy-track session (Active/Idle semantics) shared by both turns |
| `agenttask.yaml` | AgentTask | `langgraph-task` | Turn 1: notebooks/pens word problem, `sessionRef: langgraph-session` |
| `agenttask-session.yaml` | AgentTask | `langgraph-session-task` | Turn 2: "using the same prices… DIFF=?", same session |

## Troubleshooting

- **Auth: x-api-key vs Bearer** — the anthropic SDK (under
  langchain-anthropic) sends `x-api-key`; this example also sets
  `default_headers={"Authorization": "Bearer " + key}` so Bearer-only
  gateways work too. The example gateway accepts both.
- **`base_url` / `api_key` TypeError on ChatAnthropic** — in
  langchain-anthropic 1.x the canonical field names are `anthropic_api_url`
  / `anthropic_api_key`, but `base_url` / `api_key` remain supported
  aliases (as does `model` for `model_name`). The pinned pair in
  `requirements.txt` is tested with the alias form.
- **Task Failed with an LLM HTTP error (401/404)** — same gateway issues as
  the [harness example](../harness-agent/README.md#troubleshooting): 401 means the
  Secret holds a stale token (re-run `run.sh` to refresh it); 404 means
  `spec.model.endpoint` is not the gateway **base** URL (the anthropic SDK
  appends `/v1/messages`).
- **Turn 2 fails the `DIFF=2` assertion / answers incoherently** — session
  history was not carried. Confirm both tasks have
  `sessionRef: langgraph-session` and that the pod did not restart between
  turns (the checkpoints are in-process only — `kubectl get pod
  langgraph-agent-0` shows RESTARTS). Then check that `run()` still passes
  `session["id"]` as `thread_id`.
- **Turn 2 answers but turn 1's history vanished after a failure** —
  expected: `run()` deletes the whole thread on any exception so a dangling
  user message cannot poison later turns (see "Cleanup on exception"
  above). Re-run turn 1 to rebuild the history.
- **Task Failed / stuck** — read the task conditions, then the pod logs:

  ```bash
  kubectl get agenttask langgraph-task -o yaml   # status.conditions messages
  kubectl logs langgraph-agent-0
  ```

- **Agent never becomes Ready** — `kubectl describe managedagent langgraph-agent`
  and check the Conditions. Image pull errors usually mean
  `example-langgraph:dev` was not loaded into kind (step 1).
- **Re-run serves stale outputs (e.g. an old answer after you changed the
  code)** — two compounding causes, both handled by `run.sh` via
  `restart_agent`: (1) the image tag `example-langgraph:dev` is reused, so
  a rebuild does not change the StatefulSet spec and no rollout happens;
  (2) the shim's task store is in-memory and keyed by task **name**, and the
  operator reuses the name as the runtime taskId — a deleted-and-recreated
  AgentTask hitting the same live pod would get the cached output
  idempotently. The restart clears that state (and the checkpoints).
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
