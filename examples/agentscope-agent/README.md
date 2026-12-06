# AgentScope agent (type 3)

> **Honesty note:** the *native* platform integration — an `AgentRuntime` CRD
> with an AgentScope adapter selected via `ManagedAgent.spec.runtimeRef`,
> where the operator speaks to your AgentScope agent directly — is
> **Phase 2.5 and not implemented yet** (the field is reserved; see
> `docs/unimplemented-features.md`). This example is the closest equivalent
> today: your pod runs a **real [AgentScope](https://pypi.org/project/agentscope/)
> `ReActAgent`**, and the shared Python
> [contract shim](../common/shim/contract_shim.py) bridges operator tasks to
> `agent(msg)` calls **inside the pod**. The AgentScope agent, its memory,
> and its Anthropic model wrapper are all genuine SDK objects; only the
> transport boundary differs from the future native adapter.

This is integration type 3 of the six agent integration types: an agent
built on an **existing agent framework SDK**. Like the
[harness example](../harness-agent/README.md) it performs a **real LLM round-trip**
against an Anthropic-compatible gateway and demonstrates **multi-turn
session memory** — but the model call happens inside AgentScope's
`ReActAgent` → `AnthropicChatModel` pipeline, not in hand-written code.

The scenario is a two-turn word problem: turn 1 solves a system of linear
equations (notebooks/pens prices and counts), turn 2 asks a follow-up that
only makes sense with turn 1's history ("using the same prices…"). Both
turns run against the same `ReActAgent` instance, keyed by the operator's
session id.

## How it works

```
operator (task controller)
        |
        |  POST /tasks  (legacy runtime contract)
        v
contract shim :8080  (examples/common/shim/contract_shim.py)
        |
        |  agent(Msg("user", prompt, "user"))  (in-process, async)
        v
AgentScope ReActAgent  (one per session id, native InMemoryMemory)
        |
        |  AnthropicChatFormatter + AnthropicChatModel (anthropic SDK)
        |  POST {endpoint}/v1/messages  (x-api-key: <key>)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, `agent.py`:

- builds one **`ReActAgent` per operator session id** (`_agents` dict):
  `AnthropicChatModel` (non-streaming, `base_url` pointed at the gateway via
  `client_kwargs`), `AnthropicChatFormatter`, and a native
  **`InMemoryMemory`** — the SDK's own conversation history, not a
  hand-rolled transcript;
- serves the five-endpoint runtime contract on **:8080** via
  `ContractServer(run)` (`POST /tasks`, `GET /tasks/{id}`, `DELETE /tasks/{id}`,
  `GET /tasks`, `GET /healthz` — see the
  [contract reference](../legacy-http-agent/README.md#contract-reference));
- on each task, `run()` looks up (or creates) the session's agent and
  dispatches `await agent(Msg(...))` onto a **single persistent asyncio loop**
  running in a background thread, returning
  `{"response": <text>, "framework": "agentscope"}` as the task output.
  Tasks without a session get a fresh stateless agent.

The operator does the same thing as for every agent image: it renders a
StatefulSet + Service for `agentscope-agent`, sets `AGENT_MODEL_ENDPOINT` /
`AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from `spec.model` and the
`llm-credentials` Secret, and mounts the config (`systemPrompt`) and a
sessions PVC. The agent's `sys_prompt` mirrors `spec.systemPrompt`.

### Why one persistent event loop

AgentScope 1.x is fully async, but the shim calls `run()` synchronously from
a fresh thread per task. Calling `asyncio.run()` per task would create a new
event loop each turn while the `AsyncAnthropic`/httpx client keeps pooled
connections bound to the previous (closed) loop. Instead the module starts
one loop in a daemon thread at import time and every turn is submitted with
`asyncio.run_coroutine_threadsafe(...)`; a per-session `asyncio.Lock`
serializes turns so concurrent tasks in one session cannot interleave their
memory writes.

### How session memory works

Memory is carried by **AgentScope's native `InMemoryMemory`**, end to end:

1. Both AgentTasks reference `agentscope-session`; the operator sends the
   shim `session: {id: agentscope-session, dir: /data/sessions}`.
2. `run()` keys `_agents` by that session id, so both turns hit the **same
   `ReActAgent`** and therefore the same `InMemoryMemory`.
3. `ReActAgent.reply()` records the user `Msg` in memory, replays the whole
   history through `AnthropicChatFormatter` to the model, and records the
   assistant reply. Turn 2's "the same prices" is answered from turn 1's
   history.

**Cleanup on exception:** `reply()` appends the user turn *before* the model
call. If the call fails, `ask()` deletes every message the failed turn added
(snapshot of message ids before the call, `memory.delete(added)` on
exception), so a failed turn never leaves a dangling user message to poison
the next turn.

> **Honesty note on the mechanism:** the history lives **in process only**:
> a pod restart forgets it (the harness example persists to its PVC; this
> one does not use the session directory). Within a running pod, any number
> of turns in the same session share one agent and one memory.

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
{"framework":"agentscope","response":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"framework":"agentscope","response":"DIFF=2"}

Gateway turn 1 response:
{"framework":"agentscope","response":"NOTEBOOKS=4 PENS=3"}

Gateway turn 2 response (same session):
{"framework":"agentscope","response":"DIFF=2"}

AGENTSCOPE EXAMPLE OK
```

Turn 1 asks the model to solve "7 items, 18 yuan, notebooks 3 yuan / pens
2 yuan" and answer `NOTEBOOKS=<n> PENS=<n>` (the solution is 4 notebooks +
3 pens: 4×3 + 3×2 = 18). Turn 2 asks, **in the same session**, how much
more 2 notebooks cost than 2 pens "using the same prices" — the prices are
not restated, so the correct answer `DIFF=2` (2×3 − 2×2) proves the
`ReActAgent` replayed turn 1 from its `InMemoryMemory`. `run.sh`
machine-asserts `NOTEBOOKS=4`, `PENS=3`, and `DIFF=2`. Each reply travels
operator → shim → `ReActAgent` → `AnthropicChatModel` → LLM and back. The
script is idempotent — re-running it resets the tasks and re-applies the
manifests. The first build takes a few minutes (pip installs AgentScope and
its fairly large dependency tree).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs both
`common/shim/` and `agentscope-agent/`):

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

### 3. Apply the ManagedAgent (substitute the model placeholders)

`managedagent.yaml` contains `__MODEL_ENDPOINT__` / `__MODEL_NAME__`
placeholders that `run.sh` substitutes from your shell env. By hand:

```bash
sed -e "s|__MODEL_ENDPOINT__|$ANTHROPIC_BASE_URL|g" \
    -e "s|__MODEL_NAME__|$ANTHROPIC_MODEL|g" managedagent.yaml | kubectl apply -f -
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/agentscope-agent --timeout=300s
```

### 4. Turn 1 (inside the session)

Both turns share `agentscope-session`: the shim keys one `ReActAgent` by
the session id, and its `InMemoryMemory` is what lets turn 2 recall turn 1.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/agentscope-task --timeout=300s
kubectl get agenttask agentscope-task -o jsonpath='{.status.output}'; echo
# {"framework":"agentscope","response":"NOTEBOOKS=4 PENS=3"}
```

### 5. Turn 2 — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/agentscope-session-task --timeout=300s
kubectl get agenttask agentscope-session-task -o jsonpath='{.status.output}'; echo
# {"framework":"agentscope","response":"DIFF=2"}
```

The second prompt ("Using the same prices…") never restates the prices;
the correct answer proves the agent replayed turn 1 from the memory keyed
by the shared session id.

### 6. Inspect the agent's memory inside the pod

The AgentScope objects live in the shim process inside the pod. You can
watch the reasoning and memory writes in the pod logs (AgentScope prints
each thinking/text step), or query the contract directly:

```bash
kubectl logs agentscope-agent-0 | tail -20
kubectl exec agentscope-agent-0 -- \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/tasks').read().decode())"
```

## Via the agent gateway

`run.sh` finishes by sending the same two turns through the shared **agent
gateway** (`examples/common/gateway`, deployed by `ensure_gateway` in
`examples/common/lib.sh`) — a synchronous HTTP front door that bypasses
AgentTask dispatch. The queries reuse `agentscope-session`, so they read
and append the same per-session `InMemoryMemory` as the AgentTask turns
above. With the port-forward up (`127.0.0.1:18091`):

```bash
curl -sS -X POST http://127.0.0.1:18091/v1/agents/agentscope-agent/sessions/agentscope-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}'
# {"framework":"agentscope","response":"DIFF=2"}
```

See the [selection guide](../README.md#choosing-agenttask-vs-agent-gateway)
for when to use which path.

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `agentscope-agent` | The agent workload (StatefulSet + Service, agentscope image, model config) |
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
- **`Event loop is closed` / httpx runtime errors on turn 2** — do not
  replace the persistent loop with `asyncio.run()` per task: the async
  Anthropic client pools connections on the loop it first ran on. See
  "Why one persistent event loop" above.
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
  and check the Conditions. Image pull errors usually mean
  `example-agentscope:dev` was not loaded into kind (step 1).
- **Turn 2 fails the `DIFF=2` assertion / answers incoherently** — session
  history was not carried. Confirm both tasks have
  `sessionRef: agentscope-session` and that the pod did not restart between
  turns (the memory is in-process only — `kubectl get pod agentscope-agent-0`
  shows RESTARTS). Then check that `agent_for()` still keys `_agents` by
  `session["id"]`.
- **Re-run serves stale outputs (e.g. an old answer after you changed the
  code)** — two compounding causes, both handled by `run.sh` via
  `restart_agent`: (1) the image tag `example-agentscope:dev` is reused, so
  a rebuild does not change the StatefulSet spec and no rollout happens;
  (2) the shim's task store is in-memory and keyed by task **name**, and the
  operator reuses the name as the runtime taskId — a deleted-and-recreated
  AgentTask hitting the same live pod would get the cached output
  idempotently. The restart clears that state (and the session memories).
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
