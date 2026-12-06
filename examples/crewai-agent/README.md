# CrewAI agent (type 4c)

> **Honesty note:** unlike types 2 and 3, there is no missing native
> integration here — **framework agents are first-class today**. The
> framework lives **in your image**: the operator renders a StatefulSet +
> Service for it and speaks the same five-endpoint runtime contract it
> speaks to every agent, never seeing CrewAI itself. The caveat this
> example carries is about **memory**: CrewAI crews are **one-shot**, and
> its native memory needs an embedder provider this example does not have.
> Multi-turn history is carried by a **per-session transcript replayed
> into each Task's description** — hand-rolled context, not native crew
> memory, and **in-process only** (see
> [How session memory works](#how-session-memory-works)).

This is integration type 4c of the six agent integration types: an agent
built on an **existing agent framework**, running as a plain agent image.
Like the [LangGraph](../langgraph-agent/README.md) (type 4a) and
[AutoGen](../autogen-agent/README.md) (type 4b) siblings it performs a
**real LLM round-trip** against an Anthropic-compatible gateway and
demonstrates **multi-turn session memory** — but the model call happens
inside a CrewAI `Crew` → `Agent` → `Task` kickoff, through CrewAI's
litellm-based `LLM` pointed at the gateway's anthropic provider.

The scenario is a two-turn word problem: turn 1 solves a system of linear
equations (notebooks/pens prices and counts), turn 2 asks a follow-up that
only makes sense with turn 1's history ("using the same prices…"). Both
tasks reference the same session; the shim keys a transcript by the
operator's session id and replays turn 1 into turn 2's Task description.

## How it works

```
operator (task controller)
        |
        |  POST /tasks  (legacy runtime contract)
        v
contract shim :8080  (examples/common/shim/contract_shim.py)
        |
        |  crew.kickoff()  (in-process, one fresh Crew per task;
        |            prior turns replayed into the Task description)
        v
CrewAI Crew / Agent / Task  (one-agent sequential crew)
        |
        |  LLM (crewai, litellm anthropic provider)
        |  POST {endpoint}/v1/messages  (x-api-key + Bearer)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, `agent.py`:

- builds one **`LLM`** with `model="anthropic/<AGENT_MODEL_NAME>"`,
  `base_url` pointed at the gateway, `max_tokens` 1024, and an
  `Authorization: Bearer` extra header (litellm's anthropic provider also
  sends `x-api-key`; the example gateway accepts both);
- keeps a **dict of transcripts keyed by the operator's session id**
  (guarded by a lock). Each entry is a list of `(user, assistant)` turns
  plus a per-session lock;
- on each task, builds a **fresh one-agent `Crew`** (a `Task` whose
  description is the new prompt, preceded by the session's prior turns
  when there are any), calls the synchronous `crew.kickoff()`, appends the
  successful turn to the transcript, and returns
  `{"response": <text>, "framework": "crewai"}` as the task output;
- serves the five-endpoint runtime contract on **:8080** via
  `ContractServer(run)` (`POST /tasks`, `GET /tasks/{id}`, `DELETE /tasks/{id}`,
  `GET /tasks`, `GET /healthz` — see the
  [contract reference](../legacy-http-agent/README.md#contract-reference)).
  Tasks without a session get a fresh throwaway transcript, i.e. stateless
  behavior.

The operator does the same thing as for every agent image: it renders a
StatefulSet + Service for `crewai-agent`, sets `AGENT_MODEL_ENDPOINT` /
`AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from `spec.model` and the
`llm-credentials` Secret, and mounts the config (`systemPrompt`) and a
sessions PVC. The agent's backstory mirrors `spec.systemPrompt`.

### How session memory works

**This is history replay via task context, not CrewAI's native memory.**
The mechanism, honestly:

1. Both AgentTasks reference `crewai-session`; the operator sends the shim
   `session: {id: crewai-session, dir: /data/sessions}`.
2. `run()` looks up the transcript for that session id. Turn 1 finds an
   empty list and kicks off a crew with just the prompt. After a successful
   kickoff it appends `(prompt, reply)`.
3. Turn 2 finds turn 1 in the transcript and builds its Task description
   as "Conversation so far … User: … Assistant: NOTEBOOKS=4 PENS=3 …
   New user message: Using the same prices…". The model answers `DIFF=2`
   from that replayed context — the prices are never restated in turn 2's
   prompt.

Why not native crew memory: CrewAI crews are **one-shot** — a `Crew`
executes its tasks once and has no conversation loop. CrewAI's
`memory=True` feature is retrieval-augmented memory backed by an
**embedder provider, defaulting to OpenAI**; this example has only the
Anthropic-compatible gateway's key and deliberately requires no extra
provider keys, so native memory is out of scope. The transcript replay
above is the dependency-light honest alternative: the framework still
does the model call and answer extraction, while history is carried as
plain task context.

A per-session `threading.Lock` serializes turns (the shim runs each task
in its own thread), so concurrent tasks cannot interleave transcript
writes. **Only successful turns are recorded** — a failed kickoff appends
nothing, so no dangling user message can poison the next turn (unlike the
LangGraph sibling, no cleanup-on-exception is needed).

> **Honesty note on durability:** the transcripts live **in process
> only**: a pod restart forgets every session (the harness example
> persists to its PVC; this one does not use the session directory).
> Within a running pod, any number of turns in the same session share one
> transcript.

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
{"framework":"crewai","response":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"framework":"crewai","response":"DIFF=2"}

Gateway turn 1 response:
{"framework":"crewai","response":"NOTEBOOKS=4 PENS=3"}

Gateway turn 2 response (same session):
{"framework":"crewai","response":"DIFF=2"}

CREWAI EXAMPLE OK
```

Turn 1 asks the model to solve "7 items, 18 yuan, notebooks 3 yuan / pens
2 yuan" and answer `NOTEBOOKS=<n> PENS=<n>` (the solution is 4 notebooks +
3 pens: 4×3 + 3×2 = 18). Turn 2 asks, **in the same session**, how much
more 2 notebooks cost than 2 pens "using the same prices" — the prices are
not restated, so the correct answer `DIFF=2` (2×3 − 2×2) proves turn 1's
history was replayed into turn 2's task context. `run.sh` machine-asserts
`NOTEBOOKS=4`, `PENS=3`, and `DIFF=2`. Each reply travels operator → shim →
`Crew` kickoff → litellm → LLM and back. The script is idempotent —
re-running it resets the tasks and re-applies the manifests.

**The first build takes several minutes**: crewai 0.x pulls a heavy
dependency tree (chromadb, litellm, opentelemetry, pdfplumber, …). The
image is correspondingly large; this example is not built in CI. The
tasks use `timeoutSeconds: 300` because a crew kickoff is slower than a
bare model call (agent scaffolding plus the framework's prompt assembly).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs both
`common/shim/` and `crewai-agent/`):

```bash
docker build -t example-crewai:dev -f Dockerfile ..
kind load docker-image example-crewai:dev --name agent-examples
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
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/crewai-agent --timeout=300s
```

### 4. Turn 1 (inside the session)

Both turns share `crewai-session`: the shim keys a transcript by the
session id, and that transcript is what lets turn 2 recall turn 1.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/crewai-task --timeout=300s
kubectl get agenttask crewai-task -o jsonpath='{.status.output}'; echo
# {"framework":"crewai","response":"NOTEBOOKS=4 PENS=3"}
```

### 5. Turn 2 — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/crewai-session-task --timeout=300s
kubectl get agenttask crewai-session-task -o jsonpath='{.status.output}'; echo
# {"framework":"crewai","response":"DIFF=2"}
```

The second prompt ("Using the same prices…") never restates the prices;
the correct answer proves the shim replayed turn 1 from the transcript
keyed by the shared session id into turn 2's Task description.

### 6. Inspect the agent inside the pod

The CrewAI objects live in the shim process inside the pod. You can query
the contract directly:

```bash
kubectl logs crewai-agent-0 | tail -20
kubectl exec crewai-agent-0 -- \
  python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/tasks').read().decode())"
```

Note the transcripts live in the **serving process**, so a separate
`python -c` process cannot see them; to watch the history, add a log line
in `run()` (e.g. `print(len(history))`) and rebuild.

## Via the agent gateway

`run.sh` finishes by sending the same two turns through the shared **agent
gateway** (`examples/common/gateway`, deployed by `ensure_gateway` in
`examples/common/lib.sh`) — a synchronous HTTP front door that bypasses
AgentTask dispatch. The queries reuse `crewai-session`, so they read and
append the same per-session transcript as the AgentTask turns above. A
crew kickoff fits inside the gateway's 170s poll deadline. With the
port-forward up (`127.0.0.1:18090`):

```bash
curl -sS -X POST http://127.0.0.1:18090/v1/agents/crewai-agent/sessions/crewai-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}'
# {"framework":"crewai","response":"DIFF=2"}
```

See the [selection guide](../README.md#choosing-agenttask-vs-agent-gateway)
for when to use which path.

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `crewai-agent` | The agent workload (StatefulSet + Service, crewai image, model config) |
| `agentsession.yaml` | AgentSession | `crewai-session` | Legacy-track session (Active/Idle semantics) shared by both turns |
| `agenttask.yaml` | AgentTask | `crewai-task` | Turn 1: notebooks/pens word problem, `sessionRef: crewai-session` |
| `agenttask-session.yaml` | AgentTask | `crewai-session-task` | Turn 2: "using the same prices… DIFF=?", same session |

## Troubleshooting

- **Auth: x-api-key vs Bearer** — litellm's anthropic provider sends
  `x-api-key`; this example also sets
  `extra_headers={"Authorization": "Bearer " + key}` so Bearer-only
  gateways work too. The example gateway accepts both.
- **Task Failed with an LLM HTTP error (401/404)** — same gateway issues as
  the [harness example](../harness-agent/README.md#troubleshooting): 401 means the
  Secret holds a stale token (re-run `run.sh` to refresh it); 404 means
  `spec.model.endpoint` is not the gateway **base** URL (litellm's
  anthropic provider appends `/v1/messages`).
- **Telemetry / phone-home** — the Dockerfile sets
  `CREWAI_DISABLE_TELEMETRY=true`, `OTEL_SDK_DISABLED=true`, and
  `ANONYMIZED_TELEMETRY=False` (chromadb) so no component tries to reach
  external telemetry endpoints or needs keys for them.
- **Turn 2 fails the `DIFF=2` assertion / answers incoherently** — session
  history was not carried. Confirm both tasks have
  `sessionRef: crewai-session` and that the pod did not restart between
  turns (the transcripts are in-process only — `kubectl get pod
  crewai-agent-0` shows RESTARTS). Then check that `run()` still prepends
  the transcript to the Task description.
- **Task Failed / stuck** — read the task conditions, then the pod logs:

  ```bash
  kubectl get agenttask crewai-task -o yaml   # status.conditions messages
  kubectl logs crewai-agent-0
  ```

- **Agent never becomes Ready** — `kubectl describe managedagent crewai-agent`
  and check the Conditions. Image pull errors usually mean
  `example-crewai:dev` was not loaded into kind (step 1).
- **Re-run serves stale outputs (e.g. an old answer after you changed the
  code)** — two compounding causes, both handled by `run.sh` via
  `restart_agent`: (1) the image tag `example-crewai:dev` is reused, so
  a rebuild does not change the StatefulSet spec and no rollout happens;
  (2) the shim's task store is in-memory and keyed by task **name**, and the
  operator reuses the name as the runtime taskId — a deleted-and-recreated
  AgentTask hitting the same live pod would get the cached output
  idempotently. The restart clears that state (and the transcripts).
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
