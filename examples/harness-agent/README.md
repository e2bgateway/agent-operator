# Platform-provided harness agent (type 1)

> **Honesty note:** the *native* platform harness — `ManagedAgent.spec.harness`,
> where the platform runs the model loop with **no runtime image at all** — is
> Phase 3 and **not implemented yet** (the field is reserved; see
> `docs/unimplemented-features.md`). This example is the closest equivalent
> today: a **repo-provided generic harness image** (`runtime/`). You write
> **zero code** — only ManagedAgent configuration (`systemPrompt`, `model`,
> `apiKeySecretRef`) — and the harness calls a real LLM for you.

This is integration type 1 of the six agent integration types. Unlike the
[legacy-http example](../legacy-http-agent/README.md) (a mock runtime that echoes
input, no LLM), this one performs a **real LLM round-trip** against an
Anthropic-compatible gateway and demonstrates **multi-turn session history**.

## How it works

```
ManagedAgent (systemPrompt + model + apiKeySecretRef)
        |
        v
operator renders StatefulSet + config.yaml + env AGENT_MODEL_*
        |
        v
harness image (examples/harness-agent/runtime)
        |
        |  POST {endpoint}/v1/messages   (Authorization: Bearer <key>)
        v
LLM gateway (ANTHROPIC_BASE_URL)
```

Concretely, the operator:

- renders a StatefulSet + Service for `harness-agent` running
  `example-harness:dev`;
- mounts `harness-agent-config` (key `config.yaml`, holds `systemPrompt`) at
  `/etc/agent/config.yaml` and sets `AGENT_CONFIG_PATH`;
- sets `AGENT_MODEL_ENDPOINT` / `AGENT_MODEL_NAME` from `spec.model`, and
  `AGENT_MODEL_API_KEY` from the `llm-credentials` Secret;
- mounts the `harness-agent-sessions` PVC at `/data/sessions`
  (`AGENT_SESSION_DIR`).

The harness implements the same five-endpoint runtime contract as every
agent image (`POST /tasks`, `GET /tasks/{id}`, `DELETE /tasks/{id}`,
`GET /tasks`, `GET /healthz` — see the
[contract reference](../legacy-http-agent/README.md#contract-reference)). On each
task it sends the system prompt plus the conversation to
`{AGENT_MODEL_ENDPOINT}/v1/messages`, keeps only `type: "text"` content
blocks (the gateway may return a `thinking` block first), and reports
`{"response": <text>, "model": <name>}` as the task output.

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
{"model":"<your ANTHROPIC_MODEL>","response":"NOTEBOOKS=4 PENS=3"}

Turn 2 response (same session):
{"model":"<your ANTHROPIC_MODEL>","response":"DIFF=2"}

Gateway turn 1 response:
{"model":"<your ANTHROPIC_MODEL>","response":"NOTEBOOKS=4 PENS=3"}

Gateway turn 2 response (same session):
{"model":"<your ANTHROPIC_MODEL>","response":"DIFF=2"}

HARNESS EXAMPLE OK
```

Turn 1 is a small word problem: with `n + p = 7` items and
`3n + 2p = 18` yuan, the only solution is `n = 4` notebooks and `p = 3` pens
(`4×3 + 3×2 = 18`). Turn 2 asks "Using the same prices, how much more would
2 notebooks cost than 2 pens?" **in the same session** — the prices (3 and
2 yuan) appear only in turn 1, so answering `DIFF=2` (`2×3 − 2×2 = 2`)
proves the harness replayed the first turn from the persisted history.
The script is idempotent — re-running it resets the tasks, restarts the
agent pod (so same-tag image rebuilds are picked up), and re-applies the
manifests.

## Manual walkthrough

### 1. Build and load the harness image

The build context is the **repo root** (the harness compiles against the
repo's Go module):

```bash
docker build -t example-harness:dev -f runtime/Dockerfile ../..
kind load docker-image example-harness:dev --name agent-examples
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
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/harness-agent --timeout=300s
```

Check the workload:

```bash
kubectl get pods -l app.kubernetes.io/name=managed-agent,agent.managed.io/agent=harness-agent
# NAME              READY   STATUS    RESTARTS   AGE
# harness-agent-0   1/1     Running   0          30s
```

If you rebuilt `example-harness:dev` under the same tag, restart the pod so
the new image actually reaches it — a same-tag rebuild does not change the
StatefulSet spec, and the harness's in-memory task state (keyed by task
name) would otherwise serve stale outputs:

```bash
kubectl rollout restart statefulset/harness-agent
kubectl rollout status statefulset/harness-agent --timeout=300s
```

(`run.sh` does this via the `restart_agent` helper in
`examples/common/lib.sh`.)

### 4. First turn (inside the session)

Both turns share `harness-session`: the harness persists history **only for
session tasks**, so the first turn must carry `sessionRef` for the second
turn to recall it.

```bash
kubectl apply -f agentsession.yaml -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/harness-task --timeout=300s
kubectl get agenttask harness-task -o jsonpath='{.status.output}'; echo
# {"model":"<your ANTHROPIC_MODEL>","response":"NOTEBOOKS=4 PENS=3"}
```

The prompt gives prices (notebooks 3 yuan, pens 2 yuan), a count (7 items)
and a total (18 yuan). Solving `n + p = 7` and `3n + 2p = 18` yields
`NOTEBOOKS=4 PENS=3` — the model must reason, not echo, and `run.sh`
asserts both numbers.

### 5. Second turn — session continuity

```bash
kubectl apply -f agenttask-session.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/harness-session-task --timeout=300s
kubectl get agenttask harness-session-task -o jsonpath='{.status.output}'; echo
# {"model":"<your ANTHROPIC_MODEL>","response":"DIFF=2"}
```

The second prompt ("Using the same prices, how much more would 2 notebooks
cost than 2 pens?") never restates the prices — they are only knowable from
turn 1. The correct answer `DIFF=2` (`2×3 − 2×2`) proves the harness read
the first turn from `history.json` and replayed it to the model.

## Direct query via the agent gateway

Once the session is deployed, queries can also go through a stable
in-cluster HTTP entry point — the **agent gateway** — instead of AgentTask
dispatch:

```
curl → svc/agent-gateway (Deployment, ../common/gateway/gateway.py)
        |
        |  POST http://harness-agent.default.svc:8080/tasks  (fresh uuid taskId)
        |  GET  /tasks/{taskId} every 500ms until succeeded/failed
        v
harness agent Pod → LLM gateway (ANTHROPIC_BASE_URL)
```

The gateway is a small Python stdlib server
(`../common/gateway/gateway.py`, no external dependencies), shared by
**every** example. It resolves
`POST /v1/agents/{agent}/sessions/{session}/query` to the ManagedAgent's
Service DNS name — the operator renders one Service per agent named exactly
after the agent (`pkg/agent/service.go`), so `harness-agent` is reachable at
`harness-agent.default.svc:8080`. It submits a runtime-contract task with
`session: {id: <session>, dir: /data/sessions}`, polls up to 170s (under the
operator's 180s task timeout), and returns the runtime output JSON with
HTTP 200 — or `{"error": ...}` with 502 on failure/timeout.

`run.sh` stage 3 calls `ensure_gateway` (`examples/common/lib.sh`), which
builds and loads `example-agent-gateway:dev`, applies
`../common/gateway/gateway-deployment.yaml` (Deployment + Service
`agent-gateway`), and port-forwards it to `127.0.0.1:18090`. The two
gateway queries reuse
**`harness-session`** — the same session as the AgentTask turns above — so
they read and append the same PVC-backed history, and the runtime's
per-session lock serializes both paths (no lost turns). With the
port-forward up:

```bash
curl -sS -X POST http://127.0.0.1:18090/v1/agents/harness-agent/sessions/harness-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Notebooks cost 3 yuan each and pens cost 2 yuan each. I bought 7 items in total and paid exactly 18 yuan. How many notebooks and how many pens did I buy? Think it through, then reply with exactly one line in the form: NOTEBOOKS=<n> PENS=<n>"}'
# {"model":"<your ANTHROPIC_MODEL>","response":"NOTEBOOKS=4 PENS=3"}

curl -sS -X POST http://127.0.0.1:18090/v1/agents/harness-agent/sessions/harness-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}'
# {"model":"<your ANTHROPIC_MODEL>","response":"DIFF=2"}
```

**Contrast with the AgentTask path:** the gateway answers synchronously over
plain HTTP, while an AgentTask is an asynchronous CR reconciled by the
operator. Direct queries **bypass governance** — no quota admission, policy
checks, or egress control — and get none of the operator's reliability
machinery (retry/backoff, timeout enforcement, callbacks) or audit trail
(K8s objects visible to GitOps); the gateway only has its own logs. A
`desiredState: Paused` session still answers direct queries. See the
[selection guide](../README.md#choosing-agenttask-vs-agent-gateway) for when
to use which path.

> **Honesty note:** this gateway is **example-level user-space code, NOT a
> platform feature**. A native session query API and harness event
> consumption are Phase 3 (see `docs/unimplemented-features.md`).

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `harness-agent` | The agent workload (StatefulSet + Service, harness image, model config) |
| `agentsession.yaml` | AgentSession | `harness-session` | Legacy-track session (Active/Idle semantics) shared by both turns |
| `agenttask.yaml` | AgentTask | `harness-task` | Turn 1: notebooks-and-pens word problem (`NOTEBOOKS=4 PENS=3`), `sessionRef: harness-session` |
| `agenttask-session.yaml` | AgentTask | `harness-session-task` | Turn 2: "using the same prices" price-difference question (`DIFF=2`), same session |

### How session history persists

For a session task the operator sends
`session: {id: <AgentSession name>, dir: /data/sessions}`. The harness keeps
one JSON file per session on the agent's PVC (`harness-agent-sessions`):

```
/data/sessions/harness-session/history.json
# [{"role":"user","content":"Notebooks cost 3 yuan each and pens cost 2 yuan each. ..."},
#  {"role":"assistant","content":"NOTEBOOKS=4 PENS=3"},
#  {"role":"user","content":"Using the same prices, how much more would 2 notebooks cost than 2 pens? ..."},
#  {"role":"assistant","content":"DIFF=2"}]
```

Each turn appends the user prompt and the assistant reply, and the whole
history is replayed to the model on the next turn. A per-session lock
serializes concurrent turns in the same session. The history survives pod
restarts (it lives on the PVC, not in the container).

> **Best-effort persistence:** history write errors are ignored by the
> runtime — a task reports `succeeded` as long as the LLM call succeeded,
> even if writing `history.json` failed (e.g. a full or read-only volume).
> If a later turn "forgets" earlier turns, check the volume and the pod
> logs before suspecting the model.

## Troubleshooting

- **Task Failed with `llm status 401`** — the gateway rejected the key.
  Verify the Secret holds the current token
  (`kubectl get secret llm-credentials -o jsonpath='{.data.apiKey}' | base64 -d | wc -c`
  shows the length without printing the key) and that `ANTHROPIC_AUTH_TOKEN`
  in your shell is up to date, then re-run `run.sh` (it re-applies the
  Secret). The harness sends `Authorization: Bearer <key>`; the gateway
  also accepts `x-api-key`, so a 401 is a key problem, not a header problem.
- **Task Failed with `llm status 404`** — wrong endpoint base path. The
  harness appends `/v1/messages` to `spec.model.endpoint`, so the endpoint
  must be the gateway **base** (e.g. `https://gateway.example/apps/anthropic`),
  not a full URL already ending in `/v1/messages` or `/v1`.
- **Task Failed / stuck** — read the task conditions, then the runtime logs:

  ```bash
  kubectl get agenttask harness-task -o yaml   # status.conditions messages
  kubectl logs statefulset/harness-agent
  # or find the pod first:
  kubectl get pods -l app.kubernetes.io/name=managed-agent,agent.managed.io/agent=harness-agent
  kubectl logs harness-agent-0
  ```

- **Agent never becomes Ready** — `kubectl describe managedagent harness-agent`
  and check the Conditions. Image pull errors usually mean
  `example-harness:dev` was not loaded into kind (step 1).
- **Second turn answers incoherently** — history was not persisted or not
  read. Confirm both tasks carry `sessionRef: harness-session`, then inspect
  the file. The distroless image has no shell, so `kubectl exec ... cat`
  does not work — use an ephemeral debug container instead:

  ```bash
  kubectl debug -i harness-agent-0 --image=busybox:1.36 --target=agent -- \
    sh -c 'cat /proc/[0-9]*/root/data/sessions/harness-session/history.json 2>/dev/null'
  ```

  Remember persistence is best-effort (see above).

## Cleanup

Delete in dependency order — tasks, then session, then the agent:

```bash
kubectl delete -f agenttask.yaml -f agenttask-session.yaml --ignore-not-found
kubectl delete -f agentsession.yaml --ignore-not-found
kubectl delete -f managedagent.yaml --ignore-not-found
```

The `agent-gateway` Deployment/Service is **shared by all examples**
(`../common/gateway/gateway-deployment.yaml`) — delete it only when you are
done with all of them:

```bash
kubectl delete -f ../common/gateway/gateway-deployment.yaml --ignore-not-found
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
