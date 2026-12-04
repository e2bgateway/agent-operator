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
[harness example](../harness/README.md) it performs a **real LLM round-trip**
against an Anthropic-compatible gateway — but the model call happens inside
an a2a-sdk `AgentExecutor`, reached through the A2A protocol rather than
directly.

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
  [contract reference](../legacy-http/README.md#contract-reference));
- on each task, `run()` sends a JSON-RPC `message/send` request to the local
  A2A endpoint and extracts the text from the response (it handles both
  possible result shapes: a `Message` with `parts`, or a `Task` with
  `artifacts` / `status.message`), returning
  `{"response": <text>, "protocol": "a2a"}` as the task output.

The operator does the same thing as for every agent image: it renders a
StatefulSet + Service for `a2a-agent`, sets `AGENT_MODEL_ENDPOINT` /
`AGENT_MODEL_NAME` / `AGENT_MODEL_API_KEY` from `spec.model` and the
`llm-credentials` Secret, and mounts the config (`systemPrompt`) and a
sessions PVC. The executor's system prompt mirrors `spec.systemPrompt`.
This example is stateless — it does not use the session directory.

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
A2A agent response:
{"protocol":"a2a","response":"PONG"}

A2A EXAMPLE OK
```

The task asks the model to reply with exactly `PONG`; the reply travels
operator → shim → A2A `message/send` → executor → LLM and back. The script
is idempotent — re-running it resets the task and re-applies the manifests.
The first build takes a few minutes (pip installs the a2a-sdk and its HTTP
server dependencies).

## Manual walkthrough

### 1. Build and load the image

The build context is the **examples/ directory** (the Dockerfile COPYs both
`common/shim/` and `a2a/`):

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

### 4. Run a task

```bash
kubectl apply -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/a2a-task --timeout=300s
kubectl get agenttask a2a-task -o jsonpath='{.status.output}'; echo
# {"protocol":"a2a","response":"PONG"}
```

### 5. Discover the AgentCard inside the pod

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

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `managedagent.yaml` | ManagedAgent | `a2a-agent` | The agent workload (StatefulSet + Service, a2a image, model config) |
| `agenttask.yaml` | AgentTask | `a2a-task` | "Reply with exactly the word PONG and nothing else." |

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
  the [harness example](../harness/README.md#troubleshooting): 401 means the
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

## Cleanup

```bash
kubectl delete -f agenttask.yaml --ignore-not-found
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
