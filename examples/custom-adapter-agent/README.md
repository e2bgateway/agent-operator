# Custom adapter agent (type 6)

Native integration: an `AgentRuntime` (`protocol: custom`) selected via
`ManagedAgent.spec.runtimeRef` makes the operator speak the **repo-defined
synchronous custom contract directly to your service** —
`POST /tasks {"taskId","input","session"?}` → `{"output"?, "error"?, "usage"?}`.
Your internal service **is** the ManagedAgent: it runs as the agent image
and implements that one endpoint. No adapter image, no contract shim.

This is integration type 6 of the six agent integration types: you already
have an **internal service** (a chat API, a rules engine, a legacy system)
that knows nothing about the operator, and you want it to participate as a
managed agent **without rewriting it**. You add a thin `POST /tasks`
handler that maps the task `input` to your API and the response back to an
`output` dict — here, ~15 lines in `internal_service.py`.

The internal service here (`internal_service.py`) is deliberately
**deterministic — no LLM and no API keys are needed**. It answers
`POST /tasks` with `{"output": {"reply": "internal: " + input.prompt}}`,
so the example's assertion is exact: the task output must contain
`internal: hello internal system`. That makes this example (like
[legacy-http-agent](../legacy-http-agent/README.md)) suitable as a
credential-free CI smoke test of the custom-protocol pattern.

## How it works

```
kubectl apply AgentTask "adapter-task"
        |
        v
operator (task controller, custom adapter)
        |  custom contract: POST /tasks {"taskId","input"}
        |  (synchronous, pod IP :9000)
        v
adapter-agent Pod (ManagedAgent, example-internal-agent:dev)
        |  internal_service.py: /tasks handler maps input.prompt
        |  -> {"output": {"reply": "internal: " + text}}
        v
AgentTask status.phase: Succeeded
AgentTask status.output: {"reply":"internal: hello internal system"}
```

Two workloads, one image:

- **`adapter-agent`** — the ManagedAgent (`managedagent.yaml`), running
  the internal-service image (`Dockerfile.internal`) directly. Its
  `POST /tasks` handler is the whole integration; the operator's custom
  adapter calls it synchronously and copies `output` (and `usage`, when
  present) into the AgentTask status. A non-200 response or an `error`
  field fails the task. The pod also serves a minimal `GET /healthz` on
  :8080 — the operator's probe port.
- **`internal-agent`** — a plain Deployment + Service
  (`internal-deployment.yaml`) running the same image, demonstrating that
  the service's **original private API keeps working**:
  `POST /internal/chat {"text": ...}` → `{"reply": "internal: " + text}`.
  It is not operator-managed; the operator never talks to it.

The ManagedAgent name `adapter-agent` is kept from the bridged version of
this example; there is no adapter anymore — the service itself speaks the
custom contract.

The operator renders a StatefulSet + Service for `adapter-agent`, exposes
the runtime port 9000 on the Service, and waits for the `AgentRuntime` to
be Ready (`RuntimeReady` condition) before dispatching.

## Prerequisites

- docker, kind, helm, kubectl installed locally
- Go 1.26+ (the SDK query CLI runs via `go run` from the repo root)
- the shared examples cluster up (once per machine):

  ```bash
  examples/common/cluster-up.sh
  ```

  This creates the kind cluster `agent-examples`, builds and loads the
  operator / toolserver / event-api / mock-runtime images, installs the
  operator via Helm and the agent-sandbox controller.

- **No LLM credentials needed** — the internal service is deterministic.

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
CUSTOM-ADAPTER EXAMPLE OK
```

The script builds and loads the internal-service image, deploys the plain
internal service and the ManagedAgent (with its AgentRuntime), submits
`adapter-task`, and asserts the output contains
`internal: hello internal system` — a deterministic round-trip check, not a
fuzzy LLM-output match. It then sends one query through `query-cli` and
asserts `internal: hello via query-cli` (see
[Via the SDK query CLI](#via-the-sdk-query-cli)). It is idempotent:
re-running resets the task, restarts both workloads (so same-tag image
rebuilds reach the pods), and re-applies the manifests.

## Manual walkthrough

Run every command in this walkthrough from this example directory
(`examples/custom-adapter-agent/`), so the relative manifest paths in the
later steps work. `run.sh` does the equivalent automatically.

### 1. Build and load the image

The build context is the **examples/ directory** (`..` from here):

```bash
docker build -t example-internal-agent:dev -f Dockerfile.internal ..
kind load docker-image example-internal-agent:dev --name agent-examples
```

### 2. Deploy the internal service (private API demo)

```bash
kubectl apply -f internal-deployment.yaml
kubectl rollout status deployment/internal-agent --timeout=180s
```

This is an ordinary Deployment + Service — no operator CRDs involved.
Verify its private API from inside the cluster:

```bash
kubectl run curl-test --rm -it --restart=Never --image=curlimages/curl -- \
  -s -X POST http://internal-agent.default.svc:9000/internal/chat \
  -H 'Content-Type: application/json' -d '{"text":"ping"}'
# {"reply": "internal: ping"}
```

### 3. Deploy the AgentRuntime and the ManagedAgent

```bash
kubectl apply -f agentruntime.yaml
kubectl apply -f managedagent.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/adapter-agent --timeout=300s
kubectl get pods -l agent.managed.io/agent=adapter-agent
# NAME              READY   STATUS    RESTARTS   AGE
# adapter-agent-0   1/1     Running   0          30s
```

The operator renders a StatefulSet + Service for `adapter-agent` exactly
as for any other agent image; the `runtimeRef` selects the custom
protocol on port 9000.

A note on `spec.model`: the CRD requires a `model` block, but this agent
never calls an LLM. The block points at the internal service for
documentation purposes, and there is **no `apiKeySecretRef`** — nothing to
leak, nothing to configure.

### 4. Submit the task and read the output

```bash
kubectl apply -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/adapter-task --timeout=300s
kubectl get agenttask adapter-task -o jsonpath='{.status.output}'; echo
```

Expected output:

```json
{"reply":"internal: hello internal system"}
```

The `internal: ` prefix proves the reply came from the service's own
logic. `run.sh` greps for exactly this substring.

### 5. Try the custom contract by hand (optional)

The Service exposes the runtime port 9000:

```bash
kubectl port-forward svc/adapter-agent 19000:9000 &
curl -s -X POST http://127.0.0.1:19000/tasks \
  -H 'Content-Type: application/json' \
  -d '{"taskId":"manual-1","input":{"prompt":"hand shake"}}'
# {"output": {"reply": "internal: hand shake"}}
```

The contract is synchronous: one request, one response — no polling. A
missing `taskId` is a 400; an `{"error": "..."}` body fails the task.

## Via the SDK query CLI

`run.sh` finishes with one query through
[`query-cli`](../common/query-cli/main.go) — a small Go CLI on the
[pkg/sdk](../../pkg/sdk/) client. It submits the prompt as a
session-scoped AgentTask (default dispatch mode), waits for the terminal
phase, and prints the task output JSON. The query reuses `adapter-query-session`, a
legacy-track AgentSession the script applies (the service is stateless;
the session only carries the turn). Unlike the legacy
[agent gateway](../README.md#choosing-agenttask-vs-agent-gateway), this
path **is** operator dispatch: admission, retries, and audit apply.

query-cli creates an event-mode session when the named one is absent,
but event-mode sessions stay Pending unless the agent (or session) has
an `environmentRef` — so this example, which has no environment, applies
its session CR up front. Each auto-create yields a fresh generated-name
session (`<agent>-<random>`): no cross-call continuity unless the named
session already exists.

From the repo root, with the event API port-forwarded
(`kubectl port-forward -n agent-system svc/agent-event-api 18082:8082`):

```bash
kubectl apply -f agentsession.yaml
go run ./examples/common/query-cli \
  -namespace default -agent adapter-agent -session adapter-query-session \
  -event-api http://127.0.0.1:18082 -prompt "hello via query-cli"
# {"reply":"internal: hello via query-cli"}
```

`run.sh` wires the port-forward and the examples kube context
automatically (`event_api_start` + `agent_query` in `common/lib.sh`).

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `internal-deployment.yaml` | Deployment + Service | `internal-agent` | The private-API demo of the same service (port 9000) — plain Kubernetes, not operator-managed |
| `agentruntime.yaml` | AgentRuntime | `custom-runtime` | Protocol selection: `custom` on pod port 9000 |
| `managedagent.yaml` | ManagedAgent | `adapter-agent` | The service workload (StatefulSet + Service, `example-internal-agent:dev`, `runtimeRef: custom-runtime`) |
| `agenttask.yaml` | AgentTask | `adapter-task` | One-shot task, `input.prompt: "hello internal system"` |
| `agentsession.yaml` | AgentSession | `adapter-query-session` | Legacy-track session reused by the query-cli turn |

## Adapting this to your own service

1. Add a `POST /tasks` handler to your service: read `taskId` and `input`,
   map them to your API, and return `{"output": ...}` (or
   `{"error": "..."}` on failure). Keep your existing endpoints — the
   operator only calls `/tasks` (configurable via
   `AgentRuntime.spec.custom.path`).
2. Package the service as the ManagedAgent image and point
   `AgentRuntime.spec.port` at its port.
3. Keep the assertions in `run.sh` deterministic if your service is; for
   real-LLM backends, see the [harness](../harness-agent/README.md) or
   [a2a](../a2a-agent/README.md) examples for marker-based checks.

## Troubleshooting

- **Agent never becomes Ready** —
  `kubectl describe managedagent adapter-agent` and check the Conditions:
  `RuntimeReady=False` means `custom-runtime` is missing or not Ready
  (`kubectl get agentruntime custom-runtime -o yaml`). Then
  `kubectl logs adapter-agent-0`. Image pull errors usually mean
  `example-internal-agent:dev` was not loaded into kind (re-run
  `./run.sh`). A pod that never passes its probe is usually missing the
  :8080 `/healthz` listener.
- **Task Failed with `unexpected status`** — the service returned non-200
  for `POST /tasks`. Check the handler path and port match the
  AgentRuntime (`custom`, 9000), and that the request body's `taskId` is
  accepted (a missing `taskId` is a 400 by contract).
- **Task output missing `internal: hello internal system`** — the
  round-trip went somewhere unexpected. Compare
  `kubectl get agenttask adapter-task -o yaml` (`status.output`,
  `status.conditions`) with the pod logs; a stale pod from a previous
  same-tag build is the usual suspect — `run.sh` restarts both workloads
  on every run for exactly this reason.
- **`rollout status` times out after a rebuild** — kind still has the old
  image layer cached under the same tag. Re-run `./run.sh` (it re-loads
  the image and restarts the workloads), or
  `kind load docker-image example-internal-agent:dev --name agent-examples`
  followed by `kubectl rollout restart statefulset/adapter-agent`.

## Cleanup

Delete in dependency order — task and session, then the agent and its
runtime, then the internal service:

```bash
kubectl delete -f agenttask.yaml --ignore-not-found
kubectl delete -f agentsession.yaml --ignore-not-found
kubectl delete -f managedagent.yaml --ignore-not-found
kubectl delete -f agentruntime.yaml --ignore-not-found
kubectl delete -f internal-deployment.yaml --ignore-not-found
```

Tear down the whole cluster when done with all examples:

```bash
kind delete cluster --name agent-examples
```
