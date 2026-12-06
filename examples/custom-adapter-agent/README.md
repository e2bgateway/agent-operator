# Custom adapter agent (type 6)

> **Honesty note:** the *native* platform integration — a custom-protocol
> adapter selected via `ManagedAgent.spec.runtimeRef`, where the operator
> speaks your service's private API directly — is **Phase 2.5 and not
> implemented yet** (the field is reserved; see
> `docs/unimplemented-features.md`). This example is the closest equivalent
> today: a small **adapter image** runs the shared Python
> [contract shim](../common/shim/contract_shim.py) and translates operator
> tasks into calls to the internal service **inside the cluster**. The
> adapter pattern demonstrated is identical to what a native adapter would
> do; only the transport boundary differs.

This is integration type 6 of the six agent integration types: you already
have an **internal service** (a chat API, a rules engine, a legacy system)
that knows nothing about the operator, and you want it to participate as a
managed agent **without rewriting it**. You write a thin adapter that
speaks the operator's five-endpoint runtime contract on one side and the
service's private API on the other.

The internal service here (`internal_service.py`) is deliberately
**deterministic — no LLM and no API keys are needed**. It answers
`POST /internal/chat {"text": ...}` with `{"reply": "internal: " + text}`,
so the example's assertion is exact: the task output must contain
`internal: hello internal system`. That makes this example (like
[legacy-http-agent](../legacy-http-agent/README.md)) suitable as a
credential-free CI smoke test of the adapter pattern.

## How it works

```
kubectl apply AgentTask "adapter-task"
        |
        v
operator (task controller)
        |  runtime contract: POST /tasks, GET /tasks/{id}
        v
adapter-agent Pod (ManagedAgent, example-adapter:dev)
        |  contract shim wraps run() -> five-endpoint HTTP server
        |  run() translates: input.prompt -> {"text": prompt}
        |  private API: POST /internal/chat
        v
internal-agent Deployment + Service (example-internal-agent:dev, port 9000)
        |  deterministic: {"reply": "internal: " + text}
        v
adapter returns {"response": "internal: hello internal system",
                 "via": "custom-adapter"}
        |
        v
AgentTask status.phase: Succeeded
AgentTask status.output: {"response":"internal: hello internal system","via":"custom-adapter"}
```

Two workloads, two images:

- **`internal-agent`** — a plain Deployment + Service
  (`internal-deployment.yaml`), simulating a pre-existing internal system
  elsewhere in the cluster. It is *not* a ManagedAgent and the operator
  never talks to it directly. It runs as its own Deployment rather than a
  same-pod sidecar because ManagedAgent renders a single-container
  StatefulSet, and legacy task dispatch must reach the adapter.
- **`adapter-agent`** — the ManagedAgent (`managedagent.yaml`). Its image
  is ~20 lines of Python (`adapter.py`) plus the shared contract shim.
  This is the only code you write when integrating a real internal system.

The adapter finds the internal service via `INTERNAL_AGENT_URL` (default
`http://internal-agent.default.svc:9000`), so pointing it at a different
namespace or host is an env-var change, not a code change.

## Prerequisites

- docker, kind, helm, kubectl installed locally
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

The script builds and loads both images, deploys the internal service and
the adapter agent, submits `adapter-task`, and asserts the output contains
`internal: hello internal system` — a deterministic round-trip check, not a
fuzzy LLM-output match. It then queries the shared agent gateway and
asserts `internal: hello via gateway` (see
[Via the agent gateway](#via-the-agent-gateway)). It is idempotent:
re-running resets the task, restarts both workloads (so same-tag image
rebuilds reach the pods), and re-applies the manifests.

## Manual walkthrough

Run every command in this walkthrough from this example directory
(`examples/custom-adapter-agent/`), so the relative manifest paths in the
later steps work. `run.sh` does the equivalent automatically.

### 1. Build and load both images

The build context is the **examples/ directory** (`..` from here — the
adapter Dockerfile COPYs both `common/shim/` and `custom-adapter-agent/`):

```bash
docker build -t example-internal-agent:dev -f Dockerfile.internal ..
docker build -t example-adapter:dev -f Dockerfile.adapter ..
kind load docker-image example-internal-agent:dev --name agent-examples
kind load docker-image example-adapter:dev --name agent-examples
```

### 2. Deploy the internal service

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

### 3. Deploy the adapter agent

```bash
kubectl apply -f managedagent.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/adapter-agent --timeout=300s
kubectl get pods -l agent.managed.io/agent=adapter-agent
# NAME              READY   STATUS    RESTARTS   AGE
# adapter-agent-0   1/1     Running   0          30s
```

The operator renders a StatefulSet + Service for `adapter-agent` exactly
as for any other agent image — it has no idea an internal service sits
behind it.

A note on `spec.model`: the CRD requires a `model` block, but this agent
never calls an LLM. The block points at the internal service for
documentation purposes, and there is **no `apiKeySecretRef`** — nothing to
leak, nothing to configure. The adapter reads `INTERNAL_AGENT_URL` (whose
default matches) to find the service.

### 4. Submit the task and read the output

```bash
kubectl apply -f agenttask.yaml
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded agenttask/adapter-task --timeout=300s
kubectl get agenttask adapter-task -o jsonpath='{.status.output}'; echo
```

Expected output:

```json
{"response":"internal: hello internal system","via":"custom-adapter"}
```

The `response` prefix `internal: ` proves the reply came from the internal
service, and `via` marks the adapter path. `run.sh` greps for exactly this
substring.

### 5. Try the contract by hand (optional)

The adapter speaks the same five-endpoint contract as every agent image
(full reference: [legacy-http-agent](../legacy-http-agent/README.md#contract-reference)):

```bash
kubectl port-forward svc/adapter-agent 18080:8080 &
curl -s -X POST http://127.0.0.1:18080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"taskId":"manual-1","input":{"prompt":"hand shake"}}'
curl -s http://127.0.0.1:18080/tasks/manual-1
# {"phase":"succeeded","output":{"response":"internal: hand shake","via":"custom-adapter"}}
```

## Via the agent gateway

`run.sh` finishes with one query through the shared **agent gateway**
(`examples/common/gateway`, deployed by `ensure_gateway` in
`examples/common/lib.sh`), bypassing AgentTask dispatch. The adapter is
stateless, so `adapter-gw-session` need not exist as an AgentSession CR —
the example gateway does not validate session existence; it forwards the
session id to the runtime contract. With the port-forward up
(`127.0.0.1:18091`):

```bash
curl -sS -X POST http://127.0.0.1:18091/v1/agents/adapter-agent/sessions/adapter-gw-session/query \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"hello via gateway"}'
# {"response":"internal: hello via gateway","via":"custom-adapter"}
```

See the [selection guide](../README.md#choosing-agenttask-vs-agent-gateway)
for when to use which path.

## CRD map

| Manifest | Kind | Name | Role |
|---|---|---|---|
| `internal-deployment.yaml` | Deployment + Service | `internal-agent` | The pre-existing internal system (private API, port 9000) — plain Kubernetes, not operator-managed |
| `managedagent.yaml` | ManagedAgent | `adapter-agent` | The adapter workload (StatefulSet + Service, `example-adapter:dev`) |
| `agenttask.yaml` | AgentTask | `adapter-task` | One-shot legacy task, `input.prompt: "hello internal system"` |

## Adapting this to your own service

1. Replace `internal_service.py` with your real system (or drop the
   Deployment entirely and point `INTERNAL_AGENT_URL` at an existing
   Service).
2. Edit `run()` in `adapter.py`: map the task `input` to your API's request
   shape, call it, and map the response back to an output dict. The shim
   handles the contract, idempotency, and threading for you.
3. Keep the assertions in `run.sh` deterministic if your service is; for
   real-LLM backends, see the [harness](../harness-agent/README.md) or
   [a2a](../a2a-agent/README.md) examples for marker-based checks.

## Troubleshooting

- **Adapter agent never becomes Ready** —
  `kubectl describe managedagent adapter-agent` and check the Conditions;
  then `kubectl logs adapter-agent-0`. Image pull errors usually mean
  `example-adapter:dev` was not loaded into kind (re-run `./run.sh`, which
  builds and loads both images).
- **Task Failed with a connection error** — the adapter could not reach
  the internal service. Check it is running:
  `kubectl get pods -l app=internal-agent` and
  `kubectl logs -l app=internal-agent`. If your internal service lives in
  another namespace, set `INTERNAL_AGENT_URL` accordingly (the default is
  `http://internal-agent.default.svc:9000`).
- **Task output missing `internal: hello internal system`** — the
  round-trip went somewhere unexpected. Compare
  `kubectl get agenttask adapter-task -o yaml` (`status.output`,
  `status.conditions`) with the adapter logs; a stale pod from a previous
  same-tag build is the usual suspect — `run.sh` restarts both workloads
  on every run for exactly this reason.
- **`rollout status` times out after a rebuild** — kind still has the old
  image layer cached under the same tag. Re-run `./run.sh` (it re-loads
  the image and restarts the workloads), or
  `kind load docker-image example-adapter:dev --name agent-examples`
  followed by `kubectl rollout restart statefulset/adapter-agent`.

## Cleanup

Delete in dependency order — task, then adapter agent, then the internal
service:

```bash
kubectl delete -f agenttask.yaml --ignore-not-found
kubectl delete -f managedagent.yaml --ignore-not-found
kubectl delete -f internal-deployment.yaml --ignore-not-found
```

Tear down the whole cluster when done with all examples:

```bash
kind delete cluster --name agent-examples
```
