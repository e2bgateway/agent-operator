# Examples — one per agent integration type

Runnable examples for the agent integration types described in
[docs/managed-agents-spec.md](../docs/managed-agents-spec.md). Each example
directory has its own `README.md`, a one-shot `run.sh` that deploys against
a local kind cluster running this repo's operator + event API, and the
manifests it applies. Every `run.sh` was executed end-to-end locally before
landing.

## Index

| Type | Directory | Native support today |
|---|---|---|
| 1 — platform harness | [harness-agent](harness-agent/README.md) | Bridged: repo-provided generic harness image; native `spec.harness` is Phase 3 |
| 2 — A2A protocol | [a2a-agent](a2a-agent/README.md) | Yes — native `AgentRuntime` (`protocol: a2a`), operator speaks A2A v0.3 JSON-RPC to the pod |
| 3 — AgentScope | [agentscope-agent](agentscope-agent/README.md) | Yes — native `AgentRuntime` (`protocol: agentscope`), operator consumes the agentscope-runtime `/process` SSE stream |
| 4a — LangGraph | [langgraph-agent](langgraph-agent/README.md) | Yes, via image (legacy-http contract) |
| 4b — AutoGen | [autogen-agent](autogen-agent/README.md) | Yes, via image (legacy-http contract) |
| 4c — CrewAI | [crewai-agent](crewai-agent/README.md) | Yes, via image (legacy-http contract) |
| 5 — legacy-http | [legacy-http-agent](legacy-http-agent/README.md) | Yes — the implemented native path (five-endpoint runtime contract) |
| 6 — custom adapter | [custom-adapter-agent](custom-adapter-agent/README.md) | Yes — native `AgentRuntime` (`protocol: custom`), operator calls the service's `POST /tasks` directly |

All eight directories exist at this commit, and **every example supports
both request paths**: AgentTask dispatch and a synchronous query (each
`run.sh` exercises both). The three native-protocol examples (a2a,
agentscope, custom) query through the SDK
[`query-cli`](common/query-cli/main.go), which submits a session-scoped
AgentTask (default dispatch mode) and waits for its output — governed
dispatch with a synchronous UX. The remaining five examples query through
the shared [agent gateway](common/gateway/), an example-level HTTP front
door that bypasses operator dispatch. "Bridged" (harness) means the
example implements the five-endpoint runtime contract while the native
platform integration for that type is still a future phase — the example
README says so explicitly.

## Prerequisites

- docker, kind, helm, kubectl installed locally.
- Go 1.26+ for the native examples' SDK query CLI (`go run` from the repo
  root).
- The shared examples cluster, up once per machine:

  ```bash
  examples/common/cluster-up.sh
  ```

- **LLM credentials in your shell** for the real-LLM examples (harness,
  a2a, agentscope, langgraph, autogen, crewai):

  ```bash
  source ~/.zshrc   # sets ANTHROPIC_BASE_URL, ANTHROPIC_AUTH_TOKEN, ANTHROPIC_MODEL
  ```

  `legacy-http-agent` (deterministic mock) and `custom-adapter-agent`
  (deterministic adapter) need no credentials.

> **Security note:** `run.sh` creates the Kubernetes Secret
> `llm-credentials` from your shell environment (env → API server only).
> Keys are **never written to this repo** — do not paste API keys into
> manifests or commit rendered manifests with real values.

Recommended order: start with [legacy-http-agent](legacy-http-agent/README.md)
(the baseline contract, no LLM needed), then
[harness-agent](harness-agent/README.md) (zero user code, real LLM,
multi-turn memory), then the SDK examples.

## Choosing AgentTask vs Agent Gateway

There are two ways to send work to a deployed agent:

- **AgentTask** — declare an `AgentTask` CR; the operator admits, dispatches,
  and reconciles it asynchronously. This is the native, governed path.
  The SDK [`query-cli`](common/query-cli/main.go) (used by the a2a,
  agentscope, and custom examples) is a synchronous front end on this
  path: it submits the prompt as a session-scoped AgentTask via
  [pkg/sdk](../pkg/sdk/), waits, and prints the output.
- **Agent gateway** — a stable in-cluster HTTP entry point that forwards
  synchronous queries straight to the agent pod's runtime contract,
  bypassing operator dispatch. This is **example-level user-space
  code** used by the five legacy-contract examples
  ([common/gateway](common/gateway/), deployed by `ensure_gateway` in
  `common/lib.sh`; see
  [harness-agent's gateway section](harness-agent/README.md#direct-query-via-the-agent-gateway)),
  not a platform feature; a native session query API is Phase 3.

| Dimension | AgentTask | Agent gateway (example) |
|---|---|---|
| Interaction model | Async CR: `kubectl apply`, operator reconciles | Sync HTTP request/response |
| Latency | Dispatch + poll loop; fine for offline work | Direct pod call; lowest overhead, fits interactive use |
| Governance | Quota admission, AgentPolicy, egress control apply | Bypassed — a `Paused` session still answers direct queries |
| Reliability | Operator retry/backoff, task timeout (default 300s; example manifests set 180s), callbacks/finalizers | DIY — the example gateway only has its own 170s poll deadline |
| Auditability | K8s objects (`kubectl get agenttasks`), GitOps-visible | Gateway/pod logs only |
| Session capabilities | Execution modes (`append-to-session`, `create-session`, `interrupt`), event-mode sessions | Same per-session history via the runtime contract; no lifecycle control |
| Platform status | Native, implemented | Example code; native query API is Phase 3 |

Decision guidance:

- **Batch / offline / CI / cron / governed multi-tenant work → AgentTask.**
  You want admission, retries, timeouts, and an audit trail.
- **Interactive chat / online serving / debugging → gateway.** You want a
  synchronous answer with minimal overhead and control the callers yourself.
- **Production combo:** use a gateway as the interactive front door, and
  turn governed/background work into AgentTasks. Do not expose the
  example gateway as-is: it has no authentication, authorization, or rate
  limiting.

Scenario → example:

| Scenario | Start here |
|---|---|
| Learn the runtime contract; CI smoke test without LLM keys | [legacy-http-agent](legacy-http-agent/README.md) |
| Zero-code real-LLM agent with multi-turn memory | [harness-agent](harness-agent/README.md) |
| Try the synchronous gateway path | Any legacy-contract example — start with [harness-agent's gateway section](harness-agent/README.md#direct-query-via-the-agent-gateway) |
| Query a native agent synchronously (SDK) | [a2a-agent](a2a-agent/README.md#via-the-sdk-query-cli), [agentscope-agent](agentscope-agent/README.md#via-the-sdk-query-cli), or [custom-adapter-agent](custom-adapter-agent/README.md#via-the-sdk-query-cli) |
| A2A protocol interoperability | [a2a-agent](a2a-agent/README.md) |
| AgentScope SDK | [agentscope-agent](agentscope-agent/README.md) |
| LangGraph SDK | [langgraph-agent](langgraph-agent/README.md) |
| AutoGen SDK | [autogen-agent](autogen-agent/README.md) |
| CrewAI SDK | [crewai-agent](crewai-agent/README.md) |
| Integrate a pre-existing internal service (custom protocol) | [custom-adapter-agent](custom-adapter-agent/README.md) |

## Same session, both paths at once — mutual exclusion?

Can an AgentTask and a direct query hit the **same session** concurrently?
Verified in this branch:

- **Single replica (the examples' default): SAFE.** The runtime's
  per-session lock serializes history read → LLM call → write for **both**
  paths (harness: `sessMu` + a concurrency test; a2a: per-context
  whole-turn `asyncio.Lock`; agentscope: per-session `asyncio.Lock`).
  Concurrent submissions queue; no lost turns. The native examples'
  query-cli turns are AgentTasks, so they serialize through the same
  dispatch path.
- **Multi replica: DIVERGES.** The locks are in-process and history is
  per-pod (StatefulSet PVC / in-memory). Operator dispatch uses **soft**
  session affinity only, and the gateway's Service DNS load-balances, so
  two concurrent turns can land on different pods and fork the history.
  Production needs externalized session state or sticky session routing —
  out of scope for the examples.
- **Governance boundary:** `desiredState: Paused`, interrupt, and quota
  admission constrain **only the AgentTask path** (including query-cli).
  Gateway direct queries bypass them — a paused session still answers
  direct queries.

## Cleanup

Each example README has a cleanup section deleting its own objects. The
`llm-credentials` Secret is shared by all LLM examples, and the
`agent-gateway` Deployment/Service (`common/gateway/gateway-deployment.yaml`)
is shared by all examples — delete either only when you are done with all
of them. To tear down the whole cluster:

```bash
kind delete cluster --name agent-examples
```
