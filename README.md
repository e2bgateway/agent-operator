# agent-operator

Kubernetes operator for managed AI agents. Part of the e2bgateway platform.

## CRDs (agent.managed.io/v1alpha1)

- **ManagedAgent** — agent workload (StatefulSet + Service + ConfigMap + session PVC)
- **AgentTool** — tool registry (MCP / HTTP / shell)
- **AgentTask** — one-shot task with push dispatch, retry, timeout, callback
- **AgentSession** — stateful session with PVC-backed context continuity
- **AgentRevision** — immutable spec snapshots with rollback (M3)
- **AgentPolicy** — tool whitelist + egress NetworkPolicies for selected agents (M3)
- **AgentQuota** — namespace admission budgets for agents/tasks/tokens (M3)

Sandbox isolation reuses [SIG Apps agent-sandbox](https://agent-sandbox.sigs.k8s.io/);
gateway integration uses [agentgateway](https://github.com/agentgateway/agentgateway)
native CRDs + Gateway API (the operator creates Services; you write HTTPRoutes).

## Quickstart

    make docker-build     # build operator, mock runtime, tool-server images
    make kind-smoke       # M1: ManagedAgent Ready on kind
    make e2e              # M2-M4: task/session/recovery/revision/quota/sandbox/MCP e2e on kind

Deploy to an existing cluster:

    kubectl apply -k config/default   # or: kubectl apply -f bundle.yaml
    kubectl apply -f example/

## Runtime contract

Agent images implement: `GET /healthz`, `POST /tasks` (idempotent),
`GET /tasks/{id}`, `DELETE /tasks/{id}`, `GET /tasks` (in-flight only).
Config at `/etc/agent/config.yaml`, sessions at `/data/sessions`, port 8080.
See `pkg/runtime/client.go` and `pkg/mockruntime` for the reference implementation.

## Builtin tools

`config/default` also deploys the builtin tool server (`agent-toolserver:dev`)
into the `default` namespace, where agents call `agent-toolserver.<ns>.svc:8090`.
Agents in other namespaces need a tool-server instance deployed there too.

Register the 10-tool catalog with:

    kubectl apply -f example/builtin-tools/

| Tool (config name) | Endpoint |
| --- | --- |
| `bash` | `http://agent-toolserver.default.svc:8090/tools/bash` |
| `read` | `http://agent-toolserver.default.svc:8090/tools/read` |
| `write` | `http://agent-toolserver.default.svc:8090/tools/write` |
| `edit` | `http://agent-toolserver.default.svc:8090/tools/edit` |
| `glob` | `http://agent-toolserver.default.svc:8090/tools/glob` |
| `grep` | `http://agent-toolserver.default.svc:8090/tools/grep` |
| `web_fetch` | `http://agent-toolserver.default.svc:8090/tools/web-fetch` |
| `web_search` | `http://agent-toolserver.default.svc:8090/tools/web-search` |
| `todo_write` | `http://agent-toolserver.default.svc:8090/tools/todo-write` |
| `mark_artifacts` | `http://agent-toolserver.default.svc:8090/tools/mark-artifacts` |

Naming: `AgentTool` resource names and URL paths are RFC1123-compliant
(hyphens, e.g. `web-fetch`); `spec.builtin.name` and the tool names in the
rendered runtime config use the canonical underscore form (e.g. `web_fetch`).
Each catalog entry is an `AgentTool` with `type: builtin`. CRD defaults:
`enabled: true` and `approvalPolicy: always-allow`; set `enabled: false` to
withdraw a tool from the server's config (hot-reloaded, no restart), or
`approvalPolicy: require-approval` to mark it as needing human approval
before execution. `web_search` additionally needs search-provider
credentials — see "Search providers" under M4 below.

Trust boundary: the tool server is a shared service for mutually trusting
users in its namespace — sessions isolate workspace directories, not
security principals. `bash` is hardened (non-root uid 65532, read-only root
filesystem, 30s default / 120s max command timeout) but is not a sandbox;
M3 adds per-task agent-sandbox isolation (see "M3 governance" below).
`web-fetch` ignores `HTTP(S)_PROXY` when the SSRF guard is active (a proxy
would bypass dial-time IP pinning); use `-allow-private-networks` in proxied
clusters (disables pinning).

The workspace PVC requests ReadWriteMany, which needs an RWX-capable
StorageClass (e.g. NFS/CephFS). Kind's default local-path provisioner is
RWO-only, so `make e2e` applies `config/kind-e2e` — an overlay that patches
the PVC to ReadWriteOnce (the single-replica tool server is its only
consumer). On kind, use that overlay too; use `config/default` unchanged
where RWX storage is available.

## M3 governance

**Revisions / rollback.** Spec changes snapshot `AgentRevision`
`<agent>-rev-<n>` (hash-deduplicated, pruned to `spec.revisionHistoryLimit`,
default 10); `status.currentRevision` tracks the rollout. Roll back with:

    kubectl annotate managedagent demo agent.managed.io/rollback-to=1

The operator restores that snapshot's spec and consumes the annotation.

**Policies.** `spec.policyRef` opts an agent into an AgentPolicy
(`example/agentpolicy.yaml`): label selector, `allowedTools` whitelist, and
egress NetworkPolicies from `spec.egress`. A missing policy imposes no
constraints.

**Quotas.** Admission gates enforce the AgentQuota named `default` per
namespace; hard `0` = unlimited. Over budget: agent creation is Degraded,
tasks are not dispatched — both surface `QuotaExceeded` and retry.
`tokensPerDay` counts completed-task usage over a rolling 24h window
(`example/agentquota.yaml`).

**Sandboxed tasks.** `spec.sandbox.templateRef` points at a SandboxTemplate
(`example/sandboxtemplate.yaml`); each task gets an owned `Sandbox`
`<task>-sbx` copied from the blueprint, and dispatch waits for Ready.
Requires the agent-sandbox CRDs + controller:

    hack/install-agent-sandbox.sh   # builds from a local agent-sandbox
                                    # checkout (AGENT_SANDBOX_SRC), kind-loads it

`make e2e` installs it automatically and covers rollback, quota, and
sandboxed tasks alongside the M2 tests.

## M4 ecosystem

**MCP adapter.** The tool server also speaks MCP Streamable-HTTP at
`POST /mcp` (JSON-RPC 2.0, protocol version `2025-06-18`), exposing the same
builtin catalog with underscore names (`web_search`, `todo_write`, ...):

    curl -s http://agent-toolserver.default.svc:8090/mcp -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}'
    curl -s http://agent-toolserver.default.svc:8090/mcp -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
    curl -s http://agent-toolserver.default.svc:8090/mcp -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo hi"}}}'

Point any Streamable-HTTP MCP client at the same endpoint:

```json
{
  "mcpServers": {
    "agent-toolserver": {
      "type": "http",
      "url": "http://agent-toolserver.default.svc:8090/mcp"
    }
  }
}
```

MCP `tools/call` runs in the shared workspace session `mcp` and passes the
same policy gate as REST dispatch: a tool disabled via its `AgentTool`
(`enabled: false`) returns `isError: true`. Request bodies are capped at
2 MiB and client disconnect cancels the running tool.

**Search providers.** `web_search` selects its backend from the tool-server
Deployment's env (all credential refs are optional):

| `SEARCH_PROVIDER` | Credential env | Source |
| --- | --- | --- |
| `""` (default, Bing) | `BING_SEARCH_KEY` | Secret `web-search-key`, key `token` |
| `tavily` | `TAVILY_API_KEY` | Secret `web-search-key`, key `tavily` |
| `searxng` | `SEARXNG_URL` | ConfigMap `toolserver-search`, key `searxngUrl` |

`example/builtin-tools/web-search-secret.yaml` ships placeholders for the
Bing and Tavily keys. With no provider configured, `web_search` answers
503 not-configured. Self-hosted SearXNG must enable the JSON output format
(`formats: [html, json]` in its `settings.yml`); the stock image only
serves HTML and rejects `format=json` with 403.

## Development

    make test       # unit tests
    make envtest    # controller integration tests
    make docs       # regenerate Documentation/api-reference.md
    make bundle     # regenerate bundle.yaml

See TESTING.md and docs/architecture.md for design. Engineering layout
follows prometheus-operator conventions (separate pkg/apis and pkg/client
modules, per-resource packages, pure desired-state builders).
