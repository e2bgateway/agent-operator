# Environment Variables

Reference for every environment variable the agent-operator components read.
Companion documents: [architecture.md](architecture.md) (what exists) and
[unimplemented-features.md](unimplemented-features.md) (roadmap and limits).

Most operator and data-plane configuration is passed as **command-line flags**,
not environment variables; the flags are listed in each component's
`cmd/<name>/main.go` and the helm chart. This page covers the variables that
are actually read from the environment, who sets them, and their defaults.

Legend: **operator-projected** = the operator renders it into a managed Pod
(the user does not set it directly); **secret-backed** = projected from a
Secret via `secretKeyRef` (the value never appears in a config file);
**user-set** = configured on the Deployment/helm values; **test-only** = read
only by the test suite.

## Harness Pod (`cmd/harness`)

The operator provisions one harness Pod per event-mode session
(`pkg/harnessctrl`). `BuildPod` projects the following environment; the harness
reads them at startup (`cmd/harness/main.go`, `pkg/harness/config.go`).

| Variable | Purpose | Default / source |
| --- | --- | --- |
| `AGENT_CONFIG_PATH` | Path to the harness config YAML (model, tools, limits). | `/etc/harness/config.yaml` (mounted ConfigMap `<session>-harness-config`); flag `--config`. operator-projected |
| `EVENT_API_URL` | Event API base URL the loop reads/writes events against. | operator-projected from `--event-api-namespace`/`--event-api-port`; flag `--event-api-url`. Required |
| `AGENT_SESSION_NAME` | The AgentSession this Pod drives. | operator-projected (`<session>`); flag `--session`. Required |
| `POD_NAMESPACE` | Session namespace. | operator-projected via `fieldRef metadata.namespace`; flag `--namespace` (falls back to `default`). |
| `AGENT_MODEL_API_KEY` | Model provider API key. | secret-backed from `ManagedAgent.spec.model.apiKeySecretRef`; overrides the config file. Never rendered into the config. |
| `AGENT_MODEL_ENDPOINT` | Overrides the model endpoint from the config file. | unset (config value used); env override only. |
| `AGENT_MODEL_NAME` | Overrides the model name from the config file. | unset (config value used); env override only. |
| `AGENT_TOOL_AUTH_<NAME>` | Bearer token for one configured tool backend. | secret-backed from `AgentTool.spec.authSecretRef`; read at call time. `<NAME>` = the tool name in uppercase with `-` → `_` (e.g. tool `my-tool` → `AGENT_TOOL_AUTH_MY_TOOL`). Sent only over https or loopback. |

Notes:
- `AGENT_MODEL_ENDPOINT`/`NAME`/`API_KEY` are applied by `LoadConfig` after the
  YAML is parsed; an unset variable leaves the config value untouched.
- Tool auth tokens are resolved by the kubelet (`secretKeyRef` env), so the
  operator never reads Secret values. Rotating a token requires a Pod restart.

## Mock Runtime (`pkg/mockruntime`)

| Variable | Purpose | Default |
| --- | --- | --- |
| `AGENT_CONFIG_PATH` | Agent runtime config (tool endpoints) for the mock runtime. | `/etc/agent/config.yaml` |

## Tool Server (`cmd/tool-server`)

The tool server's listen address, workspace root, and policy config are flags
(`--addr` `:8090`, `--workspace` `/workspace`, `--config`
`/etc/toolserver/config.yaml`, `--allow-private-networks`). The **web_search**
backend is selected from the environment (`pkg/toolserver/search_registry.go`);
the helm chart projects these from values.

| Variable | Purpose | Default / notes |
| --- | --- | --- |
| `SEARCH_PROVIDER` | Selects the search backend: `tavily`, `searxng`, or `bing`. | `bing` (any unrecognized value falls through to bing). When the matching key/URL below is unset, `web_search` answers `503 not-configured`. user-set |
| `TAVILY_API_KEY` | Tavily API key (used when `SEARCH_PROVIDER=tavily`). | unset |
| `SEARXNG_URL` | SearXNG instance base URL (used when `SEARCH_PROVIDER=searxng`). | unset |
| `BING_SEARCH_KEY` | Bing Search API key (default provider). | unset |

## Operator (`cmd/operator`)

| Variable | Purpose | Default |
| --- | --- | --- |
| `POD_NAMESPACE` | Default namespace for the operator-managed event-api Deployment/Service. | flag `--event-api-namespace` defaults to this; operator-projected via `fieldRef`. |

Other operator settings are flags (`--harness-image`, `--event-api-image`,
`--event-api-port`, `--event-store-backend`, `--event-store-dsn-secret`,
`--event-api-disabled`, `--event-api-peer-label`, `--metrics-bind-address`,
`--health-probe-bind-address`, `--leader-elect`, `--auto-gomemlimit-ratio`).

## Event API (`cmd/event-api`)

The event API is configured entirely by flags, not environment variables:
`--bind-address` (`:8082`), `--store-backend` (`memory`|`postgres`),
`--store-dsn`, `--store-dsn-file`, `--objects-dir`
(`/var/lib/event-api/objects`), `--max-payload-bytes`.

For postgres, the operator mounts the Secret named by `--event-store-dsn-secret`
(key `dsn`) at `/etc/event-api/dsn` and passes `--store-dsn-file` to the
container (`pkg/eventapi/controller.go`). The DSN therefore travels as a
mounted Secret file, not an environment variable.

## Test-only

| Variable | Purpose |
| --- | --- |
| `EVENTS_POSTGRES_DSN` | Enables the PostgreSQL event-store contract tests (`pkg/events`); the suite skips when unset (the memory backend always runs). |
| `KUBEBUILDER_ASSETS` | Path to the envtest control-plane binaries; `make envtest` installs and sets it automatically. |