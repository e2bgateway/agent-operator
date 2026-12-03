# agent-operator Helm chart

Installs the agent-operator (CRDs, RBAC, Deployment) and the optional agent
tool server.

## Install

    helm install agent-operator ./helm/agent-operator \
      -n agent-system --create-namespace

Use release name `agent-operator` so resource names match the kustomize
manifests (the e2e suite relies on this).

## CRDs

CRDs live in `crds/` and are synced from `config/crd/bases/` by
`make helm-sync`. Helm installs them on first install but **never upgrades or
deletes them**. To upgrade CRDs after a chart upgrade:

    kubectl apply -f config/crd/bases/

The upstream agent-sandbox CRDs (Sandbox/SandboxTemplate) are NOT part of this
chart; install them with `hack/install-agent-sandbox.sh` when sandboxed tasks
are needed.

## High availability

`operator.leaderElect` defaults to `true` (controller-runtime lease
`agent-operator.managed.io`). `operator.replicas > 1` is only safe with
leader election enabled — exactly one manager is active at a time.

## Upgrade caveats

- `toolserver.persistence.size`/`accessMode` changes fail on `helm upgrade`
  (PVC spec is immutable); migrate the PVC manually if needed.
- A custom `toolserver.namespace` must already exist — the chart does not
  create namespaces.

## Tool server

Enabled by default (`toolserver.enabled`). For single-node kind clusters set
`--set toolserver.persistence.accessMode=ReadWriteOnce`. Set
`toolserver.namespace` to place it outside the release namespace (the e2e
suite uses `default`).

## Event API (Phase 2 data plane)

Enabled by default (`eventAPI.enabled`). Unlike the tool server, the
`agent-event-api` Deployment/Service are **rendered by the operator itself**
(leader-elected server-side apply in the operator namespace, re-applied every
5 minutes for drift correction); the chart only wires the operator flags
(`--event-api-image`, `--event-api-port`, `--event-store-backend`,
`--event-store-dsn-secret`, `--event-api-disabled`).

- `eventAPI.backend`: `memory` (dev only — events are lost on Pod restart) or
  `postgres` (durable; requires `eventAPI.dsnSecret`).
- `eventAPI.dsnSecret`: name of a Secret with key `dsn` holding the
  PostgreSQL DSN; mounted read-only at `/etc/event-api/dsn` in the event-api
  Pod. The Secret must exist in the operator namespace.
- `eventAPI.image.repository`/`tag`: data-plane image, pinned to the repo
  VERSION (default `ghcr.io/e2bgateway/agent-event-api:0.2.0`; the operator's
  compiled-in default embeds VERSION, and kind e2e overrides to the locally
  built `agent-event-api:dev`). Do not use a mutable `:latest` tag — with
  `PullIfNotPresent` nodes would keep stale data-plane images across upgrades.
- Set `eventAPI.enabled=false` to skip the data plane entirely (legacy
  behavior: controllers run without an event store).

The memory backend keeps offloaded payloads on an emptyDir volume
(single-node limitation, Phase 2 replicas=1); postgres + shared object
storage arrive in later phases.
