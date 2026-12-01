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
