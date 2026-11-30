#!/usr/bin/env bash
# Install SIG Apps agent-sandbox (CRDs + controller) into the current kubectl
# context, loading the controller image into the named kind cluster.
#
# The local checkout's k8s/controller.yaml ships a ko:// placeholder image
# (no published image is pullable on this host), so the controller is always
# built from local source:
#   1. cross-compile cmd/agent-sandbox-controller for linux/<host arch>
#   2. package it on the cached distroless/static-debian13:nonroot base
#   3. kind load + patch the Deployment image (imagePullPolicy=IfNotPresent)
#
# The extensions manifests are applied too: SandboxTemplate (used by
# ManagedAgent.spec.sandbox.templateRef) is an extensions API, served by the
# same controller with --extensions (extensions.controller.yaml re-declares
# the core Deployment with that flag).
set -euo pipefail

SRC=${AGENT_SANDBOX_SRC:-/Users/dongjiang/Documents/go/src/sigs.k8s.io/kubernetes-sigs/agent-sandbox}
CLUSTER=${AGENT_SANDBOX_CLUSTER:-agent-e2e}
IMAGE=agent-sandbox-controller:dev
CONTAINER_CLI=${CONTAINER_CLI:-docker}

if [[ ! -d "$SRC" ]]; then
  echo "agent-sandbox checkout not found at $SRC (set AGENT_SANDBOX_SRC)" >&2
  exit 1
fi

# CRDs: Sandbox (core) + SandboxTemplate/SandboxClaim/SandboxWarmPool (extensions).
kubectl apply -f "$SRC/k8s/crds/"
# Core controller + RBAC, then extensions RBAC/binding and the extensions
# variant of the Deployment (same name; adds --extensions and config mount).
kubectl apply -f "$SRC/k8s/controller.yaml" -f "$SRC/k8s/rbac.generated.yaml"
kubectl apply -f "$SRC/k8s/extensions.yaml" -f "$SRC/k8s/extensions-rbac.generated.yaml"
kubectl apply -f "$SRC/k8s/extensions.controller.yaml"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
echo "building agent-sandbox controller from $SRC" >&2
(cd "$SRC" && CGO_ENABLED=0 GOOS=linux GOARCH="$(go env GOARCH)" \
  go build -o "$TMP/agent-sandbox-controller" ./cmd/agent-sandbox-controller)
cat > "$TMP/Dockerfile" <<'EOF'
FROM gcr.io/distroless/static-debian13:nonroot
COPY agent-sandbox-controller /agent-sandbox-controller
ENTRYPOINT ["/agent-sandbox-controller"]
EOF
"$CONTAINER_CLI" build -t "$IMAGE" "$TMP"
kind load docker-image "$IMAGE" --name "$CLUSTER"

# Replace the ko:// placeholder; IfNotPresent is required because the
# placeholder's implicit :latest defaulted the policy to Always.
kubectl -n agent-sandbox-system patch deployment agent-sandbox-controller -p \
  '{"spec":{"template":{"spec":{"containers":[{"name":"agent-sandbox-controller","image":"'"$IMAGE"'","imagePullPolicy":"IfNotPresent"}]}}}}'
kubectl -n agent-sandbox-system rollout status deployment/agent-sandbox-controller --timeout=180s
echo "agent-sandbox installed"
