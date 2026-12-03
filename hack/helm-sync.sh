#!/usr/bin/env bash
# Sync controller-gen output (config/) into the helm chart: CRDs verbatim,
# ClusterRole rules extracted from config/rbac/role.yaml. Run after
# `make manifests`. CI checks drift with
# `make helm-sync && git add -N helm/ && git diff --exit-code helm/ bundle.yaml`.
# (`make helm-sync` also regenerates bundle.yaml via scripts/generate-bundle.sh
# so kustomize-bundle drift is covered by the same check.)
set -euo pipefail
cd "$(dirname "$0")/.."
CHART=helm/agent-operator

mkdir -p "$CHART/crds" "$CHART/templates/operator"
rm -f "$CHART"/crds/*.yaml
cp config/crd/bases/agent.managed.io_*.yaml "$CHART/crds/"

{
  cat <<'EOF'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ include "agent-operator.fullname" . }}
  labels:
    {{- include "agent-operator.labels" . | nindent 4 }}
EOF
  awk '/^rules:/{f=1} f' config/rbac/role.yaml
} > "$CHART/templates/operator/clusterrole.yaml"

echo "helm chart synced from config/"
