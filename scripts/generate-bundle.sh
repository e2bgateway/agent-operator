#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
kubectl kustomize config/default > bundle.yaml
echo "wrote bundle.yaml"
