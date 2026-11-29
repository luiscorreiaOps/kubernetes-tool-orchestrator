#!/usr/bin/env bash
# Lints and renders the Helm chart with the CI values and checks that missing
# required values fail instead of rendering an unusable release.
set -euo pipefail
chart=charts/kubernetes-tool-orchestrator
helm lint "$chart" -f "$chart/ci/ci-values.yaml" --strict
helm template ci "$chart" -f "$chart/ci/ci-values.yaml" > /dev/null
if helm template ci "$chart" > /dev/null 2>&1; then
  echo "chart rendered without credentials.existingSecret and config" >&2
  exit 1
fi
echo "helm chart ok"
