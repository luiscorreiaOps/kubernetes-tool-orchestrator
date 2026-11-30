#!/usr/bin/env bash
# Lints and renders the Helm chart: the CI values, every optional component,
# and failures for missing required values. The admission policies packaged
# in the chart must be identical to the ones in deploy/.
set -euo pipefail
chart=charts/kubernetes-tool-orchestrator
cmp deploy/session-admission.yaml "$chart/files/session-admission.yaml"
cmp deploy/workspaces/admission.yaml "$chart/files/workspace-admission.yaml"
helm lint "$chart" -f "$chart/ci/ci-values.yaml" --strict
helm template ci "$chart" -f "$chart/ci/ci-values.yaml" > /dev/null
for values in "$chart"/ci/*-values.yaml; do
  helm lint "$chart" -f "$values" --strict > /dev/null
  helm template ci "$chart" -f "$values" > /dev/null
done
# The documented example must render once its placeholders are filled.
sed -e 's/<port>/8443/g' "$chart/examples/agent-gateway-values.yaml" | helm template ci "$chart" -f - > /dev/null
if helm template ci "$chart" > /dev/null 2>&1; then
  echo "chart rendered without credentials.existingSecret and config" >&2
  exit 1
fi
for missing in "internet.enabled=true,credentials.existingSecret=" "cli.enabled=true,cli.session.image=" "cli.enabled=true,cli.backend=workspace,cli.workspace.image=" "durable.enabled=true" "metrics.podMonitor.enabled=true" "standards.enabled=true" "standards.enabled=true,standards.image=x,standards.tokenSecret=t" "schedules.enabled=true" "schedules.enabled=true,schedules.keysSecret=k" "schedules.enabled=true,schedules.keysSecret=k,schedules.hub.url=ftp://x" "catalog.enabled=true" "catalog.enabled=true,catalog.tenantId=default"; do
  if helm template ci "$chart" -f "$chart/ci/ci-values.yaml" --set "$missing" > /dev/null 2>&1; then
    echo "chart rendered with a required value missing: $missing" >&2
    exit 1
  fi
done
echo "helm chart ok"
