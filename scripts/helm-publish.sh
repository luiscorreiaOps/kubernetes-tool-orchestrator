#!/usr/bin/env bash
# Packages the chart pinned to an image digest and pushes it to an OCI registry,
# then signs it with cosign (keyless).
#
#   scripts/helm-publish.sh <version> <app-version> <image-digest> [--if-absent]
#
# Environment: REGISTRY_NAMESPACE, REGISTRY_TOKEN, optional REGISTRY (default
# registry-1.docker.io) and HELM_VERSION (installs that Helm when helm is
# missing). With --if-absent, an already published version is left untouched,
# so pushes to main publish a chart only when Chart.yaml's version changes.
set -euo pipefail
version="$1" app_version="$2" digest="$3" mode="${4:-}"
registry="${REGISTRY:-registry-1.docker.io}"
chart=charts/kubernetes-tool-orchestrator
name=kubernetes-tool-orchestrator
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || { echo "invalid chart version: $version" >&2; exit 1; }
[[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]] || { echo "invalid image digest" >&2; exit 1; }
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
if ! command -v helm >/dev/null; then
  archive="helm-${HELM_VERSION}-linux-amd64.tar.gz"
  curl -fsSL -o "$work/$archive" "https://get.helm.sh/${archive}"
  (cd "$work" && curl -fsSL "https://get.helm.sh/${archive}.sha256sum" | sha256sum -c -)
  tar -xzf "$work/$archive" -C "$work" linux-amd64/helm
  export PATH="$work/linux-amd64:$PATH"
fi
printf '%s' "$REGISTRY_TOKEN" | helm registry login "$registry" --username "$REGISTRY_NAMESPACE" --password-stdin
target="oci://${registry}/${REGISTRY_NAMESPACE}"
if [[ "$mode" == "--if-absent" ]] && helm show chart "${target}/${name}" --version "$version" >/dev/null 2>&1; then
  echo "chart ${name} ${version} already published; bump version in ${chart}/Chart.yaml to publish a new one"
  exit 0
fi
scripts/helm-check.sh
cp -r "$chart" "$work/chart"
# The packaged chart pins the image it was published with, by digest.
sed -i -e "s|^  repository: .*|  repository: docker.io/${REGISTRY_NAMESPACE}/kto|" \
  -e "s|^  digest: \"\"|  digest: \"${digest}\"|" "$work/chart/values.yaml"
grep -q "digest: \"${digest}\"" "$work/chart/values.yaml" || { echo "image digest not pinned" >&2; exit 1; }
helm package "$work/chart" --version "$version" --app-version "$app_version" -d "$work"
helm push "$work/${name}-${version}.tgz" "$target" 2>&1 | tee "$work/push.log"
chart_digest="$(sed -n 's/^Digest: //p' "$work/push.log")"
cosign sign --yes "${registry/registry-1./}/${REGISTRY_NAMESPACE}/${name}@${chart_digest}"
echo "published ${target}/${name}:${version} (${chart_digest})"
