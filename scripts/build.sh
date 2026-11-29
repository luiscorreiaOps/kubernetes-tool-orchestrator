#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
expected_go=$(sed -n 's/^go //p' go.mod)
export GOTOOLCHAIN="go${expected_go}"
test "$(go env GOVERSION)" = "go${expected_go}"
mkdir -p bin/licenses
export CGO_ENABLED=0
go build -trimpath -buildvcs=false -ldflags='-s -w' -o bin/tool-orchestrator ./cmd/tool-orchestrator
go build -trimpath -buildvcs=false -ldflags='-s -w' -o bin/tool-orchestrator-session-runtime ./cmd/session-runtime
go build -trimpath -buildvcs=false -ldflags='-s -w' -o bin/catalog-admin ./cmd/catalog-admin
go build -trimpath -buildvcs=false -ldflags='-s -w' -o bin/workspace-runtime ./cmd/workspace-runtime
cp LICENSE NOTICE bin/licenses/
cp "$(go env GOROOT)/LICENSE" bin/licenses/Go-LICENSE
while IFS=' ' read -r module license target; do
  directory=$(go list -m -f '{{.Dir}}' "$module")
  cp "$directory/$license" "bin/licenses/$target"
done <<'LICENSES'
github.com/xeipuuv/gojsonschema LICENSE-APACHE-2.0.txt gojsonschema-LICENSE
github.com/xeipuuv/gojsonpointer LICENSE-APACHE-2.0.txt gojsonpointer-LICENSE
github.com/xeipuuv/gojsonreference LICENSE-APACHE-2.0.txt gojsonreference-LICENSE
golang.org/x/net LICENSE x-net-LICENSE
github.com/wasilibs/go-re2 LICENSE go-re2-LICENSE
github.com/wasilibs/go-re2 NOTICE.txt go-re2-NOTICE
golang.org/x/sys LICENSE x-sys-LICENSE
golang.org/x/crypto/x509roots/fallback LICENSE x509roots-fallback-LICENSE
LICENSES
chmod 0644 bin/licenses/*
