#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p build
CGO_ENABLED=1 go build -tags sqlite_fts5 -o build/wacli ./cmd/wacli
echo "built: $(pwd)/build/wacli"
