#!/usr/bin/env bash
# Build the observer binary (static). It runs as a host process under pm2.
# The binary carries the git commit and a SHA-256 over its sources. Because the code may be
# uncommitted, the exact source tree is also archived as <data_root>/runs/src/observer-<hash>.tar.gz,
# so every run's code can be recovered from the hash recorded in runs/<run_id>.json.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
data_root=$(awk '/^data_root:/ {print $2}' "$here/config.yaml")
cd "$here/observer"
commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
if [ "$commit" != unknown ] && [ -n "$(git status --porcelain -- .)" ]; then commit="${commit}-uncommitted"; fi
files=$(ls *.go go.mod go.sum | sort)
src_hash=$(cat $files | sha256sum | cut -c1-16)
GOTOOLCHAIN=go1.25.1 go test ./...
GOTOOLCHAIN=go1.25.1 CGO_ENABLED=0 go build -trimpath \
  -ldflags "-s -w -X main.gitCommit=${commit} -X main.sourceHash=${src_hash}" -o observer .
mkdir -p "$data_root/runs/src"
tar -czf "$data_root/runs/src/observer-${src_hash}.tar.gz" $files
echo "built observer commit=${commit} source=${src_hash}"
