#!/usr/bin/env bash
# Local checks. Run before every push. The integration tests build the
# daemon from the engine checkout in ../sorana, which also provides the
# drkr.io/sorana/api module (see README.md).
set -euo pipefail
cd "$(dirname "$0")/.."

GOLANGCI_LINT="go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0"

step() { printf '\n== %s\n' "$*"; }

[[ -d ../sorana/api ]] || { echo "../sorana is missing: clone the engine next to this repository" >&2; exit 1; }

step "format"
unformatted=$(gofmt -l .)
[[ -z "$unformatted" ]] || { echo "gofmt needed:" >&2; echo "$unformatted" >&2; exit 1; }

step "build and vet"
CGO_ENABLED=0 go build ./...
go vet ./...
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go vet ./...

step "lint"
$GOLANGCI_LINT run ./...

step "tests under -race"
CGO_ENABLED=1 go test -race -count=1 ./...

step "all checks passed"
