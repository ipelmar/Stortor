#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
overlay=$(mktemp)
trap 'rm -f "$overlay"' EXIT
python3 scripts/test_overlay.py "$overlay"
go test -race -overlay "$overlay" ./...
go vet ./...
