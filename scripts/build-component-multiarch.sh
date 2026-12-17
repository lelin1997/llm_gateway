#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

SRC_DIR="${1:-./examples/components/echo_guard}"
OUT_ZIP="${2:-./bin/component-multiarch.zip}"
PLATFORMS="${PLATFORMS:-linux/amd64,linux/arm64,darwin/arm64}"

mkdir -p ./bin "$(dirname "$OUT_ZIP")"
go build -o ./bin/compctl ./cmd/compctl
./bin/compctl pack -src "$SRC_DIR" -platforms "$PLATFORMS" -out "$OUT_ZIP"
./bin/compctl verify -cross -zip "$OUT_ZIP"
