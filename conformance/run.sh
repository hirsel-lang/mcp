#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "==> 1. Format check (hirsel fmt --check)"
hirsel fmt --check src
hirsel fmt --check tests
hirsel fmt --check conformance/hirsel_harness

echo "==> 2. Type & capability check (hirsel check)"
hirsel check
hirsel check conformance/hirsel_harness

echo "==> 3. Pure Hirsel test suite (hirsel test)"
hirsel test . --rerun --test-timeout 300 -j 2

echo "==> 4. Pack verification (hirsel pack)"
TMP_PACK="$(mktemp --suffix=.hpkg)"
trap 'rm -f "$TMP_PACK"' EXIT
hirsel pack -o "$TMP_PACK"

echo "==> 5. Build Hirsel conformance harness binary"
hirsel build conformance/hirsel_harness -o conformance/hirsel_harness/hirsel-mcp-harness

echo "==> 6. Run differential & live cross-SDK regression tests vs official @modelcontextprotocol TS SDK"
cd "$ROOT_DIR/conformance"
if [ ! -d node_modules ]; then
    pnpm install --frozen-lockfile
fi
pnpm test
