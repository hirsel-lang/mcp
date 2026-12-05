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

cd "$ROOT_DIR/conformance"
if [ ! -d node_modules ]; then
    pnpm install --frozen-lockfile
fi

# Steps 6 and 7 both run and report their counts; the script fails after them if either is red.
status=0

echo "==> 6. Run differential & live cross-SDK regression tests vs official @modelcontextprotocol TS SDK"
DIFF_LOG="$(mktemp)"
trap 'rm -f "$TMP_PACK" "$DIFF_LOG"' EXIT
pnpm test 2>&1 | tee "$DIFF_LOG" || status=1
diff_tests="$(sed -n 's/^ℹ tests \([0-9]*\)$/\1/p' "$DIFF_LOG")"
diff_pass="$(sed -n 's/^ℹ pass \([0-9]*\)$/\1/p' "$DIFF_LOG")"
echo "differential tests: passed ${diff_pass:-0}/${diff_tests:-0}"
if [ "${diff_tests:-0}" -eq 0 ] || [ "${diff_pass:-0}" -ne "${diff_tests:-0}" ]; then
    status=1
fi

echo "==> 7. Official MCP conformance suite (@modelcontextprotocol/conformance) vs the Hirsel server and client"
node official.ts || status=1

exit "$status"
