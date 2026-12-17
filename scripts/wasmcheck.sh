#!/usr/bin/env bash
# wasmcheck: run simcheck for seeds 1..40 natively and under GOOS=js GOARCH=wasm
# (with Go's go_js_wasm_exec and Node), and fail if any hash differs.
#
#   scripts/wasmcheck.sh            seeds 1..40
#   SEEDS=100 scripts/wasmcheck.sh  seeds 1..100
set -euo pipefail

cd "$(dirname "$0")/.."
seeds=${SEEDS:-40}

wasmexec="$(go env GOROOT)/lib/wasm/go_js_wasm_exec"
[ -x "$wasmexec" ] || wasmexec="$(go env GOROOT)/misc/wasm/go_js_wasm_exec"
[ -x "$wasmexec" ] || { echo "wasmcheck: go_js_wasm_exec not found" >&2; exit 2; }
command -v node >/dev/null || { echo "wasmcheck: node not found" >&2; exit 2; }

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

go build -o "$tmp/simcheck" ./cmd/simcheck
GOOS=js GOARCH=wasm go build -o "$tmp/simcheck.wasm" ./cmd/simcheck

fail=0
for seed in $(seq 1 "$seeds"); do
	native=$("$tmp/simcheck" -seed="$seed")
	wasm=$("$wasmexec" "$tmp/simcheck.wasm" -seed="$seed")
	if [ "$native" != "$wasm" ]; then
		echo "seed $seed: native $native, wasm $wasm"
		fail=1
	fi
done

if [ "$fail" -ne 0 ]; then
	echo "wasmcheck: FAIL"
	exit 1
fi
echo "wasmcheck: ok, seeds 1..$seeds give the same hash natively and under wasm"
