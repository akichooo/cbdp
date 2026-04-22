#!/bin/bash
# Shard routing: global top-25 must be independent of --shards and --workers.

set -euo pipefail

FILELIST="${FILELIST:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv}"
COORDINATOR="${COORDINATOR:-./build/coordinator}"
WORKER="${WORKER:-./build/worker}"
BASE_PORT="${BASE_PORT:-8200}"
TOP_K=25

if [[ ! -x "$COORDINATOR" || ! -x "$WORKER" ]]; then
    echo "Error: build the project first (cmake -B build && cmake --build build)" >&2
    exit 1
fi

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

run_pipeline() {
    local workers=$1
    local shards=$2
    local outdir=$3
    local port=$4
    mkdir -p "$outdir"
    local shuffle="$outdir/shuffle"
    mkdir -p "$shuffle"

    "$COORDINATOR" --port "$port" --workers "$workers" \
        --shards "$shards" --top-k "$TOP_K" --filelist "$FILELIST" \
        > "$outdir/coord.log" 2>&1 &
    local coord=$!

    sleep 0.5
    for ((i=1; i<=workers; i++)); do
        "$WORKER" --host localhost --port "$port" --id "worker-$i" \
            --shuffle-mode local --shuffle-dir "$shuffle" \
            > "$outdir/w$i.log" 2>&1 &
    done

    wait "$coord"

    grep -E "^[0-9]+\. [0-9]+-[0-9]+-[0-9]+ - [0-9]+ trips" "$outdir/coord.log" \
        | awk '{print $2, $4}' > "$outdir/ranked.txt"
}

echo ">>> Run A: 2 workers, 8 shards"
run_pipeline 2 8 "$TMPDIR/a" $BASE_PORT

echo ">>> Run B: 4 workers, 16 shards"
run_pipeline 4 16 "$TMPDIR/b" $((BASE_PORT + 1))

if ! diff -u "$TMPDIR/a/ranked.txt" "$TMPDIR/b/ranked.txt" > "$TMPDIR/diff.txt"; then
    echo "FAIL: top-$TOP_K differs between (2w, 8s) and (4w, 16s) runs"
    echo ""
    echo "Diff:"
    cat "$TMPDIR/diff.txt"
    echo ""
    echo "A log:"
    cat "$TMPDIR/a/coord.log"
    echo ""
    echo "B log:"
    cat "$TMPDIR/b/coord.log"
    exit 1
fi

bad=$(awk '$1 !~ /^[0-9]+-[0-9]+-[0-9]+$/ { print }' "$TMPDIR/a/ranked.txt" || true)
if [[ -n "$bad" ]]; then
    echo "FAIL: malformed key in top-K: $bad"
    exit 1
fi

lines=$(wc -l < "$TMPDIR/a/ranked.txt")
echo "PASS: both runs produced the same $lines-entry top-K"
echo ""
echo "Shard routing test passed."
