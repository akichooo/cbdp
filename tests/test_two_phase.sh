#!/bin/bash
# End-to-end correctness: local mode, 2 workers, complete top-25 sorted desc.

set -euo pipefail

FILELIST="${FILELIST:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv}"
COORDINATOR="${COORDINATOR:-./build/coordinator}"
WORKER="${WORKER:-./build/worker}"
PORT="${PORT:-8080}"
SHARDS="${SHARDS:-8}"
TOP_K=25
KEY_REGEX='[0-9]+-[0-9]+-[0-9]+'

if [[ ! -x "$COORDINATOR" || ! -x "$WORKER" ]]; then
    echo "Error: build the project first (cmake -B build && cmake --build build)" >&2
    exit 1
fi

TMPDIR=$(mktemp -d)
SHUFFLE_DIR="$TMPDIR/shuffle"
mkdir -p "$SHUFFLE_DIR"
trap 'rm -rf "$TMPDIR"' EXIT

echo ">>> Two-phase run (local mode, 2 workers, $SHARDS shards)"
"$COORDINATOR" --port "$PORT" --workers 2 --shards "$SHARDS" --top-k "$TOP_K" \
    --filelist "$FILELIST" \
    > "$TMPDIR/coord.log" 2>&1 &
COORD_PID=$!

sleep 0.5
"$WORKER" --host localhost --port "$PORT" --id worker-1 \
    --shuffle-mode local --shuffle-dir "$SHUFFLE_DIR" \
    > "$TMPDIR/w1.log" 2>&1 &
"$WORKER" --host localhost --port "$PORT" --id worker-2 \
    --shuffle-mode local --shuffle-dir "$SHUFFLE_DIR" \
    > "$TMPDIR/w2.log" 2>&1 &

wait "$COORD_PID"

TOP_LINES=$(grep -E "^[0-9]+\. ${KEY_REGEX} - [0-9]+ trips" "$TMPDIR/coord.log" || true)
NUM_LINES=$(printf "%s\n" "$TOP_LINES" | grep -c . || true)

if (( NUM_LINES != TOP_K )); then
    echo "FAIL: expected $TOP_K ranked pairs in output, got $NUM_LINES"
    echo ""
    echo "Coordinator log:"
    cat "$TMPDIR/coord.log"
    exit 1
fi

PREV=""
RANK=0
while IFS= read -r line; do
    RANK=$((RANK + 1))
    COUNT=$(echo "$line" | awk '{print $4}')
    if [[ -n "$PREV" ]] && (( COUNT > PREV )); then
        echo "FAIL: rank $RANK has count $COUNT > previous $PREV"
        exit 1
    fi
    PREV=$COUNT
done <<< "$TOP_LINES"

TOP1_COUNT=$(echo "$TOP_LINES" | head -1 | awk '{print $4}')
if (( TOP1_COUNT <= 0 )); then
    echo "FAIL: top-1 count is $TOP1_COUNT"
    exit 1
fi

TOP1_KEY=$(echo "$TOP_LINES" | head -1 | awk '{print $2}')
echo "PASS: got $NUM_LINES-entry top-K, sorted desc, top-1 = $TOP1_KEY ($TOP1_COUNT trips)"
echo ""
echo "Two-phase test passed."
