#!/bin/bash
# Load balance: with 4 workers and 16 shards, each worker must merge >= 2 shards.

set -euo pipefail

FILELIST="${FILELIST:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv}"
COORDINATOR="${COORDINATOR:-./build/coordinator}"
WORKER="${WORKER:-./build/worker}"
PORT="${PORT:-8300}"
NUM_WORKERS=4
NUM_SHARDS=16
MIN_SHARDS_PER_WORKER=2   # 16 / 4 = 4; we require at least half

if [[ ! -x "$COORDINATOR" || ! -x "$WORKER" ]]; then
    echo "Error: build the project first (cmake -B build && cmake --build build)" >&2
    exit 1
fi

TMPDIR=$(mktemp -d)
SHUFFLE_DIR="$TMPDIR/shuffle"
mkdir -p "$SHUFFLE_DIR"
trap 'rm -rf "$TMPDIR"' EXIT

echo ">>> Running with $NUM_WORKERS workers, $NUM_SHARDS shards"
"$COORDINATOR" --port "$PORT" --workers "$NUM_WORKERS" --shards "$NUM_SHARDS" \
    --filelist "$FILELIST" \
    > "$TMPDIR/coord.log" 2>&1 &
COORD_PID=$!

sleep 0.5
for ((i=1; i<=NUM_WORKERS; i++)); do
    "$WORKER" --host localhost --port "$PORT" --id "worker-$i" \
        --shuffle-mode local --shuffle-dir "$SHUFFLE_DIR" \
        > "$TMPDIR/w$i.log" 2>&1 &
done

wait "$COORD_PID"

echo ""
echo "=== Map phase (partitions fetched per worker) ==="
TOTAL_FETCH=0
for ((i=1; i<=NUM_WORKERS; i++)); do
    count=$(grep -c "^\[worker-$i\] Fetching" "$TMPDIR/w$i.log" 2>/dev/null || true)
    count=${count:-0}
    echo "    worker-$i: $count"
    TOTAL_FETCH=$((TOTAL_FETCH + count))
done
if (( TOTAL_FETCH == 0 )); then
    echo "FAIL: no partitions fetched"
    exit 1
fi

echo ""
echo "=== Merge phase (shards merged per worker) ==="
FAIL=0
for ((i=1; i<=NUM_WORKERS; i++)); do
    count=$(grep -c "^\[worker-$i\] Merged shard " "$TMPDIR/w$i.log" 2>/dev/null || true)
    count=${count:-0}
    echo "    worker-$i: $count shards"
    if (( count < MIN_SHARDS_PER_WORKER )); then
        echo "        FAIL: worker-$i merged $count shards, required >= $MIN_SHARDS_PER_WORKER"
        FAIL=1
    fi
done

if (( FAIL == 1 )); then
    echo ""
    echo "Coordinator log:"
    cat "$TMPDIR/coord.log"
    exit 1
fi

echo ""
echo "PASS: all $NUM_WORKERS workers merged >= $MIN_SHARDS_PER_WORKER shards"
echo "Load balance test passed."
