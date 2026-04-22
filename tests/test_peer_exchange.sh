#!/bin/bash
# Peer shuffle must produce the same top-K as local shuffle over localhost.

set -euo pipefail

FILELIST="${FILELIST:-https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv}"
COORDINATOR="${COORDINATOR:-./build/coordinator}"
WORKER="${WORKER:-./build/worker}"
BASE_PORT="${BASE_PORT:-8400}"
BASE_PEER_PORT="${BASE_PEER_PORT:-9400}"
NUM_WORKERS=2
NUM_SHARDS=8
TOP_K=25

if [[ ! -x "$COORDINATOR" || ! -x "$WORKER" ]]; then
    echo "Error: build the project first (cmake -B build && cmake --build build)" >&2
    exit 1
fi

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

run_local() {
    local outdir=$1
    local port=$2
    mkdir -p "$outdir"
    local shuffle="$outdir/shuffle"
    mkdir -p "$shuffle"

    "$COORDINATOR" --port "$port" --workers $NUM_WORKERS \
        --shards $NUM_SHARDS --top-k $TOP_K --filelist "$FILELIST" \
        > "$outdir/coord.log" 2>&1 &
    local coord=$!

    sleep 0.5
    "$WORKER" --host localhost --port "$port" --id worker-1 \
        --shuffle-mode local --shuffle-dir "$shuffle" \
        > "$outdir/w1.log" 2>&1 &
    "$WORKER" --host localhost --port "$port" --id worker-2 \
        --shuffle-mode local --shuffle-dir "$shuffle" \
        > "$outdir/w2.log" 2>&1 &

    wait "$coord"
    grep -E "^[0-9]+\. [0-9]+-[0-9]+-[0-9]+ - [0-9]+ trips" "$outdir/coord.log" \
        | awk '{print $2, $4}' > "$outdir/ranked.txt"
}

run_peer() {
    local outdir=$1
    local port=$2
    local peer1_port=$3
    local peer2_port=$4
    mkdir -p "$outdir"
    local s1="$outdir/shuffle1"
    local s2="$outdir/shuffle2"
    mkdir -p "$s1" "$s2"

    "$COORDINATOR" --port "$port" --workers $NUM_WORKERS \
        --shards $NUM_SHARDS --top-k $TOP_K --filelist "$FILELIST" \
        > "$outdir/coord.log" 2>&1 &
    local coord=$!

    sleep 0.5
    "$WORKER" --host localhost --port "$port" --id worker-1 \
        --shuffle-mode peer --shuffle-dir "$s1" \
        --peer-host 127.0.0.1 --peer-port "$peer1_port" \
        > "$outdir/w1.log" 2>&1 &
    "$WORKER" --host localhost --port "$port" --id worker-2 \
        --shuffle-mode peer --shuffle-dir "$s2" \
        --peer-host 127.0.0.1 --peer-port "$peer2_port" \
        > "$outdir/w2.log" 2>&1 &

    wait "$coord"
    grep -E "^[0-9]+\. [0-9]+-[0-9]+-[0-9]+ - [0-9]+ trips" "$outdir/coord.log" \
        | awk '{print $2, $4}' > "$outdir/ranked.txt"
}

echo ">>> Run A: local shuffle"
run_local "$TMPDIR/local" $BASE_PORT

echo ">>> Run B: peer shuffle (localhost TCP)"
run_peer "$TMPDIR/peer" $((BASE_PORT + 1)) $BASE_PEER_PORT $((BASE_PEER_PORT + 1))

# Guard: empty top-K must not match an empty top-K.
local_lines=$(wc -l < "$TMPDIR/local/ranked.txt")
peer_lines=$(wc -l < "$TMPDIR/peer/ranked.txt")
if (( local_lines == 0 || peer_lines == 0 )); then
    echo "FAIL: empty top-K (local=$local_lines, peer=$peer_lines)"
    echo ""
    echo "Local coordinator log:"
    cat "$TMPDIR/local/coord.log"
    echo ""
    echo "Peer coordinator log:"
    cat "$TMPDIR/peer/coord.log"
    exit 1
fi

if ! diff -u "$TMPDIR/local/ranked.txt" "$TMPDIR/peer/ranked.txt" > "$TMPDIR/diff.txt"; then
    echo "FAIL: peer-mode top-$TOP_K differs from local-mode top-$TOP_K"
    echo ""
    echo "Diff:"
    cat "$TMPDIR/diff.txt"
    echo ""
    echo "Local coordinator log:"
    cat "$TMPDIR/local/coord.log"
    echo ""
    echo "Peer coordinator log:"
    cat "$TMPDIR/peer/coord.log"
    exit 1
fi

if ! grep -q "peer-exchange server on" "$TMPDIR/peer/w1.log"; then
    echo "FAIL: worker-1 did not start a peer-exchange server"
    cat "$TMPDIR/peer/w1.log"
    exit 1
fi

lines=$(wc -l < "$TMPDIR/local/ranked.txt")
echo "PASS: local and peer shuffles produced the same $lines-entry top-K"
echo ""
echo "Peer-exchange test passed."
