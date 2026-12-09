#!/bin/bash
ROOT=$(cd "$(dirname "$0")" && pwd)
DEMO=$ROOT/demo
TRACKER_PORT=9000
TRACKER_IP=127.0.0.1
INTERVAL=900
SMALL_KB=100
LARGE_MB=20
PIDS=()

cleanup() {
    trap - EXIT INT TERM
    kill "${PIDS[@]}" 2>/dev/null
    wait 2>/dev/null
}
trap cleanup EXIT INT TERM

[ -x "$ROOT/tracker" ] && [ -x "$ROOT/peer1/peer" ] || { echo "run make first" >&2; exit 1; }
rm -rf "$DEMO"
mkdir -p "$DEMO/tracker/torrents" || exit 1
printf '%s\n%s\n' "$TRACKER_PORT" torrents > "$DEMO/tracker/sconfig"

setup_peer() {
    local d=$DEMO/peer$1
    mkdir -p "$d/shared" || exit 1
    cp "$ROOT/peer1/peer" "$d/peer" || exit 1
    printf '%s\n%s\n%s\nauto_share=%s\nauto_download=%s\n%s\n' "$TRACKER_PORT" "$TRACKER_IP" "$2" "$3" "$4" "$INTERVAL" > "$d/clientThreadConfig.cfg"
    printf '%s\nshared\n' "$((TRACKER_PORT + $1))" > "$d/serverThreadConfig.cfg"
}

start_peer() {
    ( cd "$DEMO/peer$1" && exec ./peer < /dev/null > log.txt 2>&1 ) &
    PIDS[$1]=$!
    echo "Peer$1 started"
}

start_group() {
    for i in "$@"; do
        setup_peer "$i" "" false true
        start_peer "$i"
    done
}

setup_peer 1 "" true false
setup_peer 2 "" true false
head -c $((SMALL_KB * 1024)) /dev/urandom > "$DEMO/peer1/shared/small.bin" || exit 1
head -c $((LARGE_MB * 1024 * 1024)) /dev/urandom > "$DEMO/peer2/shared/large.bin" || exit 1

( cd "$DEMO/tracker" && exec "$ROOT/tracker" > log.txt 2>&1 ) &
PIDS[0]=$!
sleep 1
kill -0 "${PIDS[0]}" 2>/dev/null || { echo "tracker failed to start" >&2; exit 1; }
echo "t=0: tracker started"
start_peer 1
start_peer 2

sleep 30
echo "t=30: starting peers 3-8"
start_group 3 4 5 6 7 8

sleep 60
echo "t=90: starting peers 9-13"
start_group 9 10 11 12 13

sleep 30
for i in 1 2; do
    kill "${PIDS[$i]}" 2>/dev/null
    wait "${PIDS[$i]}" 2>/dev/null
    echo "Peer$i terminated"
done

wait
