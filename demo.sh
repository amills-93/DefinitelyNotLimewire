#!/usr/bin/env bash
# run_demo.sh - starter script for the final demo
#
#   t = 0      start the tracker, peer1 (shares a small file) and peer2 (shares a large file)
#   t = 30 s   start peers 3-8: each does LIST, then GET for both files (download starts by itself)
#   t = 90 s   start peers 9-13 (same flow); stop peer1 and peer2
#   afterwards wait for every downloader to finish, check the files, stop everything
#
# Usage:  make && ./run_demo.sh
# Every value you might want to change is in the SETTINGS block below.
# (For a quick test you can override times, e.g.  T_FIRST=5 T_SECOND=15 ./run_demo.sh)

cd "$(dirname "$0")" || exit 1

# ------------------------------- SETTINGS -------------------------------
TRACKER_IP=${TRACKER_IP:-127.0.0.1}
TRACKER_PORT=${TRACKER_PORT:-9000}
BASE_PORT=${BASE_PORT:-7000}              # peer N listens on BASE_PORT + N
UPDATE_INTERVAL=${UPDATE_INTERVAL:-10}    # seconds between tracker updates/refreshes
SEGMENT_SIZE=${SEGMENT_SIZE:-65536}       # bytes per segment
THREADS=${THREADS:-4}                     # download threads per file

SMALL_FILE=${SMALL_FILE:-small_demo.bin}; SMALL_KB=${SMALL_KB:-200}
LARGE_FILE=${LARGE_FILE:-large_demo.bin}; LARGE_MB=${LARGE_MB:-10}
# Pause after each 1024-byte chunk a peer serves. It imitates a slow link;
# without it a file on localhost transfers in a fraction of a second.
CHUNK_DELAY_MS=${CHUNK_DELAY_MS:-20}

FIRST_BATCH=${FIRST_BATCH:-"3 4 5 6 7 8"}      # peers started at T_FIRST
SECOND_BATCH=${SECOND_BATCH:-"9 10 11 12 13"}  # peers started at T_SECOND
T_FIRST=${T_FIRST:-30}                         # seconds after start
T_SECOND=${T_SECOND:-90}
T_STOP_SEEDS=${T_STOP_SEEDS:-90}               # when peer1 and peer2 are stopped
MAX_WAIT=${MAX_WAIT:-300}                      # give up waiting for downloads after this many s
# -------------------------------------------------------------------------

DEMO=demo
declare -A PIDS
TRACKER_PID=""

say() { echo "[starter t=$(( $(date +%s) - T0 ))s] $*"; }

cleanup() {
    trap - EXIT INT TERM
    for n in "${!PIDS[@]}"; do kill "${PIDS[$n]}" 2>/dev/null; done
    [ -n "$TRACKER_PID" ] && kill "$TRACKER_PID" 2>/dev/null
    wait 2>/dev/null
}
trap cleanup EXIT INT TERM

wait_until() {   # sleep until N seconds after T0
    local now; now=$(( $(date +%s) - T0 ))
    [ "$1" -gt "$now" ] && sleep $(( $1 - now ))
}

# --------------------------- build + prepare ---------------------------
[ -x peer1/peer ] && [ -x tracker ] || make -f makefile || exit 1

rm -rf "$DEMO"; mkdir -p "$DEMO/logs" "$DEMO/files"
head -c $(( SMALL_KB * 1024 ))        /dev/urandom > "$DEMO/files/$SMALL_FILE"
head -c $(( LARGE_MB * 1024 * 1024 )) /dev/urandom > "$DEMO/files/$LARGE_FILE"

# Tracker: starts with an empty torrents folder (it also deletes old .track files)
mkdir -p "$DEMO/tracker/torrents"
cp tracker "$DEMO/tracker/tracker"
printf '%s\ntorrents\n%s\n' "$TRACKER_PORT" "$UPDATE_INTERVAL" > "$DEMO/tracker/sconfig"

# One folder per peer, each with its own two config files
for n in 1 2 $FIRST_BATCH $SECOND_BATCH; do
    d="$DEMO/peer$n"; mkdir -p "$d/shared"
    cp peer1/peer "$d/peer"
    auto_dl=true; [ "$n" -le 2 ] && auto_dl=false
    printf '%s\n%s\nsegment_size=%s\nthreads=%s\nauto_download=%s\n%s\n' \
        "$TRACKER_PORT" "$TRACKER_IP" "$SEGMENT_SIZE" "$THREADS" "$auto_dl" "$UPDATE_INTERVAL" \
        > "$d/clientThreadConfig.cfg"
    printf '%s\nauto_share=true\nchunk_delay_ms=%s\nshared\n' \
        "$(( BASE_PORT + n ))" "$CHUNK_DELAY_MS" > "$d/serverThreadConfig.cfg"
done
cp "$DEMO/files/$SMALL_FILE" "$DEMO/peer1/shared/"   # peer1 shares the small file
cp "$DEMO/files/$LARGE_FILE" "$DEMO/peer2/shared/"   # peer2 shares the large file

start_tracker() {
    ( cd "$DEMO/tracker" && exec ./tracker ) > >(tee -a "$DEMO/logs/tracker.log") 2>&1 &
    TRACKER_PID=$!
}
start_peer() {
    ( cd "$DEMO/peer$1" && exec ./peer < /dev/null ) > >(tee -a "$DEMO/logs/peer$1.log") 2>&1 &
    PIDS[$1]=$!
    say "started peer$1"
}
stop_peer() {
    [ -n "${PIDS[$1]:-}" ] && kill "${PIDS[$1]}" 2>/dev/null && wait "${PIDS[$1]}" 2>/dev/null
    unset "PIDS[$1]"
    say "stopped peer$1"
}

# ------------------------------ timeline ------------------------------
T0=$(date +%s)
say "starting tracker, peer1 (shares $SMALL_FILE) and peer2 (shares $LARGE_FILE)"
start_tracker; sleep 1
start_peer 1; start_peer 2

wait_until "$T_FIRST"
say "starting peers $FIRST_BATCH"
for n in $FIRST_BATCH; do start_peer "$n"; done

wait_until "$T_SECOND"
say "starting peers $SECOND_BATCH"
for n in $SECOND_BATCH; do start_peer "$n"; done

wait_until "$T_STOP_SEEDS"
say "stopping peer1 and peer2"
stop_peer 1; stop_peer 2

# ---------------- wait for all downloads, then check them ----------------
DOWNLOADERS="$FIRST_BATCH $SECOND_BATCH"
EXPECTED=$(( $(echo $DOWNLOADERS | wc -w) * 2 ))
while :; do
    DONE=$(cat "$DEMO"/logs/peer*.log 2>/dev/null | grep -c "download complete")
    [ "$DONE" -ge "$EXPECTED" ] && break
    [ $(( $(date +%s) - T0 )) -gt $(( T_SECOND + MAX_WAIT )) ] && { say "timeout waiting for downloads"; break; }
    sleep 2
done
say "$DONE of $EXPECTED downloads reported complete"

FAIL=0
for n in $DOWNLOADERS; do
    for f in "$SMALL_FILE" "$LARGE_FILE"; do
        if cmp -s "$DEMO/files/$f" "$DEMO/peer$n/shared/$f"; then :; else
            say "CHECK FAILED: peer$n has no correct copy of $f"; FAIL=1
        fi
    done
done
[ "$FAIL" -eq 0 ] && say "CHECK OK: every downloader peer has identical copies of both files"

say "stopping the remaining peers and the tracker"
for n in $DOWNLOADERS; do stop_peer "$n"; done
cleanup
say "demo finished (logs in $DEMO/logs/)"
exit $FAIL
