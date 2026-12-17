#!/usr/bin/env bash
# tests/concurrency.sh - start 8 clients at the same moment and check that
# the server serves them all at once (no client blocks another): every
# client gets an id, and the 8 ids are all different.  Which client gets
# which id depends on arrival order, so the ids are not checked in order.
#
# Usage:   make && bash tests/concurrency.sh
set -u

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${PORT:-$((20000 + RANDOM % 20000))}
TEAM=7
TMP=$(mktemp -d)
mkdir -p "$TMP/server" "$TMP/worker"

(cd "$TMP/server" && exec "$ROOT/server" "$PORT" "$TEAM" > server.log 2>&1) &
SRV_PID=$!
sleep 0.5
(cd "$TMP/worker" && exec "$ROOT/worker" 127.0.0.1 "$PORT" 1 > worker.log 2>&1) &
WRK_PID=$!
sleep 0.5

pids=""
for i in $(seq 1 8); do
    "$ROOT/client" 127.0.0.1 "$PORT" submit "echo client-$i" 10 0 > "$TMP/client_$i.out" 2>&1 &
    pids="$pids $!"
done

# Wait for the 8 clients only (not for the server and worker).
all_ok=1
for pid in $pids; do
    wait "$pid" || { echo "client $pid failed"; all_ok=0; }
done

echo "== Client outputs =="
for i in $(seq 1 8); do
    echo "client $i: $(cat "$TMP/client_$i.out")"
    grep -q "^T$TEAM-[0-9][0-9]*$" "$TMP/client_$i.out" || { echo "MISSING ID for client $i"; all_ok=0; }
done
distinct=$(cat "$TMP"/client_*.out | sort -u | grep -c "^T$TEAM-")
[ "$distinct" -eq 8 ] || { echo "only $distinct different ids"; all_ok=0; }

kill -TERM "$SRV_PID" "$WRK_PID" 2>/dev/null
wait 2>/dev/null
rm -rf "$TMP"

if [ $all_ok -eq 1 ]; then echo "PASS: 8 concurrent clients, 8 different ids"; else echo "FAIL"; fi
[ $all_ok -eq 1 ]
