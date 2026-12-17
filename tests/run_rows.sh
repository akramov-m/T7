#!/usr/bin/env bash
# tests/run_rows.sh - self-check of the whole job runner on one machine.
#
# The server and the worker run in two separate temporary folders, as if
# they were on two machines (the worker folder starts without out/).
# Every check prints PASS or FAIL; the script exits 0 only if all pass.
#
# Usage:   make && bash tests/run_rows.sh          (takes about a minute)
#
# These are our own checks of what README.md promises.  They are not the
# course's grading rows; run those too, with the commands exactly as written.
set -u

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${PORT:-$((20000 + RANDOM % 20000))}
TEAM=7
TMP=$(mktemp -d)
SRV_DIR=$TMP/server
WRK_DIR=$TMP/worker
mkdir -p "$SRV_DIR" "$WRK_DIR"
SRV=""
WRK=""
pass=0
fail=0

for b in server worker client; do
    [ -x "$ROOT/$b" ] || { echo "missing ./$b - run make first"; exit 1; }
done

cleanup() {
    [ -n "$WRK" ] && kill -9 "$WRK" 2>/dev/null
    [ -n "$SRV" ] && kill -9 "$SRV" 2>/dev/null
    pkill -f "^sleep 3[0-9]\.[0-9]" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$TMP"
}
trap cleanup EXIT

# --- helpers -------------------------------------------------------------

C()     { "$ROOT/client" 127.0.0.1 "$PORT" "$@" 2>&1; }          # full output
first() { C "$@" | head -n 1; }                                   # first line only

ok()  { echo "PASS: $1"; pass=$((pass + 1)); }
bad() { echo "FAIL: $1"; [ $# -gt 1 ] && echo "      $2"; fail=$((fail + 1)); }

# expect <description> <expected> <actual>
expect() {
    if [ "$3" = "$2" ]; then ok "$1"; else bad "$1" "expected '$2', got '$3'"; fi
}

# wait_status <id> <expected status line> <seconds>: poll until it matches.
wait_status() {
    local i=0 got
    while [ $i -lt $(( $3 * 10 )) ]; do
        got=$(first status "$1")
        [ "$got" = "$2" ] && { echo "$got"; return 0; }
        sleep 0.1; i=$((i + 1))
    done
    echo "$got"; return 1
}

# id_of <client output>: the client prints the job id alone
id_of() { echo "$1" | head -n 1; }

# alive <pid>: running and not a zombie?
alive() { [ -n "$1" ] && ps -o stat= -p "$1" 2>/dev/null | grep -qv '^Z'; }

start_server() {
    (cd "$SRV_DIR" && exec "$ROOT/server" "$PORT" "$TEAM" >>"$SRV_DIR/server.log" 2>&1) &
    SRV=$!
    local i=0
    until first status T0-0 | grep -q 'UNKNOWN'; do
        sleep 0.1; i=$((i + 1)); [ $i -gt 50 ] && { echo "server did not start"; exit 1; }
    done
}

start_worker() {   # start_worker <K>
    local before
    before=$(grep -c "worker: connected" "$WRK_DIR/worker.log" 2>/dev/null)
    (cd "$WRK_DIR" && exec "$ROOT/worker" 127.0.0.1 "$PORT" "$1" >>"$WRK_DIR/worker.log" 2>&1) &
    WRK=$!
    local i=0
    until [ "$(grep -c "worker: connected" "$WRK_DIR/worker.log" 2>/dev/null)" -gt "${before:-0}" ]; do
        sleep 0.1; i=$((i + 1)); [ $i -gt 50 ] && { echo "worker did not connect"; exit 1; }
    done
}

# exits_within <pid> <seconds>: did the process exit in time?
exits_within() {
    local i=0
    while alive "$1"; do
        sleep 0.1; i=$((i + 1)); [ $i -ge $(( $2 * 10 )) ] && return 1
    done
    return 0
}

no_process() { ! pgrep -f "^$1" >/dev/null; }    # no process whose command starts with $1

echo "== job runner self-check (port $PORT, server in $SRV_DIR, worker in $WRK_DIR)"
start_server
start_worker 1

# --- 1. submit / status / fetch ----------------------------------------------
echo "-- submit, status, fetch"
out=$(C submit "echo hello" 10 0)
expect "submit answers ID T7-1" "T7-1" "$(echo "$out" | head -n 1)"
got=$(wait_status T7-1 "T7-1 DONE 0" 5)
expect "status reaches DONE 0" "T7-1 DONE 0" "$got"
expect "fetch returns the output (worker made its own out/)" "hello" "$(C fetch T7-1)"
[ -d "$WRK_DIR/out" ] && ok "worker created out/ in its own folder" || bad "worker created out/"

id=$(id_of "$(C submit 'echo "a  b" | tr a-z A-Z; echo err >&2' 10 0)")
wait_status "$id" "$id DONE 0" 5 >/dev/null
expect "pipes, quotes and stderr are captured" "A  B
err" "$(C fetch "$id")"

id=$(id_of "$(C submit "true" 10 0)")
wait_status "$id" "$id DONE 0" 5 >/dev/null
expect "fetch of a job with no output answers (empty)" "" "$(C fetch "$id")"

id=$(id_of "$(C submit "head -c 300000 /dev/zero | tr '\\0' x" 10 0)")
wait_status "$id" "$id DONE 0" 5 >/dev/null
expect "300 KB of output arrives complete" "300000" "$(C fetch "$id" | tr -d '\n' | wc -c | tr -d ' ')"

# --- 2. exit codes, signals, timeouts -----------------------------------------
echo "-- exit codes, signals, timeouts"
id=$(id_of "$(C submit "echo bad; exit 3" 10 0)")
expect "exit code 3 -> DONE 3" "$id DONE 3" "$(wait_status "$id" "$id DONE 3" 5)"

id=$(id_of "$(C submit 'kill -SEGV $$' 10 0)")
expect "killed by SIGSEGV -> KILLED_SIGNAL 11" "$id KILLED SIGNAL 11" \
       "$(wait_status "$id" "$id KILLED SIGNAL 11" 5)"

id=$(id_of "$(C submit "sleep 30.1" 1 0)")
expect "timeout 1s -> KILLED_TIMEOUT" "$id KILLED TIMEOUT" \
       "$(wait_status "$id" "$id KILLED TIMEOUT" 4)"
no_process "sleep 30.1" && ok "timed-out job process is gone" || bad "timed-out job process is gone"

id=$(id_of "$(C submit 'exec >/dev/null 2>&1; sleep 30.2' 1 0)")
expect "timeout works when the job closed its stdout" "$id KILLED TIMEOUT" \
       "$(wait_status "$id" "$id KILLED TIMEOUT" 4)"

id=$(id_of "$(C submit 'sleep 30.3 & sleep 30.4' 1 0)")
wait_status "$id" "$id KILLED TIMEOUT" 4 >/dev/null
sleep 0.3
no_process "sleep 30.3" && no_process "sleep 30.4" \
    && ok "timeout kills the whole process group" || bad "timeout kills the whole process group"

id=$(id_of "$(C submit 'ls /proc/self/fd | tr "\n" " "' 10 0)")
wait_status "$id" "$id DONE 0" 5 >/dev/null
expect "a job sees no worker fds (ls itself shows 0 1 2 + its dir 3)" "0 1 2 3 " "$(C fetch "$id")"

# --- 3. errors -----------------------------------------------------------------
echo "-- errors"
expect "status of unknown id -> UNKNOWN" "T7-999 UNKNOWN" "$(first status T7-999)"
expect "fetch of unknown id -> UNKNOWN" "T7-999 UNKNOWN" "$(first fetch T7-999)"
expect "non-numeric timeout -> ERR" \
       "ERR invalid SUBMIT (use: SUBMIT <cmd> <timeout> <priority>)" "$(first submit "echo x" abc 0)"
expect "priority 11 -> ERR" \
       "ERR invalid SUBMIT (use: SUBMIT <cmd> <timeout> <priority>)" "$(first submit "echo x" 10 11)"
id=$(id_of "$(C submit "sleep 2" 10 0)")
expect "fetch before the job is done -> NOT FINISHED" "$id NOT FINISHED" "$(first fetch "$id")"
wait_status "$id" "$id DONE 0" 5 >/dev/null

# --- 4. cancel ------------------------------------------------------------------
echo "-- cancel"
MARK=$TMP/cancel_marker
id=$(id_of "$(C submit "sleep 30.5; touch $MARK" 60 0)")
wait_status "$id" "$id RUNNING" 5 >/dev/null
expect "cancel a RUNNING job -> CANCELLED" "$id CANCELLED" "$(first cancel "$id")"
expect "status right after cancel is CANCELLED" "$id CANCELLED" "$(first status "$id")"
sleep 0.5
no_process "sleep 30.5" && ok "the cancelled job's process was killed on the worker" \
                        || bad "the cancelled job's process was killed on the worker"
running=$id

id_a=$(id_of "$(C submit "sleep 1.5" 10 0)")
id_b=$(id_of "$(C submit "touch $MARK.queued" 10 0)")
expect "cancel a QUEUED job -> CANCELLED" "$id_b CANCELLED" "$(first cancel "$id_b")"
wait_status "$id_a" "$id_a DONE 0" 5 >/dev/null
sleep 0.5
expect "cancelled QUEUED job never runs" "$id_b CANCELLED" "$(first status "$id_b")"
[ ! -e "$MARK.queued" ] && [ ! -e "$MARK" ] && ok "no cancelled job wrote its file" \
                                            || bad "no cancelled job wrote its file"
expect "cancelled RUNNING job stays CANCELLED" "$running CANCELLED" "$(first status "$running")"
expect "cancel a finished job -> ALREADY FINISHED" "$id_a ALREADY FINISHED" "$(first cancel "$id_a")"

# --- 5. FIFO --------------------------------------------------------------------
echo "-- FIFO policy (K=1)"
ORDER=$TMP/order
C submit "sleep 1; echo A >> $ORDER" 10 0 >/dev/null
C submit "echo B >> $ORDER" 10 9 >/dev/null
C submit "echo C >> $ORDER" 10 5 >/dev/null
last=$(id_of "$(C submit "echo D >> $ORDER" 10 0)")
wait_status "$last" "$last DONE 0" 8 >/dev/null
expect "jobs run oldest first, priority ignored" "A B C D" "$(tr '\n' ' ' < "$ORDER" | sed 's/ $//')"

# --- 6. many clients at once ------------------------------------------------------
echo "-- 8 clients at once"
pids=""
for i in 1 2 3 4 5 6 7 8; do C submit "echo client-$i" 10 0 > "$TMP/c$i" & pids="$pids $!"; done
for p in $pids; do wait "$p"; done
ids=$(cat "$TMP"/c? | grep -c '^T7-')
uniq_ids=$(cat "$TMP"/c? | sort -u | grep -c '^T7-')
expect "8 clients at once all get an id" "8" "$ids"
expect "and the 8 ids are all different" "8" "$uniq_ids"
exec 3<>/dev/tcp/127.0.0.1/"$PORT"            # a client that connects and says nothing
expect "a silent client does not block others" "T7-999 UNKNOWN" "$(first status T7-999)"
exec 3>&-
sleep 1.5
zombies=$(ps -o stat= --ppid "$WRK" | grep -c '^Z')
expect "no zombie processes under the worker" "0" "$zombies"

# --- 7. K=2 runs two jobs at the same time ----------------------------------------
echo "-- worker with K=2"
kill -TERM "$WRK"; exits_within "$WRK" 2 || bad "worker exit before K=2 test"
start_worker 2
t0=$(date +%s%N)
j1=$(id_of "$(C submit "sleep 1.5" 10 0)")
j2=$(id_of "$(C submit "sleep 1.5" 10 0)")
wait_status "$j1" "$j1 DONE 0" 5 >/dev/null
wait_status "$j2" "$j2 DONE 0" 5 >/dev/null
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
[ "$ms" -lt 2800 ] && ok "two 1.5 s jobs finish together with K=2 (${ms} ms)" \
                   || bad "two 1.5 s jobs finish together with K=2" "took ${ms} ms"

# --- 8. worker leaves -------------------------------------------------------------
echo "-- worker crash and worker SIGTERM"
kill -TERM "$WRK"; exits_within "$WRK" 2
start_worker 1
id=$(id_of "$(C submit "sleep 30.6" 60 0)")
wait_status "$id" "$id RUNNING" 5 >/dev/null
t0=$(date +%s%N)
kill -TERM "$WRK"
exits_within "$WRK" 2 && ok "worker exits within 2 s on SIGTERM while a job runs ($(( ($(date +%s%N) - t0) / 1000000 )) ms)" \
                      || bad "worker exits within 2 s on SIGTERM"
no_process "sleep 30.6" && ok "worker SIGTERM kills its running job" || bad "worker SIGTERM kills its running job"
grep -q "$id finished: KILLED_SIGNAL 9" "$WRK_DIR/worker.log" \
    && ok "worker reported the job as KILLED_SIGNAL 9" || bad "worker reported the job as KILLED_SIGNAL 9"
expect "the server records it as KILLED_SIGNAL 9" "$id KILLED SIGNAL 9" \
       "$(wait_status "$id" "$id KILLED SIGNAL 9" 3)"

start_worker 1
id=$(id_of "$(C submit "sleep 1; echo survived" 10 0)")
wait_status "$id" "$id RUNNING" 5 >/dev/null
{ kill -9 "$WRK"; wait "$WRK"; } 2>/dev/null
expect "a worker killed with -9: its job goes back to QUEUED" "$id QUEUED" "$(wait_status "$id" "$id QUEUED" 3)"
start_worker 1
expect "a new worker runs it again" "$id DONE 0" "$(wait_status "$id" "$id DONE 0" 6)"
expect "and its output is right" "survived" "$(C fetch "$id")"

t0=$(date +%s%N)
kill -TERM "$WRK"
exits_within "$WRK" 2 && ok "idle worker exits within 2 s on SIGTERM ($(( ($(date +%s%N) - t0) / 1000000 )) ms)" \
                      || bad "idle worker exits within 2 s on SIGTERM"

# --- 9. server kill -9 and restart (Part 2) -----------------------------------------
echo "-- kill -9 the server mid-job, restart, nothing lost"
start_worker 1
done_id=$(id_of "$(C submit "echo finished-before-crash" 10 0)")
wait_status "$done_id" "$done_id DONE 0" 5 >/dev/null
run_id=$(id_of "$(C submit "sleep 1.5; echo ran-again" 30 0)")
wait_status "$run_id" "$run_id RUNNING" 5 >/dev/null
q_id=$(id_of "$(C submit "echo was-queued" 30 0)")
canc_id=$(id_of "$(C submit "echo never" 30 0)")
first cancel "$canc_id" >/dev/null
last_num=${canc_id#T7-}

kill -9 "$SRV"; wait "$SRV" 2>/dev/null; SRV=""
exits_within "$WRK" 2 && ok "worker notices the dead server and exits within 2 s" \
                      || bad "worker notices the dead server and exits within 2 s"
no_process "sleep 1.5" && ok "the job that was running is not left running on the worker" \
                       || bad "the job that was running is not left running on the worker"
printf 'STATE %s DO' "$done_id" >> "$SRV_DIR/jobs.log"     # a torn last line, as after a crash mid-write

start_server
expect "after restart: finished job is still DONE" "$done_id DONE 0" "$(first status "$done_id")"
expect "after restart: its output can still be fetched" "finished-before-crash" "$(C fetch "$done_id")"
expect "after restart: RUNNING job is back to QUEUED" "$run_id QUEUED" "$(first status "$run_id")"
expect "after restart: QUEUED job is still QUEUED" "$q_id QUEUED" "$(first status "$q_id")"
expect "after restart: CANCELLED job is still CANCELLED" "$canc_id CANCELLED" "$(first status "$canc_id")"
expect "after restart: new ids continue, never reused" "T7-$((last_num + 1))" "$(first submit "echo new" 10 0)"
grep -q "STATE $done_id DO$" "$SRV_DIR/jobs.log" && bad "torn journal line was cut off" \
                                                 || ok "torn journal line was cut off"

start_worker 1      # queued jobs start as soon as a worker connects
expect "re-queued job runs again from the start" "$run_id DONE 0" "$(wait_status "$run_id" "$run_id DONE 0" 8)"
expect "and gives its output" "ran-again" "$(C fetch "$run_id")"
expect "the queued job runs too" "$q_id DONE 0" "$(wait_status "$q_id" "$q_id DONE 0" 5)"

# --- 10. clean server shutdown ------------------------------------------------------
echo "-- server SIGTERM"
t0=$(date +%s%N)
kill -TERM "$SRV"
exits_within "$SRV" 2 && ok "server exits within 2 s on SIGTERM ($(( ($(date +%s%N) - t0) / 1000000 )) ms)" \
                      || bad "server exits within 2 s on SIGTERM"
SRV=""

echo
echo "Results: $pass passed, $fail failed"
if [ "$fail" -ne 0 ]; then
    echo "--- server.log (last 30 lines) ---"; tail -n 30 "$SRV_DIR/server.log"
    echo "--- worker.log (last 30 lines) ---"; tail -n 30 "$WRK_DIR/worker.log"
fi
[ "$fail" -eq 0 ]
