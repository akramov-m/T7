# OS Term Project — Job Runner (client / server / worker)

**Course:** SOC 3010 Operating Systems, Inha University in Tashkent, Fall 2026
**Project:** Term Project (Details 1 & Details 2)
**Team:** 7  |  **Leader:** U2410301 Akramov Muhammadqodir  |  **Repo:** [https://github.com/akramov-m/T7](https://github.com/akramov-m/T7)

A small job runner: clients submit shell commands, a server queues and
schedules them, and workers on other machines execute them. The server
journals every state change so that **no accepted job is ever lost**, even
after `kill -9` and restart.

---

## 1. Design (one diagram)

```
+----------------+      TCP      +------------------+      TCP      +----------------+
|   CLIENT       | <===========> |    SERVER        | <===========> |    WORKER      |
|  (client.c)    |   submit      |  (server.c)      |    JOB        |  (worker.c)    |
|                |   status      |                  |    REPORT     |  (fork/exec)   |
|                |   cancel      |  job table +     |               |  /bin/sh -c    |
|                |   fetch       |  scheduler       |               |  pipe capture  |
+----------------+               |  jobs.log        |               |  timeout kill  |
                                 |  (append-only,   |               +----------------+
                                 |   fsync'd)       |
                                 +------------------+
                                           |
                                   +-------v-------+
                                   |   out/        |
                                   |  <id>.txt     |  per-job output files
                                   +---------------+
```

### Machines
- **Server** runs on one machine (listens on a TCP port).
- **Worker** runs on a *different* machine (connects to the server).
- **Client** can run on any machine (connects to the server).
- Server + worker on the same laptop = zero for the whole project (fair rule).

### Components (owner = person questioned at the fair)

| Component | Owner | Files |
|-----------|-------|-------|
| Protocol & client | U2410263 Usubjanov Avazbek | `src/client.c`, `src/protocol.[ch]` |
| Scheduler & policy | U2410301 Akramov Muhammadqodir | `src/server.c`, `src/job.c`, `src/job.h` |
| Worker & limits | U2410262 Javoxir Usmonov | `src/worker.c` |
| Durability & recovery | U2410270 Xamroboyev Firdavs | `src/server.c`, `src/journal.h` |
| Operations & report | U2410283 Xolmatjonov Abdug'ani | `Makefile`, `README.md` |
| Testing & load (team of 6) | U2410271 Sardorbek Xamroqulov | `tests/` |

The team leader is a role, not a component; the leader still owns one
component like everyone else.

---

## 2. The protocol

One line per message, terminated by `\n`.  The one exception is the answer
to `FETCH`: it carries a length prefix followed by raw bytes.

### Client → Server

| Message | Meaning | Answer |
|---------|---------|--------|
| `SUBMIT <cmd> <timeout> <priority>\n` | Submit a shell command | `ID <id>\n` or `ERR <msg>\n` |
| `STATUS <id>\n` | Ask for a job's state | `STATE <id> <state> [<code>]\n` or `ERR <msg>\n` |
| `CANCEL <id>\n` | Cancel a queued/running job | `OK\n` or `ERR <msg>\n` |
| `FETCH <id>\n` | Fetch a finished job's output | `FETCH_OK <len>\n` + `<len>` bytes, or `ERR <msg>\n` |

`<cmd>` may contain spaces; the last two tokens are always `<timeout>` and
`<priority>` (whole numbers; `<timeout>` ≥ 0 seconds, 0 = no limit;
`<priority>` 0–9).  `<id>` is `T<team>-<n>` (e.g. `T7-7`).

`CANCEL` of a QUEUED job: it becomes CANCELLED and never runs.  `CANCEL` of a
RUNNING job: the server journals CANCELLED, answers `OK`, and sends
`CANCEL <id>` to the worker running it, which kills the job's whole process
group.  `FETCH` works for DONE jobs; a job that printed nothing gives
`FETCH_OK 0`.

The client prints the course-required command output: `submit` prints the id
alone; `status` prints `<id> <state>`; `cancel` prints `<id> CANCELLED` or
`<id> ALREADY FINISHED`; and `fetch` writes the output bytes without a header
or added newline.  Displayed timeout and signal states are `KILLED TIMEOUT`
and `KILLED SIGNAL <n>`.  A fetch before completion prints `<id> NOT FINISHED`
on standard error.  An unknown id prints `<id> UNKNOWN` and exits 2;
`ALREADY FINISHED` and `NOT FINISHED` exit 1.

### Worker → Server (first message)

| Message | Meaning | Answer |
|---------|---------|--------|
| `HELLO <K>\n` | Announce concurrency (max K jobs at once) | `OK\n` |

### Server → Worker

| Message | Meaning |
|---------|---------|
| `JOB <id> <timeout> <priority> <cmd>\n` | Execute this job |

### Worker → Server (after each job)

| Message | Meaning |
|---------|---------|
| `REPORT <id> <state> <code> <outlen>\n` + `<outlen>` bytes | Job finished: `state` ∈ {DONE, KILLED_TIMEOUT, CANCELLED, KILLED_SIGNAL}; `code` is exit status or signal number |

### Server → Worker (cancel)

| Message | Meaning |
|---------|---------|
| `CANCEL <id>\n` | Kill this running job |

---

## 3. Job states

```
SUBMITTED -> QUEUED -> RUNNING -> {DONE | KILLED_TIMEOUT | CANCELLED | KILLED_SIGNAL n}
```

- **QUEUED**: accepted, waiting for a free worker slot.
- **RUNNING**: a worker is executing it (`/bin/sh -c <cmd>`).
- **DONE**: exited with code 0 (or other exit code).
- **KILLED_TIMEOUT**: exceeded its timeout; the whole process group was killed.
- **CANCELLED**: cancelled by a client request.
- **KILLED_SIGNAL n**: terminated by signal `n` (not timeout, not cancel).

---

## 4. The policy and a trace that proves it

**Policy: FIFO** (oldest QUEUED job first) — the minimum required policy.

When a worker reports a free slot, the scheduler picks the oldest QUEUED job
(by submission time) and sends it `JOB ...`.  Shortest-job-first and
priority-with-aging are options named in the report but not implemented here.

### Trace from a real two-machine run

Captured on two Ubuntu 24.04 VMs running on one laptop, which Details 2
accepts: server VM `192.168.77.2`, worker VM `192.168.77.3`.  The client ran
on the server VM.  Both machines built the project with `make`.

```
$ ./server 5000 7
# on worker VM
$ ./worker 192.168.77.2 5000 1
# on server VM
$ ./client 192.168.77.2 5000 submit "sleep 2; echo first" 10 0
T7-1
$ ./client 192.168.77.2 5000 submit "sleep 1; echo second" 10 0
T7-2
$ ./client 192.168.77.2 5000 status T7-2
T7-2 QUEUED
$ ./client 192.168.77.2 5000 status T7-1
T7-1 RUNNING
# 2.3 seconds later
$ ./client 192.168.77.2 5000 status T7-1
T7-1 DONE 0
$ ./client 192.168.77.2 5000 status T7-2
T7-2 RUNNING
# 1.2 seconds later
$ ./client 192.168.77.2 5000 status T7-2
T7-2 DONE 0
$ ./client 192.168.77.2 5000 fetch T7-1
first
$ ./client 192.168.77.2 5000 fetch T7-2
second
```

Job `T7-1` (submitted first, sleeping 2s) runs first while `T7-2`
waits QUEUED.  Only after `T7-1` finishes does `T7-2` start — proving
FIFO ordering: the oldest QUEUED job is always dispatched next.

---

## 5. Part 2: the journal

`jobs.log` is an append-only text file in the server's working directory.
Every state change is written (and `fsync`'d) **before** the server answers
the client.  On restart, the server replays `jobs.log` from the top and
rebuilds the table.

### Line formats

| Line | Meaning |
|------|---------|
| `SUBMIT <id> <timeout> <priority> <cmd>` | Job admitted to the table |
| `STATE <id> <state> <code>` | Job changed state (`code` = exit status for DONE, signal number for KILLED_SIGNAL, `-1` otherwise) |

### Restart behavior

| Job state at crash | After restart |
|--------------------|---------------|
| DONE (finished) | Keeps its final state; `fetch` still returns its output (stored in `out/<id>.txt`) |
| QUEUED | Stays QUEUED; runs when a worker slot is free |
| RUNNING | Returns to QUEUED and runs **again from the start** |
| CANCELLED / KILLED_* | Stays in its final state |

The RUNNING → QUEUED change is itself journaled (`STATE <id> QUEUED -1`)
when the server starts, and the queued jobs are dispatched as soon as a
worker connects.

Ids never repeat: `next_id_num` is rebuilt from the journal, so new ids
continue after the highest one ever issued.

**Output files.** When a worker reports a finished job, the server writes
`out/<id>.txt.tmp`, fsyncs it, renames it to `out/<id>.txt`, and only then
journals the final state.  So after any crash, a DONE line in `jobs.log`
always has its complete output file.

**A worker that leaves.** If a worker disconnects (crash, network, `kill -9`)
while it runs jobs, those jobs go back to QUEUED (journaled) and run again
on the next free worker.  A worker stopped with SIGTERM kills its jobs and
reports them as `KILLED_SIGNAL 9`, which is their final state.  A worker that
loses the server kills its running jobs and exits; start it again after
restarting the server.

### `journal.h` (given, unchanged)

`src/journal.h` is the provided header from eClass, copied unchanged into
`src/`.  It exposes `journal_open`, `journal_append`, `journal_read_open`,
`journal_next`, `journal_read_close`.  `journal_append` fsyncs after every
line; a torn last line (no `\n`, left by a server that died mid-write) is
truncated on the next open.

### A command that must not run twice

**`echo paid >> ledger.txt`** — if the server crashes after the command
appends the line but before its result is safely recorded, recovery may run
the job again from the start.  The retry appends a second `paid` line, so a
job that charges or records a payment this way must be made idempotent by its
caller.

---

## 6. One real failure

> Something went wrong, with your own log lines, how you found the cause,
> and what you changed.

**Failure:** An earlier worker build failed when started in a fresh working
folder without `out/`. The server recorded `KILLED_SIGNAL -1`, and no output
could be fetched.

**Reproduction and journal lines:**
```
$ ./client 127.0.0.1 5202 submit "echo old worker output" 10 0
T7-1
$ ./client 127.0.0.1 5202 status T7-1
T7-1 KILLED SIGNAL -1
$ ./client 127.0.0.1 5202 fetch T7-1
T7-1 NOT FINISHED                    # printed on stderr

SUBMIT T7-1 10 0 echo old worker output
STATE T7-1 QUEUED -1
STATE T7-1 RUNNING -1
STATE T7-1 KILLED_SIGNAL -1
```

**Cause:** The old worker tried to create `out/T7-1.txt` in its own working
folder but did not create the `out/` directory first.  Running the worker
from a separate empty folder reproduced the failure.

**Fix and retest:** The worker now creates `out/` at startup with
`mkdir(OUTPUT_DIR, 0755)`.  The server stores the output bytes from `REPORT`
in its own `out/<id>.txt` before journaling DONE.  Repeating the job with
the current build in another fresh worker folder returned `T7-1 DONE 0`,
and `fetch` returned `fixed worker output`.

---

## 7. Who owns what

| Component | Owner | Declared in | Matches report? |
|-----------|-------|-------------|-----------------|
| Protocol & client | U2410263 Usubjanov Avazbek | this README | yes |
| Scheduler & policy | U2410301 Akramov Muhammadqodir | this README | yes |
| Worker & limits | U2410262 Javoxir Usmonov | this README | yes |
| Durability & recovery | U2410270 Xamroboyev Firdavs | this README | yes |
| Operations & report | U2410283 Xolmatjonov Abdug'ani | this README | yes |
| Testing & load | U2410271 Sardorbek Xamroqulov | this README | yes |

Team leader: U2410301 Akramov Muhammadqodir — still owns one of the components above.

---

## 8. Build and run

### Build

```
make
```

Builds `server`, `worker`, `client` in the project root.  Requires `gcc`
and `make` (build-essential).  `src/journal.h` must be the given file,
unchanged.

### Start the server (on machine A)

```
./server 5000 7
```

Arguments: `<port> [team_number]` (default team 7).  Job ids start with
`T<team>-`.  The server prints one line per job event (submit, dispatch,
report, cancel, recovery); keep them with `./server 5000 7 | tee server.log`.

### Start the worker (on machine B)

```
./worker <server-ip> 5000 1
```

Arguments: `<server_ip> <port> [K]`.  `K` = max concurrent jobs (default 1).
The worker creates its own `out/` folder and prints one line per job on
stderr (`./worker <server-ip> 5000 1 2> worker.log` keeps them).

### Submit a job (from any machine)

```
./client <server-ip> 5000 submit "sort big.txt" 30 0
T7-1
./client <server-ip> 5000 status T7-1
T7-1 DONE 0
./client <server-ip> 5000 fetch T7-1
<output bytes>
```

### Clean shutdown

```
kill -TERM <server-pid>
kill -TERM <worker-pid>
```

Both exit within 2 seconds.

---

## 9. Tests

```
make test                  # runs both scripts below
bash tests/run_tests.sh    # full self-check and 8-client concurrency check
```

`tests/run_tests.sh` runs both test scripts. `tests/run_rows.sh` starts the server and the worker in two separate
temporary folders (as if on two machines) and checks: submit → status →
fetch; pipes, stderr, empty and large output; exit codes, signals and
timeouts (also for a job that closes its stdout, and for its whole process
group); error answers; cancel of QUEUED, RUNNING and finished jobs (the
process really dies); FIFO order; 8 clients at once and a silent client;
no zombies and no leaked fds; K=2; worker SIGTERM and `kill -9`; server
`kill -9` mid-job and restart (DONE output still fetchable, RUNNING → QUEUED
and runs again, ids continue, torn journal line); server SIGTERM.  These are
our own checks, not the course's grading rows.

`tests/concurrency.sh` launches 8 clients simultaneously and checks that all
get an id and the 8 ids are different (the order depends on arrival).

---

## 10. Upload checklist (Details 2 §8)

1. One upload per team on eClass by **Friday 18 December 2026, 23:59**:
   repository URL, ZIP of the same commit, and `report.pdf`.
2. `make` in the root builds `server`, `worker`, `client` on a fresh Ubuntu.
3. `src/journal.h` is the given file, unchanged.
4. `README.md` names team number, team leader, owner of every component.
5. Rows 1–13 pass on your own machine, commands exactly as written.
6. `jobs.log` and `out/` are in `.gitignore` (not in the repository).
7. `report.pdf` is in the root, four pages or fewer, with the six headings
   of Details 2 §5.
8. Server and worker have run on two machines at least once before the fair.

---

## 11. The fair

**Online, Monday 21 – Friday 25 December 2026.**  One 10-minute slot per
team.  Book Monday 14–18 December via eClass.

- Every member: in the call, own name, **camera on** (absent = zero).
- Demo (1–2 minutes): submit a job, show status + output across two
  machines; then `kill -9` the server mid-job, restart, show nothing lost.
- Questions at the code, on shared screen, to the component owners.
- Have machines running in the call and the uploaded commit checked out
  and built before your slot (`git log -1` shows it).
