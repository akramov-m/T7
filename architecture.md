# OS Term Project — Job Runner (Architecture Decision Lock)

## Goal
Build a small job runner (client / server / worker) in C on Ubuntu Linux per
Inha University SOC 3010 Term Project Details 1 & 2. Server survives `kill -9`
and restart via an append-only journal (`jobs.log`) with fsync; no accepted job
is ever lost.

## Stack
- Language: C (POSIX.1-2008), compiler gcc, build via `make`
- Concurrency: pthreads — one thread per client connection; a single job-table
  mutex serialises all table mutations + journal writes
- IPC: TCP sockets (client→server, worker→server where worker connects in)
- Journal: plain text append-only `jobs.log` in server cwd; `out/` holds one
  output file per finished job
- Build glue: Makefile only; shell allowed for tests

## Components (owners for README/fair)
| Component | Delivers | File |
|---|---|---|
| Protocol & client | wire format, framing, parsing, client CLI | `src/protocol.[ch]`, `src/client.c` |
| Scheduler & policy | job queue, FIFO policy, dispatch decision | `src/server.c` |
| Worker & limits | fork/exec `/bin/sh -c`, pipe capture, timeout kill, no zombies | `src/worker.c` |
| Durability & recovery | job table, states, cancel, worker goodbye, journal replay | `src/server.c`, `src/journal.h` |
| Operations & report | Makefile, repository, README.md | `Makefile`, `README.md` |
| Testing & load | 8-client concurrency script, self-check for rows 1–13 | `tests/` |

## Job states
`SUBMITTED -> QUEUED -> RUNNING -> {DONE | KILLED_TIMEOUT | CANCELLED | KILLED_SIGNAL n}`

## Job record (in-memory table)
id (T<team>-<n>), command string, timeout (s), priority (0–9), state, exit
status / signal number, output file path (`out/<id>.txt`), timestamps, worker
address, worker pid.

## Wire protocol (one line per message, `\n` terminated; FETCH uses length prefix)
Client→Server:
- `SUBMIT <cmd> <timeout> <priority>\n` → `ID <id>\n` or `ERR <msg>\n`
- `STATUS <id>\n` → `STATE <id> <state> [<exit>|<sig>]\n` or `ERR <msg>\n`
- `CANCEL <id>\n` → `OK\n` or `ERR <msg>\n`
- `FETCH <id>\n` → `FETCH_OK <len>\n` + `<len>` bytes output, or `ERR <msg>\n`

Worker:
- `HELLO <K>\n` → `OK\n`
- Server→Worker: `JOB <id> <timeout> <priority> <cmd>\n`
- Worker→Server: `REPORT <id> <state> <exit|sig> <outlen>\n` + `<outlen>` bytes output

## Journal (`jobs.log`, append-only, fsync after every line)
- `SUBMIT <id> <timeout> <priority> <cmd>\n`
- `STATE <id> <state> <exit|sig>\n`
On startup: `journal_read_open` + `journal_next` replay each line through `apply`
only (no re-journaling); then jobs still RUNNING go back to QUEUED (journaled).
A half-written last line is skipped by `journal_next` and cut off by
`journal_open`. Output files are written tmp + fsync + rename before the final
state is journaled. `jobs.log` and `out/` are gitignored.

## Scheduling policy
FIFO (oldest QUEUED job first) when a worker slot frees. Policy is named in the
report; report includes a trace proving it.

## Signal handling
- Server SIGTERM: print line, close listening socket, exit within 2s
- Worker SIGTERM: kill running jobs, reap them, report `KILLED_SIGNAL 9`, exit within 2s
- Reaping: each job thread calls `waitpid(pid)` for its own child (zero zombies)
- Job timeout: the job thread checks the clock every 100 ms → kill whole process
  group → `KILLED_TIMEOUT`
- Cancel of a RUNNING job: server sends `CANCEL <id>` to its worker → kill group
- Worker disconnects: its RUNNING jobs go back to QUEUED

## Acceptance criteria (definition of done)
1. `make` in root builds `server`, `worker`, `client` on fresh Ubuntu
2. `src/journal.h` is the given file, unchanged
3. `README.md` names team number, team leader, owner of every component
4. Client submit → status → fetch output works end-to-end
5. `kill -9` server mid-job, restart, nothing lost (row 13 behavior): finished
   jobs keep output; RUNNING → QUEUED → re-run from start; QUEUED stays QUEUED;
   ids never reused
6. `jobs.log` and `out/` not in repository (`.gitignore`)
7. Inline documentation in every source file; overall `README.md` present
