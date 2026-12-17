/*
 * server.c - Job runner server.
 *
 * The server is one always-running process that:
 *   * listens for TCP connections from clients and workers
 *   * keeps the job table in memory, protected by a single mutex
 *   * journals every state change to jobs.log (append-only, fsync'd) before
 *     answering the client, so no accepted job is ever lost
 *   * replays jobs.log on startup to rebuild the table after a crash; a job
 *     that was RUNNING when the server died goes back to QUEUED and runs
 *     again from the start
 *   * schedules QUEUED jobs to workers with free slots (FIFO policy)
 *   * tells the worker to kill a RUNNING job when a client cancels it
 *   * puts the RUNNING jobs of a worker that disconnects back in the queue
 *   * serves at least 8 clients concurrently (one pthread per connection)
 *   * shuts down cleanly on SIGTERM
 *
 * Every job event is printed as one line on stdout ("[hh:mm:ss] server:
 * ..."), so a run can be saved with `./server 5000 7 | tee server.log`.
 *
 * Wire protocol (one \n-terminated line per message; FETCH answer is length-
 * prefixed).  See protocol.h for the full message grammar.
 *
 * Components owned: Scheduler & policy, Durability & recovery.
 */

#define _GNU_SOURCE                /* accept4() */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#include "job.h"
#include "protocol.h"
#include "journal.h"

/* Largest output a worker may send in one REPORT.  A bigger number means
 * the worker is broken, and the connection is dropped. */
#define MAX_REPORT_BYTES (64L * 1024 * 1024)

/* ------------------------------------------------------------------ */
/* Global state                                                       */
/* ------------------------------------------------------------------ */

/* The in-memory job table.  Jobs are appended in submission order, so a
 * lower index always means an older job. */
static job_t jobs[MAX_JOBS];
static int job_count = 0;          /* number of slots used in jobs[] */
static int next_id_num = 1;        /* next job id number (ids never reused) */

/* Connected workers. */
typedef struct {
    int fd;                        /* TCP socket to the worker */
    char addr[MAX_ADDR_LEN];       /* worker's ip address (for display) */
    int free_slots;                /* how many jobs this worker can still take */
    int active;                    /* 1 if this slot is in use */
    int conn_id;                   /* unique per connection (never reused) */
} worker_t;

static worker_t workers[MAX_WORKERS];
static int next_conn_id = 1;

/* Concurrency control: one mutex protects jobs[], workers[] and the
 * journal; the scheduler thread sleeps on sched_cond until there is both
 * a QUEUED job and a free worker slot. */
static pthread_mutex_t table_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  sched_cond  = PTHREAD_COND_INITIALIZER;

/* Journal (append-only, fsync'd after every line). */
static int journal_fd = -1;

/* Team number for job ids: ids look like "T<team_prefix>-<n>", e.g. T7-7. */
static char team_prefix[16] = TEAM_NUMBER;

/* Shutdown flag set by the SIGTERM handler. */
static volatile sig_atomic_t shutdown_flag = 0;

/* Listening socket (shut down by the SIGTERM handler to unblock accept). */
static int listen_fd = -1;

/* ------------------------------------------------------------------ */
/* Small helpers                                                      */
/* ------------------------------------------------------------------ */

/* log_line - print one "[hh:mm:ss] server: ..." line on stdout. */
static void log_line(const char *fmt, ...)
{
    char msg[1024];
    char ts[16];
    time_t now = time(NULL);
    struct tm tm;
    va_list ap;

    localtime_r(&now, &tm);
    strftime(ts, sizeof ts, "%H:%M:%S", &tm);
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    printf("[%s] server: %s\n", ts, msg);   /* one printf: lines never mix */
    fflush(stdout);
}

/* is_final - DONE, KILLED_TIMEOUT, CANCELLED and KILLED_SIGNAL never change. */
static int is_final(job_state_t st)
{
    return st == JOB_DONE || st == JOB_KILLED_TIMEOUT ||
           st == JOB_CANCELLED || st == JOB_KILLED_SIGNAL;
}

/* state_from_name - "DONE" -> JOB_DONE, etc.  Returns 0, or -1 if unknown. */
static int state_from_name(const char *name, job_state_t *out)
{
    static const job_state_t all[] = {
        JOB_SUBMITTED, JOB_QUEUED, JOB_RUNNING, JOB_DONE,
        JOB_KILLED_TIMEOUT, JOB_CANCELLED, JOB_KILLED_SIGNAL
    };
    for (size_t i = 0; i < sizeof all / sizeof all[0]; i++) {
        if (strcmp(name, job_state_name(all[i])) == 0) {
            *out = all[i];
            return 0;
        }
    }
    return -1;
}

/* output_path_for - the output file of a job is always out/<id>.txt. */
static void output_path_for(const char *id, char *out, size_t outsz)
{
    snprintf(out, outsz, "%s/%s.txt", OUTPUT_DIR, id);
}

/* block_sigterm - called by every thread except main, so SIGTERM is always
 * handled by the main thread (the one blocked in accept()). */
static void block_sigterm(void)
{
    sigset_t s;
    sigemptyset(&s);
    sigaddset(&s, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &s, NULL);
}

/* ------------------------------------------------------------------ */
/* Job table helpers                                                  */
/* ------------------------------------------------------------------ */

/*
 * find_job_by_id - locate a job by its id string.
 * Returns index into jobs[], or -1 if not found.
 * Caller must hold table_mutex.
 */
static int find_job_by_id(const char *id)
{
    for (int i = 0; i < job_count; i++)
        if (strcmp(jobs[i].id, id) == 0)
            return i;
    return -1;
}

/*
 * find_worker_by_conn - the connected worker with this connection id,
 * or NULL if it is gone.  Caller must hold table_mutex.
 */
static worker_t *find_worker_by_conn(int conn_id)
{
    if (conn_id <= 0)
        return NULL;
    for (int w = 0; w < MAX_WORKERS; w++)
        if (workers[w].active && workers[w].conn_id == conn_id)
            return &workers[w];
    return NULL;
}

/*
 * next_job_id - generate the next job id, e.g. "T7-7".
 * Ids are never reused, even after restart (next_id_num is rebuilt from
 * the journal on startup).
 * Caller must hold table_mutex.
 */
static void next_job_id(char *out, size_t outsz)
{
    snprintf(out, outsz, "T%s-%d", team_prefix, next_id_num++);
}

/*
 * journal_submit_line - write a SUBMIT journal line for a job.
 * Returns 0 on success, -1 on failure.
 */
static int journal_submit_line(const job_t *job)
{
    char line[JOURNAL_LINE];
    int n = snprintf(line, sizeof line, "SUBMIT %s %d %d %s",
                     job->id, job->timeout, job->priority, job->cmd);
    if (n < 0 || (size_t)n >= sizeof line)
        return -1;
    return journal_append(journal_fd, line);
}

/*
 * journal_state_line - write a STATE journal line for a job.
 * 'code' is exit_status for DONE, term_signal for KILLED_SIGNAL,
 * and -1 for QUEUED/RUNNING/KILLED_TIMEOUT/CANCELLED.
 * Returns 0 on success, -1 on failure.
 */
static int journal_state_line(const job_t *job, int code)
{
    char line[JOURNAL_LINE];
    const char *name = job_state_name(job->state);
    int n = snprintf(line, sizeof line, "STATE %s %s %d",
                     job->id, name, code);
    if (n < 0 || (size_t)n >= sizeof line)
        return -1;
    return journal_append(journal_fd, line);
}

/*
 * set_state - change a job's state and journal the change (fsync'd).
 * Every state change after startup goes through here, so the journal never
 * misses one.  Returns 0, or -1 if the journal line could not be written.
 * Caller must hold table_mutex.
 */
static int set_state(job_t *j, job_state_t st, int code)
{
    j->state = st;
    if (st == JOB_DONE)
        j->exit_status = code;
    if (st == JOB_KILLED_SIGNAL)
        j->term_signal = code;
    if (st != JOB_DONE && st != JOB_KILLED_SIGNAL)
        code = -1;
    if (is_final(st))
        j->finished_at = time(NULL);
    if (journal_state_line(j, code) != 0) {
        log_line("WARNING: could not write %s %s to jobs.log", j->id,
                 job_state_name(st));
        return -1;
    }
    return 0;
}

/*
 * add_job - insert a new job into the table (state SUBMITTED).
 * Returns index, or -1 if the table is full.
 * Caller must hold table_mutex.
 */
static int add_job(const char *id, const char *cmd, int timeout, int priority)
{
    if (job_count >= MAX_JOBS)
        return -1;

    job_t *j = &jobs[job_count];
    size_t idlen = strnlen(id, MAX_ID_LEN - 1);
    size_t cmdlen = strnlen(cmd, MAX_CMD - 1);
    memset(j, 0, sizeof(*j));
    memcpy(j->id, id, idlen);              /* memset left the '\0' after it */
    memcpy(j->cmd, cmd, cmdlen);
    j->timeout = timeout;
    j->priority = priority;
    j->state = JOB_SUBMITTED;
    j->exit_status = -1;
    j->term_signal = -1;
    j->worker_conn = 0;
    j->submitted_at = time(NULL);
    output_path_for(id, j->output_path, sizeof j->output_path);

    return job_count++;
}

/*
 * save_output - store a finished job's output in out/<id>.txt.
 * Written to a temporary file, fsync'd, then renamed into place, and only
 * then is the final state journaled.  So after any crash, a DONE line in
 * jobs.log always has its complete output file next to it.
 * Returns 0 on success, -1 on failure.
 */
static int save_output(const char *id, const char *data, long len)
{
    char path[MAX_OUTPUT_PATH];
    char tmp[MAX_OUTPUT_PATH + 8];
    long done = 0;

    output_path_for(id, path, sizeof path);
    snprintf(tmp, sizeof tmp, "%s.tmp", path);

    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return -1;
    while (done < len) {
        ssize_t w = write(fd, data + done, (size_t)(len - done));
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0) {
            close(fd);
            return -1;
        }
        done += w;
    }
    if (fsync(fd) != 0 || close(fd) != 0)
        return -1;
    if (rename(tmp, path) != 0)
        return -1;

    /* Make the rename itself durable too. */
    int dfd = open(OUTPUT_DIR, O_RDONLY | O_CLOEXEC);
    if (dfd >= 0) {
        fsync(dfd);
        close(dfd);
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* Journal replay (durability & recovery)                             */
/* ------------------------------------------------------------------ */

/*
 * apply_journal_line - apply one journal line to the in-memory table.
 * Line kinds:
 *   SUBMIT <id> <timeout> <priority> <cmd>
 *   STATE <id> <state> <code>
 * Replay only changes the table; it never writes to the journal.
 * Caller must hold table_mutex.
 */
static void apply_journal_line(const char *line)
{
    char id[MAX_ID_LEN];

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        int timeout, priority;

        if (sscanf(line, "SUBMIT %63s %d %d", id, &timeout, &priority) != 3)
            return;
        if (find_job_by_id(id) >= 0)
            return;                       /* already known: ignore */

        /* The command is everything after "SUBMIT <id> <timeout> <priority> ". */
        int idx = add_job(id, proto_skip_tokens(line, 4), timeout, priority);
        if (idx < 0)
            return;
        jobs[idx].state = JOB_QUEUED;

        /* Track the highest id number so ids are never reused. */
        int num = 0;
        const char *dash = strrchr(id, '-');
        if (dash && sscanf(dash + 1, "%d", &num) == 1 && num >= next_id_num)
            next_id_num = num + 1;

    } else if (strncmp(line, "STATE ", 6) == 0) {
        char state[32];
        int code;
        job_state_t st;

        if (sscanf(line, "STATE %63s %31s %d", id, state, &code) != 3)
            return;
        if (state_from_name(state, &st) != 0)
            return;
        int idx = find_job_by_id(id);
        if (idx < 0)
            return;
        job_t *j = &jobs[idx];
        j->state = st;
        if (st == JOB_DONE)
            j->exit_status = code;
        if (st == JOB_KILLED_SIGNAL)
            j->term_signal = code;
        if (is_final(st))
            j->finished_at = time(NULL);
    }
}

/*
 * replay_journal - read jobs.log from the top and rebuild the table.
 * Called once at server startup, before the journal is opened for writing.
 */
static void replay_journal(void)
{
    int fd = journal_read_open("jobs.log");
    if (fd < 0)
        return;  /* no journal yet: empty table */

    char line[JOURNAL_LINE];
    pthread_mutex_lock(&table_mutex);
    while (journal_next(fd, line, sizeof line) == 1)
        apply_journal_line(line);
    pthread_mutex_unlock(&table_mutex);
    journal_read_close(fd);
}

/*
 * recover_after_replay - finish crash recovery once the journal is open
 * for writing again.  No worker is connected yet, so a job that the
 * journal says is RUNNING was running when the server died: it goes back
 * to QUEUED (journaled) and will run again from the start.
 */
static void recover_after_replay(void)
{
    int finished = 0, queued = 0, requeued = 0;

    pthread_mutex_lock(&table_mutex);
    for (int i = 0; i < job_count; i++) {
        job_t *j = &jobs[i];
        if (j->state == JOB_RUNNING || j->state == JOB_SUBMITTED) {
            set_state(j, JOB_QUEUED, -1);
            log_line("%s was RUNNING when the server stopped -> QUEUED "
                     "(it will run again from the start)", j->id);
            requeued++;
        }
        if (j->state == JOB_QUEUED)
            queued++;
        else if (is_final(j->state))
            finished++;
    }
    if (job_count > 0)
        log_line("replayed jobs.log: %d jobs (%d finished, %d queued of which "
                 "%d were running); next id is T%s-%d", job_count, finished,
                 queued, requeued, team_prefix, next_id_num);
    pthread_mutex_unlock(&table_mutex);
}

/* ------------------------------------------------------------------ */
/* Scheduler (FIFO policy)                                            */
/* ------------------------------------------------------------------ */

/*
 * oldest_queued - FIFO: jobs[] is in submission order, so the first QUEUED
 * entry is the oldest QUEUED job.  Priority is stored but not used.
 * Returns its index, or -1.  Caller must hold table_mutex.
 */
static int oldest_queued(void)
{
    for (int i = 0; i < job_count; i++)
        if (jobs[i].state == JOB_QUEUED)
            return i;
    return -1;
}

/* has_free_slot - is any connected worker able to take one more job? */
static int has_free_slot(void)
{
    for (int w = 0; w < MAX_WORKERS; w++)
        if (workers[w].active && workers[w].free_slots > 0)
            return 1;
    return 0;
}

/*
 * scheduler_tick - dispatch QUEUED jobs to workers with free slots.
 * Policy: FIFO (oldest QUEUED job first).
 * Caller must hold table_mutex.
 */
static void scheduler_tick(void)
{
    for (int w = 0; w < MAX_WORKERS; w++) {
        worker_t *wrk = &workers[w];

        while (wrk->active && wrk->free_slots > 0) {
            int best = oldest_queued();
            if (best < 0)
                return;

            job_t *job = &jobs[best];
            char msg[MAX_CMD + 128];
            snprintf(msg, sizeof msg, "JOB %s %d %d %s",
                     job->id, job->timeout, job->priority, job->cmd);

            if (proto_write_line(wrk->fd, msg) != 0) {
                /* The worker is gone; its own thread notices the closed
                 * socket and cleans up.  Give no more jobs to it. */
                wrk->free_slots = 0;
                break;
            }

            job->worker_conn = wrk->conn_id;
            job->started_at = time(NULL);
            memcpy(job->worker_addr, wrk->addr, sizeof job->worker_addr);
            set_state(job, JOB_RUNNING, -1);
            wrk->free_slots--;
            log_line("%s -> RUNNING on worker %s (oldest QUEUED job, FIFO)",
                     job->id, wrk->addr);
        }
    }
}

/*
 * sched_thread - scheduler thread: sleeps on sched_cond until there is a
 * QUEUED job and a free worker slot, then dispatches.  Everything that can
 * create either (submit, a worker joining, a REPORT freeing a slot, a
 * worker leaving) broadcasts sched_cond.
 */
static void *sched_thread(void *arg)
{
    (void)arg;
    block_sigterm();

    /* Runs until the process exits (main returns after SIGTERM). */
    pthread_mutex_lock(&table_mutex);
    for (;;) {
        if (oldest_queued() >= 0 && has_free_slot())
            scheduler_tick();
        else
            pthread_cond_wait(&sched_cond, &table_mutex);
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Client commands                                                    */
/* ------------------------------------------------------------------ */

/* copy_token - copy [start, end) into out as a C string; -1 if too long. */
static int copy_token(const char *start, const char *end, char *out, size_t outsz)
{
    size_t n = (size_t)(end - start);
    if (n >= outsz)
        return -1;
    memcpy(out, start, n);
    out[n] = '\0';
    return 0;
}

/*
 * parse_submit_cmd - split "SUBMIT <cmd> <timeout> <priority>".
 * The last two tokens are timeout and priority (both whole integers); the
 * command is everything between "SUBMIT " and them, and may contain spaces.
 * Returns 0 on success, -1 on a malformed line.
 */
static int parse_submit_cmd(const char *line, char *cmd, size_t cmdsz,
                            int *timeout, int *priority)
{
    const char *p = line + strlen("SUBMIT ");
    const char *end = p + strlen(p);
    char tok[32];

    while (end > p && end[-1] == ' ')
        end--;                                     /* trailing spaces */

    /* <priority>: the last token */
    const char *prio = end;
    while (prio > p && prio[-1] != ' ')
        prio--;
    if (prio == p || copy_token(prio, end, tok, sizeof tok) != 0 ||
        proto_parse_int(tok, priority) != 0)
        return -1;

    /* <timeout>: the token before it */
    const char *t_end = prio;
    while (t_end > p && t_end[-1] == ' ')
        t_end--;
    const char *t = t_end;
    while (t > p && t[-1] != ' ')
        t--;
    if (t == p || copy_token(t, t_end, tok, sizeof tok) != 0 ||
        proto_parse_int(tok, timeout) != 0)
        return -1;

    /* <cmd>: everything before, without surrounding spaces */
    const char *c = p;
    const char *c_end = t;
    while (c_end > c && c_end[-1] == ' ')
        c_end--;
    while (c < c_end && *c == ' ')
        c++;
    if (c == c_end || copy_token(c, c_end, cmd, cmdsz) != 0)
        return -1;

    if (*timeout < 0 || *priority < 0 || *priority > 9)
        return -1;
    return 0;
}

/*
 * do_submit - handle a SUBMIT command.
 * The job is journaled (SUBMIT + STATE QUEUED, fsync'd) before the client
 * gets its id, so an id the client has seen always survives a crash.
 */
static void do_submit(int fd, const char *line)
{
    char cmd[MAX_CMD];
    int timeout, priority;
    if (parse_submit_cmd(line, cmd, sizeof cmd, &timeout, &priority) != 0) {
        proto_write_line(fd, "ERR invalid SUBMIT (use: SUBMIT <cmd> <timeout> <priority>)");
        return;
    }

    pthread_mutex_lock(&table_mutex);
    char id[MAX_ID_LEN];
    next_job_id(id, sizeof id);
    int idx = add_job(id, cmd, timeout, priority);
    if (idx < 0) {
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR job table full");
        return;
    }

    /* Journal the submission BEFORE telling the client the id. */
    if (journal_submit_line(&jobs[idx]) != 0) {
        job_count--;                    /* not accepted: forget it again */
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR journal write failed");
        return;
    }
    set_state(&jobs[idx], JOB_QUEUED, -1);
    log_line("%s submitted -> QUEUED: %s (timeout %ds, priority %d)",
             id, cmd, timeout, priority);

    pthread_cond_broadcast(&sched_cond);
    pthread_mutex_unlock(&table_mutex);

    char resp[128];
    snprintf(resp, sizeof resp, "ID %s", id);
    proto_write_line(fd, resp);
}

/*
 * do_status - handle a STATUS command.
 */
static void do_status(int fd, const char *line)
{
    char id[MAX_ID_LEN];
    if (sscanf(line + 7, "%63s", id) != 1) {
        proto_write_line(fd, "ERR invalid STATUS");
        return;
    }
    pthread_mutex_lock(&table_mutex);
    int idx = find_job_by_id(id);
    if (idx < 0) {
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR unknown job id");
        return;
    }
    job_t *j = &jobs[idx];
    const char *stname = job_state_name(j->state);
    char resp[256];
    if (j->state == JOB_DONE)
        snprintf(resp, sizeof resp, "STATE %s %s %d", id, stname, j->exit_status);
    else if (j->state == JOB_KILLED_SIGNAL)
        snprintf(resp, sizeof resp, "STATE %s %s %d", id, stname, j->term_signal);
    else
        snprintf(resp, sizeof resp, "STATE %s %s", id, stname);
    pthread_mutex_unlock(&table_mutex);
    proto_write_line(fd, resp);
}

/*
 * do_cancel - handle a CANCEL command.
 * QUEUED: becomes CANCELLED and is never dispatched.
 * RUNNING: becomes CANCELLED (journaled), and the worker that runs it gets
 *          "CANCEL <id>" and kills the job's whole process group.  Its
 *          later REPORT only frees the slot; the job stays CANCELLED.
 */
static void do_cancel(int fd, const char *line)
{
    char id[MAX_ID_LEN];
    if (sscanf(line + 7, "%63s", id) != 1) {
        proto_write_line(fd, "ERR invalid CANCEL");
        return;
    }
    pthread_mutex_lock(&table_mutex);
    int idx = find_job_by_id(id);
    if (idx < 0) {
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR unknown job id");
        return;
    }
    job_t *j = &jobs[idx];
    if (j->state == JOB_QUEUED) {
        set_state(j, JOB_CANCELLED, -1);
        log_line("%s cancelled while QUEUED", id);
    } else if (j->state == JOB_RUNNING) {
        set_state(j, JOB_CANCELLED, -1);
        worker_t *wrk = find_worker_by_conn(j->worker_conn);
        if (wrk) {
            char msg[MAX_ID_LEN + 16];
            snprintf(msg, sizeof msg, "CANCEL %s", id);
            proto_write_line(wrk->fd, msg);
        }
        log_line("%s cancelled while RUNNING; told worker %s to kill it",
                 id, wrk ? wrk->addr : "(gone)");
    } else {
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR job not in a cancellable state");
        return;
    }
    pthread_cond_broadcast(&sched_cond);
    pthread_mutex_unlock(&table_mutex);
    proto_write_line(fd, "OK");
}

/*
 * do_fetch - handle a FETCH command.
 * Sends FETCH_OK <len>\n followed by <len> raw bytes, or ERR.
 * The output lives in out/<id>.txt on the server, so it is still there
 * after a restart.  A finished job that printed nothing gives FETCH_OK 0.
 */
static void do_fetch(int fd, const char *line)
{
    char id[MAX_ID_LEN];
    if (sscanf(line + 6, "%63s", id) != 1) {
        proto_write_line(fd, "ERR invalid FETCH");
        return;
    }
    pthread_mutex_lock(&table_mutex);
    int idx = find_job_by_id(id);
    if (idx < 0) {
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR unknown job id");
        return;
    }
    if (jobs[idx].state != JOB_DONE) {
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR job output not ready");
        return;
    }
    char path[MAX_OUTPUT_PATH];
    output_path_for(id, path, sizeof path);
    pthread_mutex_unlock(&table_mutex);

    char *data = NULL;
    size_t len = 0;
    FILE *f = fopen(path, "rbe");
    if (f) {
        long fsize = -1;
        if (fseek(f, 0, SEEK_END) == 0)
            fsize = ftell(f);
        if (fsize < 0 || fseek(f, 0, SEEK_SET) != 0) {
            fclose(f);
            proto_write_line(fd, "ERR cannot read output file");
            return;
        }
        data = malloc(fsize > 0 ? (size_t)fsize : 1);
        if (!data) {
            fclose(f);
            proto_write_line(fd, "ERR out of memory");
            return;
        }
        len = fread(data, 1, (size_t)fsize, f);
        fclose(f);
    } else if (errno != ENOENT) {
        proto_write_line(fd, "ERR cannot read output file");
        return;
    }   /* no file: the job printed nothing (len stays 0) */

    char hdr[64];
    snprintf(hdr, sizeof hdr, "FETCH_OK %zu", len);
    if (proto_write_line(fd, hdr) == 0 && len > 0)
        proto_send_all(fd, data, len);
    free(data);
}

/* handle_client_line - run one client command. */
static void handle_client_line(int fd, const char *line)
{
    if (strncmp(line, "SUBMIT ", 7) == 0)
        do_submit(fd, line);
    else if (strncmp(line, "STATUS ", 7) == 0)
        do_status(fd, line);
    else if (strncmp(line, "CANCEL ", 7) == 0)
        do_cancel(fd, line);
    else if (strncmp(line, "FETCH ", 6) == 0)
        do_fetch(fd, line);
    else
        proto_write_line(fd, "ERR unknown command");
}

/*
 * client_session - serve one client connection until it closes.
 * 'first' is the line the dispatcher already read.
 */
static void client_session(int fd, const char *first)
{
    char line[PROTO_LINE];

    handle_client_line(fd, first);
    while (proto_read_line(fd, line, sizeof line) > 0)
        handle_client_line(fd, line);
    close(fd);
}

/* ------------------------------------------------------------------ */
/* Worker connections                                                 */
/* ------------------------------------------------------------------ */

/*
 * handle_report - apply "REPORT <id> <state> <code> <outlen>" (the payload
 * is already read).  Only a job this worker holds is touched.
 * Caller must hold table_mutex.
 */
static void handle_report(worker_t *wrk, int conn_id, const char *id,
                          const char *state, int code,
                          const char *payload, long outlen)
{
    int idx = find_job_by_id(id);
    if (idx < 0 || jobs[idx].worker_conn != conn_id)
        return;                          /* not ours (stale): ignore */

    job_t *j = &jobs[idx];
    j->worker_conn = 0;
    wrk->free_slots++;                   /* the slot is free again */

    if (j->state != JOB_RUNNING) {
        /* A client cancelled it while it ran: it stays CANCELLED. */
        log_line("%s: worker %s confirms it stopped (%s); state stays %s",
                 id, wrk->addr, state, job_state_name(j->state));
        return;
    }

    job_state_t st;
    if (state_from_name(state, &st) != 0 || !is_final(st)) {
        st = JOB_KILLED_SIGNAL;          /* nonsense report: not DONE */
        code = -1;
    }

    /* Output first, journal second (see save_output). */
    if (save_output(id, payload, outlen) != 0)
        log_line("WARNING: could not save output of %s", id);
    set_state(j, st, code);
    log_line("%s -> %s %d (from worker %s, %ld bytes of output)",
             id, job_state_name(st), code, wrk->addr, outlen);
}

/*
 * worker_session - serve one worker connection.
 * 'hello' is the "HELLO <K>" line the dispatcher already read.
 */
static void worker_session(int fd, const char *hello)
{
    int K = 1;
    if (sscanf(hello + 6, "%d", &K) != 1 || K < 1)
        K = 1;

    char addr[MAX_ADDR_LEN] = "unknown";
    struct sockaddr_in peer;
    socklen_t peerlen = sizeof peer;
    if (getpeername(fd, (struct sockaddr *)&peer, &peerlen) == 0)
        inet_ntop(AF_INET, &peer.sin_addr, addr, sizeof addr);

    pthread_mutex_lock(&table_mutex);
    worker_t *wrk = NULL;
    for (int i = 0; i < MAX_WORKERS && !wrk; i++)
        if (!workers[i].active)
            wrk = &workers[i];
    if (!wrk) {
        pthread_mutex_unlock(&table_mutex);
        proto_write_line(fd, "ERR server has too many workers");
        close(fd);
        return;
    }
    int conn_id = next_conn_id++;
    wrk->active = 1;
    wrk->fd = fd;
    wrk->free_slots = K;
    wrk->conn_id = conn_id;
    memcpy(wrk->addr, addr, sizeof wrk->addr);

    /* Answer OK while still holding the lock, so no JOB line can be sent
     * before it; then wake the scheduler for jobs that were waiting. */
    proto_write_line(fd, "OK");
    log_line("worker %s connected (K=%d)", addr, K);
    pthread_cond_broadcast(&sched_cond);
    pthread_mutex_unlock(&table_mutex);

    char line[PROTO_LINE];
    while (proto_read_line(fd, line, sizeof line) > 0) {
        if (strncmp(line, "REPORT ", 7) != 0)
            continue;
        char id[MAX_ID_LEN];
        char state[32];
        int code;
        long outlen = 0;
        if (sscanf(line + 7, "%63s %31s %d %ld", id, state, &code, &outlen) < 3)
            continue;
        if (outlen < 0 || outlen > MAX_REPORT_BYTES) {
            log_line("worker %s sent a bad REPORT length; dropping it", addr);
            break;
        }

        /* Read the output payload (outlen bytes) that follows the line. */
        char *payload = NULL;
        if (outlen > 0) {
            payload = malloc((size_t)outlen);
            if (!payload || proto_recv_all(fd, payload, (size_t)outlen) != 0) {
                free(payload);
                break;                   /* connection broken */
            }
        }

        pthread_mutex_lock(&table_mutex);
        handle_report(wrk, conn_id, id, state, code, payload, outlen);
        pthread_cond_broadcast(&sched_cond);
        pthread_mutex_unlock(&table_mutex);
        free(payload);
    }

    /* Worker goodbye: whatever it was running goes back to the queue. */
    pthread_mutex_lock(&table_mutex);
    int requeued = 0;
    for (int i = 0; i < job_count; i++) {
        job_t *j = &jobs[i];
        if (j->worker_conn != conn_id)
            continue;
        j->worker_conn = 0;
        if (j->state == JOB_RUNNING) {
            set_state(j, JOB_QUEUED, -1);
            log_line("%s -> QUEUED again (its worker %s left)", j->id, addr);
            requeued++;
        }
    }
    wrk->active = 0;
    wrk->free_slots = 0;
    log_line("worker %s disconnected (%d running job(s) re-queued)",
             addr, requeued);
    pthread_cond_broadcast(&sched_cond);
    pthread_mutex_unlock(&table_mutex);
    close(fd);
}

/* ------------------------------------------------------------------ */
/* Connection dispatch                                                */
/* ------------------------------------------------------------------ */

/*
 * connection_thread - one thread per TCP connection.  The first line tells
 * who connected: "HELLO <K>" is a worker, anything else is a client.
 */
static void *connection_thread(void *arg)
{
    int fd = *(int *)arg;
    free(arg);
    block_sigterm();

    char line[PROTO_LINE];
    if (proto_read_line(fd, line, sizeof line) <= 0) {
        close(fd);
        return NULL;
    }

    if (strncmp(line, "HELLO ", 6) == 0)
        worker_session(fd, line);
    else
        client_session(fd, line);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Signals                                                            */
/* ------------------------------------------------------------------ */

static void handle_sigterm(int sig)
{
    (void)sig;
    shutdown_flag = 1;
    if (listen_fd >= 0)
        shutdown(listen_fd, SHUT_RDWR);   /* makes accept() return now */
}

static void ignore_sigpipe(void)
{
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = SIG_IGN;
    sigaction(SIGPIPE, &sa, NULL);
}

/* ------------------------------------------------------------------ */
/* main                                                               */
/* ------------------------------------------------------------------ */

int main(int argc, char *argv[])
{
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <port> [team_number]\n", argv[0]);
        return 1;
    }
    int port = atoi(argv[1]);
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "server: bad port %s\n", argv[1]);
        return 1;
    }
    if (argc >= 3) {
        /* Accept "7" or "T7": ids are always "T<team>-<n>". */
        const char *team = argv[2];
        if (team[0] == 'T' || team[0] == 't')
            team++;
        snprintf(team_prefix, sizeof team_prefix, "%s", team);
    }

    ignore_sigpipe();

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = handle_sigterm;        /* no SA_RESTART: accept() stops */
    sigaction(SIGTERM, &sa, NULL);

    /* --- The output directory must exist before any REPORT arrives. --- */
    if (mkdir(OUTPUT_DIR, 0755) != 0 && errno != EEXIST) {
        perror("server: mkdir out");
        return 1;
    }

    /* --- Durability: replay the journal, then open it for writing. --- */
    replay_journal();
    journal_fd = journal_open("jobs.log");
    if (journal_fd < 0) {
        perror("server: cannot open jobs.log");
        return 1;                          /* without a journal, jobs could be lost */
    }
    recover_after_replay();

    /* --- Listen. --- */
    listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listen_fd < 0) { perror("socket"); return 1; }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        perror("bind"); return 1;
    }
    if (listen(listen_fd, 64) < 0) { perror("listen"); return 1; }

    log_line("listening on port %d (team %s, policy FIFO)", port, team_prefix);

    /* --- Start the scheduler thread. --- */
    pthread_t sched;
    pthread_create(&sched, NULL, sched_thread, NULL);

    /* --- Accept loop: one thread per connection. --- */
    while (!shutdown_flag) {
        struct sockaddr_in caddr;
        socklen_t clen = sizeof caddr;
        int cfd = accept4(listen_fd, (struct sockaddr *)&caddr, &clen, SOCK_CLOEXEC);
        if (cfd < 0) {
            if (shutdown_flag) break;
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }
        int *pfd = malloc(sizeof *pfd);
        if (!pfd) { close(cfd); continue; }
        *pfd = cfd;
        pthread_t t;
        if (pthread_create(&t, NULL, connection_thread, pfd) != 0) {
            close(cfd);
            free(pfd);
            continue;
        }
        pthread_detach(t);
    }

    /* --- Shutdown: every state change is already on disk.  Take the table
     *     lock and keep it, so no other thread is half-way through a change
     *     (or a journal write) when the journal is closed and we exit. --- */
    pthread_mutex_lock(&table_mutex);
    log_line("SIGTERM received, shutting down");

    close(listen_fd);
    if (journal_fd >= 0) {
        close(journal_fd);
        journal_fd = -1;
    }
    exit(0);                               /* ends all threads; lock never released */
}
