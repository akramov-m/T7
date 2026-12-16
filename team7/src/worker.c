/*
 * worker.c - Job runner worker.
 *
 * The worker runs on a machine other than the server.  It:
 *   * connects to the server and announces its concurrency K (HELLO <K>)
 *   * receives JOB <id> <timeout> <priority> <cmd> messages from the server
 *   * for each job: fork + exec /bin/sh -c <cmd> in its own process group,
 *     captures stdout and stderr through a pipe into out/<id>.txt (the
 *     worker creates out/ itself), and enforces the client-chosen timeout
 *     by killing the whole process group when it fires
 *   * reports the honest result back to the server (REPORT <id> <state>
 *     <code> <len> + payload), one report at a time on the socket
 *   * handles CANCEL <id> from the server (kills the job's process group)
 *   * reaps every child it starts (waitpid), so it leaves no zombies
 *   * on SIGTERM, or when the server goes away: kills its running jobs,
 *     reaps them, reports them as KILLED_SIGNAL 9, and exits within 2 s
 *
 * Every job event is printed as one line on stderr ("worker: ...").
 *
 * Components owned: Worker & limits.
 */

#define _GNU_SOURCE                /* pipe2(), O_CLOEXEC */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "job.h"
#include "protocol.h"

/* Most jobs one worker runs at once (K is capped to this). */
#define MAX_ACTIVE_JOBS 64

/* On shutdown, how long to wait for killed jobs to be reaped and
 * reported before exiting (keeps the whole exit under 2 s). */
#define SHUTDOWN_WAIT_MS 1500

/* ------------------------------------------------------------------ */
/* Global state                                                       */
/* ------------------------------------------------------------------ */

static int server_fd = -1;                /* TCP socket to the server */
static volatile sig_atomic_t shutdown_flag = 0;

/* Active jobs on this worker, tracked so CANCEL and shutdown can find them. */
typedef struct {
    char id[MAX_ID_LEN];
    pid_t pgid;                           /* process group of the job; 0 until forked */
    int active;                           /* 1 if this slot is in use */
    int cancelled;                        /* set by CANCEL from the server */
} active_job_t;

static active_job_t active_jobs[MAX_ACTIVE_JOBS];
static int stopping = 0;                  /* worker is shutting down */
static pthread_mutex_t active_mutex = PTHREAD_MUTEX_INITIALIZER;

/* A REPORT is a header line plus raw bytes; with K > 1 two jobs can finish
 * at once, so the whole REPORT is sent under this mutex. */
static pthread_mutex_t send_mutex = PTHREAD_MUTEX_INITIALIZER;

/* ------------------------------------------------------------------ */
/* Active job tracking                                                */
/* ------------------------------------------------------------------ */

/* active_job_add - reserve a slot for a job (before its thread starts, so a
 * CANCEL that arrives right away is not lost).  Returns the slot or -1. */
static int active_job_add(const char *id)
{
    pthread_mutex_lock(&active_mutex);
    for (int i = 0; i < MAX_ACTIVE_JOBS; i++) {
        if (!active_jobs[i].active) {
            active_jobs[i].active = 1;
            active_jobs[i].pgid = 0;
            active_jobs[i].cancelled = 0;
            snprintf(active_jobs[i].id, sizeof active_jobs[i].id, "%s", id);
            pthread_mutex_unlock(&active_mutex);
            return i;
        }
    }
    pthread_mutex_unlock(&active_mutex);
    return -1;
}

/* active_job_set_pgid - remember the job's process group.  If a CANCEL or
 * a shutdown came while it was being forked, kill it now. */
static void active_job_set_pgid(int slot, pid_t pgid)
{
    pthread_mutex_lock(&active_mutex);
    active_jobs[slot].pgid = pgid;
    if (active_jobs[slot].cancelled || stopping)
        kill(-pgid, SIGKILL);
    pthread_mutex_unlock(&active_mutex);
}

static int active_job_is_cancelled(int slot)
{
    pthread_mutex_lock(&active_mutex);
    int c = active_jobs[slot].cancelled;
    pthread_mutex_unlock(&active_mutex);
    return c;
}

static int worker_is_stopping(void)
{
    pthread_mutex_lock(&active_mutex);
    int s = stopping;
    pthread_mutex_unlock(&active_mutex);
    return s;
}

static void active_job_remove(int slot)
{
    pthread_mutex_lock(&active_mutex);
    active_jobs[slot].active = 0;
    active_jobs[slot].pgid = 0;
    pthread_mutex_unlock(&active_mutex);
}

/* active_job_cancel - CANCEL <id>: mark it and kill its process group. */
static void active_job_cancel(const char *id)
{
    pthread_mutex_lock(&active_mutex);
    for (int i = 0; i < MAX_ACTIVE_JOBS; i++) {
        if (active_jobs[i].active && strcmp(active_jobs[i].id, id) == 0) {
            active_jobs[i].cancelled = 1;
            if (active_jobs[i].pgid > 0)
                kill(-active_jobs[i].pgid, SIGKILL);   /* the whole group */
            break;
        }
    }
    pthread_mutex_unlock(&active_mutex);
}

/* active_job_kill_all - shutdown: kill every running job's process group. */
static void active_job_kill_all(void)
{
    pthread_mutex_lock(&active_mutex);
    stopping = 1;
    for (int i = 0; i < MAX_ACTIVE_JOBS; i++)
        if (active_jobs[i].active && active_jobs[i].pgid > 0)
            kill(-active_jobs[i].pgid, SIGKILL);
    pthread_mutex_unlock(&active_mutex);
}

static int active_job_count(void)
{
    int n = 0;
    pthread_mutex_lock(&active_mutex);
    for (int i = 0; i < MAX_ACTIVE_JOBS; i++)
        n += active_jobs[i].active;
    pthread_mutex_unlock(&active_mutex);
    return n;
}

/* ------------------------------------------------------------------ */
/* Reporting                                                          */
/* ------------------------------------------------------------------ */

/*
 * send_report - send "REPORT <id> <state> <code> <len>\n" + <len> bytes,
 * where the bytes are the content of 'path' (NULL = no output).
 */
static void send_report(const char *id, const char *state, int code,
                        const char *path)
{
    char *data = NULL;
    long len = 0;
    FILE *f = path ? fopen(path, "rbe") : NULL;

    if (f) {
        if (fseek(f, 0, SEEK_END) == 0)
            len = ftell(f);
        if (len < 0 || fseek(f, 0, SEEK_SET) != 0)
            len = 0;
        if (len > 0) {
            data = malloc((size_t)len);
            if (!data || fread(data, 1, (size_t)len, f) != (size_t)len)
                len = 0;
        }
        fclose(f);
    }

    char hdr[PROTO_LINE];
    snprintf(hdr, sizeof hdr, "REPORT %s %s %d %ld", id, state, code, len);
    pthread_mutex_lock(&send_mutex);
    if (proto_write_line(server_fd, hdr) == 0 && len > 0)
        proto_send_all(server_fd, data, (size_t)len);
    pthread_mutex_unlock(&send_mutex);
    free(data);

    fprintf(stderr, "worker: %s finished: %s %d (%ld bytes of output)\n",
            id, state, code, len);
}

/* ------------------------------------------------------------------ */
/* Job execution                                                      */
/* ------------------------------------------------------------------ */

/*
 * job_arg - everything a job handler thread needs.
 */
typedef struct {
    char id[MAX_ID_LEN];
    char cmd[MAX_CMD];
    int timeout;                          /* seconds; 0 = no limit */
    int slot;                             /* index in active_jobs[] */
} job_arg_t;

static long elapsed_ms(const struct timespec *t0)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (now.tv_sec - t0->tv_sec) * 1000L +
           (now.tv_nsec - t0->tv_nsec) / 1000000L;
}

/* exited_yet - has the child exited?  Uses WNOWAIT, so it is NOT reaped
 * yet: its pid (= the process group id) cannot be reused by another
 * process before we have killed the rest of its group. */
static int exited_yet(pid_t pid)
{
    siginfo_t si;
    memset(&si, 0, sizeof si);
    if (waitid(P_PID, (id_t)pid, &si, WEXITED | WNOHANG | WNOWAIT) == 0)
        return si.si_pid == pid;
    return 0;
}

/* start_child - fork and exec /bin/sh -c <cmd> with stdout and stderr on
 * the pipe's write end.  Returns the child's pid, or -1. */
static pid_t start_child(const char *cmd, int out_fd)
{
    pid_t pid = fork();
    if (pid != 0)
        return pid;

    /* ---- Child ---- */
    setpgid(0, 0);                        /* own process group: kill(-pid) hits all of it */

    /* Undo what the worker changed: the job gets default signals. */
    sigset_t none;
    sigemptyset(&none);
    sigprocmask(SIG_SETMASK, &none, NULL);
    signal(SIGPIPE, SIG_DFL);
    signal(SIGTERM, SIG_DFL);

    int devnull = open("/dev/null", O_RDONLY);
    if (devnull >= 0 && devnull != STDIN_FILENO) {
        dup2(devnull, STDIN_FILENO);      /* jobs never read the worker's stdin */
        close(devnull);
    }
    dup2(out_fd, STDOUT_FILENO);
    dup2(out_fd, STDERR_FILENO);
    /* All other worker fds are O_CLOEXEC, so the job only sees 0, 1, 2. */

    char *const argv[] = { "sh", "-c", (char *)cmd, NULL };
    execv("/bin/sh", argv);
    _exit(127);                           /* exec failed */
}

/*
 * run_job - execute one job: fork, exec /bin/sh -c <cmd>, capture output,
 * enforce timeout and cancel, reap the child, send REPORT.
 */
static void *run_job(void *arg)
{
    job_arg_t *ja = (job_arg_t *)arg;
    char path[MAX_OUTPUT_PATH];
    int pipefd[2] = { -1, -1 };
    FILE *out = NULL;
    pid_t pid;
    int pipe_open = 1, exited = 0, timed_out = 0, cancelled = 0, status = 0;
    struct timespec t0;
    char buf[4096];
    const char *state;
    int code = -1;

    /* Only the main thread handles SIGTERM. */
    sigset_t term;
    sigemptyset(&term);
    sigaddset(&term, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &term, NULL);

    snprintf(path, sizeof path, "%s/%s.txt", OUTPUT_DIR, ja->id);

    if (active_job_is_cancelled(ja->slot)) {   /* cancelled before it started */
        send_report(ja->id, "CANCELLED", -1, NULL);
        goto done;
    }
    if (worker_is_stopping()) {
        send_report(ja->id, "KILLED_SIGNAL", 9, NULL);
        goto done;
    }
    if (pipe2(pipefd, O_CLOEXEC) != 0) {
        send_report(ja->id, "KILLED_SIGNAL", -1, NULL);
        goto done;
    }
    out = fopen(path, "wbe");
    if (!out) {
        fprintf(stderr, "worker: cannot create %s: %s\n", path, strerror(errno));
        close(pipefd[0]);
        close(pipefd[1]);
        send_report(ja->id, "KILLED_SIGNAL", -1, NULL);
        goto done;
    }

    pid = start_child(ja->cmd, pipefd[1]);
    close(pipefd[1]);
    if (pid < 0) {
        close(pipefd[0]);
        fclose(out);
        send_report(ja->id, "KILLED_SIGNAL", -1, NULL);
        goto done;
    }
    setpgid(pid, pid);                    /* same as the child does: no race */
    active_job_set_pgid(ja->slot, pid);
    fprintf(stderr, "worker: %s started (pid %d, timeout %ds): %s\n",
            ja->id, (int)pid, ja->timeout, ja->cmd);

    /* Copy output until the job has exited AND closed its output, checking
     * the timeout and cancel flag every 100 ms even if it prints nothing
     * (or closed its stdout and keeps running). */
    clock_gettime(CLOCK_MONOTONIC, &t0);
    for (;;) {
        if (!exited)
            exited = exited_yet(pid);
        if (exited && !pipe_open)
            break;                        /* finished normally */
        if (active_job_is_cancelled(ja->slot)) {
            cancelled = 1;
            break;
        }
        if (ja->timeout > 0 && elapsed_ms(&t0) >= ja->timeout * 1000L) {
            timed_out = 1;
            break;
        }
        if (pipe_open) {
            struct pollfd p = { .fd = pipefd[0], .events = POLLIN };
            if (poll(&p, 1, 100) > 0) {
                ssize_t n = read(pipefd[0], buf, sizeof buf);
                if (n > 0)
                    fwrite(buf, 1, (size_t)n, out);
                else if (n == 0 || errno != EINTR)
                    pipe_open = 0;        /* EOF: everyone closed stdout */
            }
        } else {
            usleep(20000);                /* stdout closed, still running */
        }
    }

    /* Kill the job's whole process group: all of it on timeout or cancel,
     * and any background leftovers after a normal exit.  The child is not
     * reaped yet, so the group id is still ours. */
    kill(-pid, SIGKILL);

    /* Keep what is still in the pipe (at most 0.5 s). */
    if (pipe_open) {
        struct timespec t1;
        clock_gettime(CLOCK_MONOTONIC, &t1);
        while (elapsed_ms(&t1) < 500) {
            struct pollfd p = { .fd = pipefd[0], .events = POLLIN };
            if (poll(&p, 1, 100) <= 0)
                continue;
            ssize_t n = read(pipefd[0], buf, sizeof buf);
            if (n > 0)
                fwrite(buf, 1, (size_t)n, out);
            else if (n == 0 || errno != EINTR)
                break;
        }
    }
    close(pipefd[0]);
    fclose(out);

    /* Reap the child: no zombies. */
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR)
        ;

    if (!cancelled)
        cancelled = active_job_is_cancelled(ja->slot);
    if (timed_out) {
        state = "KILLED_TIMEOUT";
    } else if (cancelled) {
        state = "CANCELLED";
    } else if (WIFEXITED(status)) {
        state = "DONE";
        code = WEXITSTATUS(status);
    } else if (WIFSIGNALED(status)) {
        state = "KILLED_SIGNAL";
        code = WTERMSIG(status);
    } else {
        state = "KILLED_SIGNAL";
    }
    send_report(ja->id, state, code, path);

done:
    active_job_remove(ja->slot);
    free(ja);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Connection handling                                                */
/* ------------------------------------------------------------------ */

/*
 * start_job - "JOB <id> <timeout> <priority> <cmd>": start a thread for it.
 */
static void start_job(const char *line)
{
    char id[MAX_ID_LEN];
    int timeout, priority;

    if (sscanf(line + 4, "%63s %d %d", id, &timeout, &priority) != 3)
        return;
    const char *cmd = proto_skip_tokens(line, 4);   /* after "JOB id t p " */

    int slot = active_job_add(id);
    if (slot < 0) {
        send_report(id, "KILLED_SIGNAL", -1, NULL);  /* more than MAX_ACTIVE_JOBS */
        return;
    }
    job_arg_t *ja = malloc(sizeof *ja);
    if (!ja) {
        active_job_remove(slot);
        send_report(id, "KILLED_SIGNAL", -1, NULL);
        return;
    }
    snprintf(ja->id, sizeof ja->id, "%s", id);
    snprintf(ja->cmd, sizeof ja->cmd, "%s", cmd);
    ja->timeout = timeout;
    ja->slot = slot;

    pthread_t t;
    if (pthread_create(&t, NULL, run_job, ja) != 0) {
        active_job_remove(slot);
        free(ja);
        send_report(id, "KILLED_SIGNAL", -1, NULL);
        return;
    }
    pthread_detach(t);
}

/*
 * worker_main_loop - read from the server: JOB or CANCEL.
 * Returns when the server closes the connection or on SIGTERM.
 */
static void worker_main_loop(void)
{
    char line[PROTO_LINE];
    while (!shutdown_flag && proto_read_line(server_fd, line, sizeof line) > 0) {
        if (shutdown_flag)
            break;

        if (strncmp(line, "JOB ", 4) == 0) {
            start_job(line);
        } else if (strncmp(line, "CANCEL ", 7) == 0) {
            char id[MAX_ID_LEN];
            if (sscanf(line + 7, "%63s", id) != 1)
                continue;
            fprintf(stderr, "worker: CANCEL %s from the server\n", id);
            active_job_cancel(id);
        }
    }
}

/* ------------------------------------------------------------------ */
/* Signals                                                            */
/* ------------------------------------------------------------------ */

static void handle_sigterm(int sig)
{
    (void)sig;
    shutdown_flag = 1;
    if (server_fd >= 0)
        shutdown(server_fd, SHUT_RD);     /* wakes the blocked read(); we can still send */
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
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <server_ip> <port> [K]\n", argv[0]);
        return 1;
    }
    const char *server_ip = argv[1];
    int port = atoi(argv[2]);
    int K = (argc >= 4) ? atoi(argv[3]) : 1;
    if (K < 1)
        K = 1;
    if (K > MAX_ACTIVE_JOBS)
        K = MAX_ACTIVE_JOBS;

    ignore_sigpipe();

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = handle_sigterm;
    sigaction(SIGTERM, &sa, NULL);

    /* --- Job output goes to out/<id>.txt here before it is sent. --- */
    if (mkdir(OUTPUT_DIR, 0755) != 0 && errno != EEXIST) {
        perror("worker: mkdir out");
        return 1;
    }

    /* --- Connect to the server. --- */
    server_fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (server_fd < 0) { perror("socket"); return 1; }

    struct sockaddr_in saddr;
    memset(&saddr, 0, sizeof saddr);
    saddr.sin_family = AF_INET;
    saddr.sin_port = htons(port);
    if (inet_pton(AF_INET, server_ip, &saddr.sin_addr) <= 0) {
        fprintf(stderr, "worker: bad address %s\n", server_ip);
        return 1;
    }

    if (connect(server_fd, (struct sockaddr *)&saddr, sizeof saddr) < 0) {
        perror("connect");
        return 1;
    }

    /* --- Announce concurrency. --- */
    char hello[64];
    snprintf(hello, sizeof hello, "HELLO %d", K);
    proto_write_line(server_fd, hello);

    /* --- Read OK. --- */
    char line[PROTO_LINE];
    if (proto_read_line(server_fd, line, sizeof line) <= 0 ||
        strcmp(line, "OK") != 0) {
        fprintf(stderr, "worker: server did not accept HELLO\n");
        return 1;
    }

    fprintf(stderr, "worker: connected to %s:%d (K=%d)\n", server_ip, port, K);

    /* --- Main loop. --- */
    worker_main_loop();

    /* --- Shutdown (SIGTERM, or the server went away): kill the running
     *     jobs; their threads reap them and report KILLED_SIGNAL 9. --- */
    if (shutdown_flag)
        fprintf(stderr, "worker: SIGTERM, stopping running jobs\n");
    else
        fprintf(stderr, "worker: lost the server, stopping running jobs\n");
    active_job_kill_all();

    struct timespec t0;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    while (active_job_count() > 0 && elapsed_ms(&t0) < SHUTDOWN_WAIT_MS)
        usleep(20000);

    close(server_fd);
    fprintf(stderr, "worker: exiting\n");
    return 0;
}
