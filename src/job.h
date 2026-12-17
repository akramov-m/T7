#ifndef JOB_H
#define JOB_H

/*
 * job.h - Shared job table structures and constants.
 *
 * Used by server.c and worker.c.
 * Defines the in-memory job record, the job lifecycle states, and limits.
 */

#include <sys/types.h>
#include <time.h>

/* Maximum number of jobs the server can track at once. */
#define MAX_JOBS 4096

/* Maximum length of a job command string. */
#define MAX_CMD 4096

/* Maximum length of a job id (e.g. "T7-4096"). */
#define MAX_ID_LEN 64

/* Maximum length of a worker address string. */
#define MAX_ADDR_LEN 64

/* Maximum number of worker connections the server tracks at once. */
#define MAX_WORKERS 64

/* Default team number for job ids (T<team>-<n>), used when the server is
 * started without a team number.  Override with -DTEAM_NUMBER=\"7\". */
#ifndef TEAM_NUMBER
#define TEAM_NUMBER "7"
#endif

/* Folder for per-job output files (one file per finished job). */
#define OUTPUT_DIR "out"

/* Maximum length of an output file path. */
#define MAX_OUTPUT_PATH 256

/* Job lifecycle states:
 *
 * SUBMITTED   - client has sent SUBMIT, job is being admitted to the table
 * QUEUED      - job is accepted, waiting for a free worker slot
 * RUNNING     - a worker is executing the job
 * DONE        - job finished with exit status 0 (or other exit)
 * KILLED_TIMEOUT - worker killed the job because it exceeded its timeout
 * CANCELLED   - job was cancelled by a client request
 * KILLED_SIGNAL  - job was terminated by a signal (not timeout, not cancel)
 */
typedef enum {
    JOB_SUBMITTED,
    JOB_QUEUED,
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED_TIMEOUT,
    JOB_CANCELLED,
    JOB_KILLED_SIGNAL
} job_state_t;

/* Human-readable name for each job state, used by STATUS responses. */
extern const char *job_state_name(job_state_t st);

/* One row of the in-memory job table. */
typedef struct {
    char id[MAX_ID_LEN];          /* e.g. "T7-7" */
    char cmd[MAX_CMD];            /* the shell command as submitted */
    int timeout;                  /* timeout in seconds (client-chosen) */
    int priority;                 /* 0 (lowest) - 9 (highest), default 0 */
    job_state_t state;            /* current lifecycle state */
    int exit_status;              /* valid when state == JOB_DONE */
    int term_signal;              /* valid when state == JOB_KILLED_SIGNAL */
    char output_path[MAX_OUTPUT_PATH];  /* path to out/<id>.txt, or empty */
    int worker_conn;              /* connection id of the worker that holds
                                     the job (0 = none); used to send CANCEL
                                     and to re-queue it if that worker leaves */
    char worker_addr[MAX_ADDR_LEN];     /* address of the worker running it */
    time_t submitted_at;          /* when the job was submitted */
    time_t started_at;            /* when the job started running */
    time_t finished_at;           /* when the job reached a final state */
} job_t;

#endif /* JOB_H */
