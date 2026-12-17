/*
 * job.c - Job state name mapping.
 *
 * Converts job_state_t enum values into human-readable strings used by
 * STATUS responses and log messages.
 */

#include "job.h"

#include <string.h>

const char *job_state_name(job_state_t st)
{
    switch (st) {
    case JOB_SUBMITTED:      return "SUBMITTED";
    case JOB_QUEUED:         return "QUEUED";
    case JOB_RUNNING:        return "RUNNING";
    case JOB_DONE:           return "DONE";
    case JOB_KILLED_TIMEOUT: return "KILLED_TIMEOUT";
    case JOB_CANCELLED:      return "CANCELLED";
    case JOB_KILLED_SIGNAL:  return "KILLED_SIGNAL";
    default:                 return "UNKNOWN";
    }
}