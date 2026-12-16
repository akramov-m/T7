#ifndef PROTOCOL_H
#define PROTOCOL_H

/*
 * protocol.h - Wire protocol constants and helper declarations.
 *
 * One line per message, terminated by '\n'.  FETCH is the exception: its
 * answer carries a length prefix followed by raw bytes (no trailing '\n').
 *
 * Client -> Server:
 *   SUBMIT <cmd> <timeout> <priority>\n     -> ID <id>\n  or  ERR <msg>\n
 *   STATUS <id>\n                          -> STATE <id> <state> [<exit>|<sig>]\n  or ERR <msg>\n
 *   CANCEL <id>\n                          -> OK\n  or  ERR <msg>\n
 *   FETCH <id>\n                           -> FETCH_OK <len>\n + <len> bytes  or ERR <msg>\n
 *
 * Worker -> Server (first message):
 *   HELLO <K>\n                            -> OK\n
 *
 * Server -> Worker:
 *   JOB <id> <timeout> <priority> <cmd>\n
 *
 * Worker -> Server (after each job):
 *   REPORT <id> <state> <exit|sig> <outlen>\n + <outlen> bytes output
 *
 * Server -> Worker (cancel a running job):
 *   CANCEL <id>\n
 */

#include <stddef.h>
#include <sys/types.h>
#define PROTO_LINE 4096

/* Maximum raw bytes carried in one FETCH/REPORT payload. */
#define PROTO_PAYLOAD 65536

/* ------------------------------------------------------------------ */
/* Low-level socket helpers                                           */
/* ------------------------------------------------------------------ */

/*
 * read_line(fd, buf, size)
 * Read at most size-1 bytes from fd into buf, stopping at '\n'.
 * The '\n' is consumed but not stored.  buf is NUL-terminated.
 * Returns: number of bytes stored (0 on clean EOF), or -1 on error.
 */
ssize_t proto_read_line(int fd, char *buf, size_t size);

/*
 * proto_write_line(fd, buf)
 * Write buf followed by '\n' to fd.  All bytes are written (or -1).
 * Returns 0 on success, -1 on error.
 */
int proto_write_line(int fd, const char *buf);

/*
 * proto_send_all(fd, buf, len)
 * Send exactly len bytes from buf over fd.
 * Returns 0 on success, -1 on error.
 */
int proto_send_all(int fd, const void *buf, size_t len);

/*
 * proto_recv_all(fd, buf, len)
 * Receive exactly len bytes into buf from fd.
 * Returns 0 on success, -1 on error or EOF.
 */
int proto_recv_all(int fd, void *buf, size_t len);

/* ------------------------------------------------------------------ */
/* Small parsing helpers                                              */
/* ------------------------------------------------------------------ */

/*
 * proto_skip_tokens(s, n)
 * Return a pointer just past the first n space-separated tokens of s and
 * the spaces after them.  Used to find where the command starts in
 * "JOB <id> <timeout> <priority> <cmd>" and in journal SUBMIT lines.
 * Returns a pointer to the terminating NUL if s has fewer than n tokens.
 */
const char *proto_skip_tokens(const char *s, int n);

/*
 * proto_parse_int(s, out)
 * Parse s as a whole decimal integer ("10" yes; "10abc", "", "abc" no).
 * Returns 0 and stores the value on success, -1 otherwise.
 */
int proto_parse_int(const char *s, int *out);

#endif /* PROTOCOL_H */