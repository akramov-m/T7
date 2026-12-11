/*
 * protocol.c - Low-level wire-protocol helpers.
 *
 * These routines handle the byte stream underneath every protocol message:
 * reading '\n'-terminated lines, writing lines, and sending/receiving exact
 * byte counts (used for the length-prefixed FETCH and REPORT payloads).
 *
 * TCP is a stream protocol: one write() does not correspond to one read(),
 * and a single read() may return a partial line.  These helpers loop until
 * the requested number of bytes has been transferred or an error occurs.
 */

#include "protocol.h"

#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/*
 * proto_read_line - read one '\n'-terminated line from fd.
 *
 * Reads byte-by-byte (simple and correct for a line protocol).  Stops at the
 * first '\n', which is consumed and discarded.  The buffer is NUL-terminated.
 *
 * Returns:
 *   >0  number of bytes stored (not counting the NUL)
 *   =0  clean end-of-file (no bytes read)
 *   -1  error (errno set)
 */
ssize_t proto_read_line(int fd, char *buf, size_t size)
{
    size_t n = 0;
    char c;

    if (size == 0)
        return -1;

    while (n < size - 1) {
        ssize_t r = read(fd, &c, 1);
        if (r == 1) {
            if (c == '\n') {
                buf[n] = '\0';
                return (ssize_t)n;
            }
            buf[n++] = c;
        } else if (r == 0) {
            /* EOF: if we have partial data, return it; otherwise 0. */
            if (n > 0) {
                buf[n] = '\0';
                return (ssize_t)n;
            }
            return 0;
        } else {
            if (errno == EINTR)
                continue;
            return -1;
        }
    }

    /* Buffer full: NUL-terminate and return. */
    buf[n] = '\0';
    return (ssize_t)n;
}

/*
 * proto_write_line - write buf + '\n' to fd, guaranteeing all bytes go out.
 */
int proto_write_line(int fd, const char *buf)
{
    size_t len = strlen(buf);
    char *line = (char *)malloc(len + 1 + 1);  /* buf + '\n' + NUL (for safety) */
    if (!line)
        return -1;

    memcpy(line, buf, len);
    line[len] = '\n';
    line[len + 1] = '\0';

    int ret = proto_send_all(fd, line, len + 1);
    free(line);
    return ret;
}

/*
 * proto_send_all - send exactly len bytes over fd.
 */
int proto_send_all(int fd, const void *buf, size_t len)
{
    const char *p = (const char *)buf;
    size_t sent = 0;

    while (sent < len) {
        ssize_t r = send(fd, p + sent, len - sent, 0);
        if (r > 0) {
            sent += (size_t)r;
        } else if (r == 0) {
            return -1;  /* unexpected EOF on send */
        } else {
            if (errno == EINTR)
                continue;
            return -1;
        }
    }
    return 0;
}

/*
 * proto_recv_all - receive exactly len bytes from fd into buf.
 */
int proto_recv_all(int fd, void *buf, size_t len)
{
    char *p = (char *)buf;
    size_t got = 0;

    while (got < len) {
        ssize_t r = recv(fd, p + got, len - got, 0);
        if (r > 0) {
            got += (size_t)r;
        } else if (r == 0) {
            return -1;  /* EOF before receiving all bytes */
        } else {
            if (errno == EINTR)
                continue;
            return -1;
        }
    }
    return 0;
}

/*
 * proto_skip_tokens - skip n space-separated tokens (see protocol.h).
 */
const char *proto_skip_tokens(const char *s, int n)
{
    while (*s == ' ')
        s++;
    for (int i = 0; i < n; i++) {
        while (*s && *s != ' ')
            s++;
        while (*s == ' ')
            s++;
    }
    return s;
}

/*
 * proto_parse_int - strict decimal integer parse (see protocol.h).
 */
int proto_parse_int(const char *s, int *out)
{
    char *end;
    long v;

    if (s == NULL || *s == '\0')
        return -1;
    errno = 0;
    v = strtol(s, &end, 10);
    if (errno != 0 || *end != '\0' || v < INT_MIN || v > INT_MAX)
        return -1;
    *out = (int)v;
    return 0;
}
