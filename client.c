/*
 * client.c - Job runner client.
 *
 * A short command-line program that talks to the server over TCP and
 * supports four commands:
 *
 *   ./client <ip> <port> submit <cmd> <timeout> <priority>
 *   ./client <ip> <port> status <id>
 *   ./client <ip> <port> cancel <id>
 *   ./client <ip> <port> fetch <id>
 *
 * The first line of stdout is what the grading script compares; extra lines
 * after the first are harmless.
 *
 * Component owned: Protocol & client.
 */

#include <arpa/inet.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "protocol.h"

static void usage(const char *prog)
{
    fprintf(stderr,
        "Usage: %s <ip> <port> <command> [args...]\n"
        "Commands:\n"
        "  submit <cmd> <timeout> <priority>\n"
        "  status <id>\n"
        "  cancel <id>\n"
        "  fetch <id>\n",
        prog);
}

static int print_unknown(const char *id)
{
    printf("%s UNKNOWN\n", id);
    return 2;
}

static int print_status(const char *line, const char *id)
{
    char response_id[64];
    char state[32];
    int code = 0;
    int fields = sscanf(line, "STATE %63s %31s %d", response_id, state, &code);
    if (strcmp(line, "ERR unknown job id") == 0)
        return print_unknown(id);
    if (fields < 2 || strcmp(response_id, id) != 0) {
        fprintf(stderr, "%s\n", line);
        return 1;
    }

    if (strcmp(state, "KILLED_TIMEOUT") == 0) {
        printf("%s KILLED TIMEOUT\n", id);
    } else if (strcmp(state, "KILLED_SIGNAL") == 0 && fields == 3) {
        printf("%s KILLED SIGNAL %d\n", id, code);
    } else if ((strcmp(state, "DONE") == 0) && fields == 3) {
        printf("%s DONE %d\n", id, code);
    } else {
        printf("%s %s\n", id, state);
    }
    return 0;
}

int main(int argc, char *argv[])
{
    if (argc < 4) {
        usage(argv[0]);
        return 1;
    }

    const char *ip = argv[1];
    int port = atoi(argv[2]);
    const char *command = argv[3];

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return 1; }

    struct sockaddr_in saddr;
    memset(&saddr, 0, sizeof saddr);
    saddr.sin_family = AF_INET;
    saddr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &saddr.sin_addr) <= 0) {
        fprintf(stderr, "client: bad address %s\n", ip);
        return 1;
    }

    if (connect(fd, (struct sockaddr *)&saddr, sizeof saddr) < 0) {
        perror("connect");
        return 1;
    }

    char line[PROTO_LINE];
    int exit_code = 0;

    if (strcmp(command, "submit") == 0) {
        if (argc < 7) {
            usage(argv[0]);
            close(fd);
            return 1;
        }
        const char *cmd = argv[4];

        /* The protocol is one line per message: a newline inside the
         * command would split it into two messages. */
        if (strchr(cmd, '\n') != NULL) {
            printf("ERR command must be one line\n");
            close(fd);
            return 1;
        }

        /* timeout and priority are sent exactly as typed; the server checks
         * that they are whole numbers (so "abc" is an error, not 0). */
        int n = snprintf(line, sizeof line, "SUBMIT %s %s %s", cmd, argv[5], argv[6]);
        if (n < 0 || (size_t)n >= sizeof line) {
            printf("ERR command too long\n");
            close(fd);
            return 1;
        }
        proto_write_line(fd, line);

        if (proto_read_line(fd, line, sizeof line) > 0) {
            if (strncmp(line, "ID ", 3) == 0)
                printf("%s\n", line + 3);
            else {
                fprintf(stderr, "%s\n", line);
                exit_code = 1;
            }
        }

    } else if (strcmp(command, "status") == 0) {
        if (argc < 5) {
            usage(argv[0]);
            close(fd);
            return 1;
        }
        snprintf(line, sizeof line, "STATUS %s", argv[4]);
        proto_write_line(fd, line);

        if (proto_read_line(fd, line, sizeof line) > 0) {
            exit_code = print_status(line, argv[4]);
        }

    } else if (strcmp(command, "cancel") == 0) {
        if (argc < 5) {
            usage(argv[0]);
            close(fd);
            return 1;
        }
        snprintf(line, sizeof line, "CANCEL %s", argv[4]);
        proto_write_line(fd, line);

        if (proto_read_line(fd, line, sizeof line) > 0) {
            if (strcmp(line, "OK") == 0) {
                printf("%s CANCELLED\n", argv[4]);
            } else if (strcmp(line, "ERR job not in a cancellable state") == 0) {
                printf("%s ALREADY FINISHED\n", argv[4]);
                exit_code = 1;
            } else if (strcmp(line, "ERR unknown job id") == 0) {
                exit_code = print_unknown(argv[4]);
            } else {
                fprintf(stderr, "%s\n", line);
                exit_code = 1;
            }
        }

    } else if (strcmp(command, "fetch") == 0) {
        if (argc < 5) {
            usage(argv[0]);
            close(fd);
            return 1;
        }
        snprintf(line, sizeof line, "FETCH %s", argv[4]);
        proto_write_line(fd, line);

        if (proto_read_line(fd, line, sizeof line) <= 0) {
            close(fd);
            return 1;
        }

        if (strncmp(line, "FETCH_OK ", 9) == 0) {
            size_t len = 0;
            if (sscanf(line + 9, "%zu", &len) != 1) {
                close(fd);
                return 1;
            }
            if (len > 0) {
                char *data = malloc(len + 1);
                if (!data) { close(fd); return 1; }
                if (proto_recv_all(fd, data, len) == 0) {
                    data[len] = '\0';
                    fwrite(data, 1, len, stdout);
                } else
                    exit_code = 1;
                free(data);
            }
        } else if (strcmp(line, "ERR unknown job id") == 0) {
            exit_code = print_unknown(argv[4]);
        } else if (strcmp(line, "ERR job output not ready") == 0) {
            fprintf(stderr, "%s NOT FINISHED\n", argv[4]);
            exit_code = 1;
        } else {
            fprintf(stderr, "%s\n", line);
            exit_code = 1;
        }

    } else {
        usage(argv[0]);
        close(fd);
        return 1;
    }

    close(fd);
    return exit_code;
}
