# Makefile - Job runner term project (SOC 3010 Operating Systems)
#
# `make` in the root builds server, worker and client on a fresh Ubuntu.
#
# Components:
#   server  - job queue, scheduler (FIFO), journal durability, client + worker handling
#   worker  - fork/exec /bin/sh -c, pipe output capture, timeout kill, no zombies
#   client  - submit/status/cancel/fetch CLI
#
# journal.h is the given file from eClass and must remain unchanged (it lives
# in src/ and is #include'd by server.c).

CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -g
LDFLAGS = -pthread

SRCDIR = src
TARGETS = server worker client

.PHONY: all clean test run

all: $(TARGETS)

server: $(SRCDIR)/server.c $(SRCDIR)/protocol.c $(SRCDIR)/protocol.h \
        $(SRCDIR)/job.c $(SRCDIR)/job.h $(SRCDIR)/journal.h
	$(CC) $(CFLAGS) -o $@ $(SRCDIR)/server.c $(SRCDIR)/protocol.c $(SRCDIR)/job.c $(LDFLAGS)

worker: $(SRCDIR)/worker.c $(SRCDIR)/protocol.c $(SRCDIR)/protocol.h $(SRCDIR)/job.h
	$(CC) $(CFLAGS) -o $@ $(SRCDIR)/worker.c $(SRCDIR)/protocol.c $(LDFLAGS)

client: $(SRCDIR)/client.c $(SRCDIR)/protocol.c $(SRCDIR)/protocol.h
	$(CC) $(CFLAGS) -o $@ $(SRCDIR)/client.c $(SRCDIR)/protocol.c $(LDFLAGS)

clean:
	rm -f $(TARGETS)
	rm -rf out jobs.log

# Self-check: our own tests (server and worker in two temp folders).
test: all
	bash tests/run_rows.sh
	bash tests/concurrency.sh

# Run the built system locally (server + worker on localhost for a smoke test).
# Not a substitute for the two-machine fair demo, but useful for development.
run: all
	./server 5000 7 &
	sleep 0.5
	./worker 127.0.0.1 5000 1 &
	sleep 0.3
	./client 127.0.0.1 5000 submit "echo hello" 10 0
	sleep 1
	./client 127.0.0.1 5000 status T7-1
	./client 127.0.0.1 5000 fetch T7-1
	kill -TERM $$(pgrep -f "./server 5000") 2>/dev/null || true
	kill -TERM $$(pgrep -f "./worker 127.0.0.1 5000") 2>/dev/null || true