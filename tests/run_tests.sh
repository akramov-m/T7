#!/bin/sh
# Grading entry point: run the complete project self-check suite.
set -eu
cd "$(dirname "$0")/.."
bash tests/run_rows.sh
bash tests/concurrency.sh
