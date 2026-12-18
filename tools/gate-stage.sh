#!/usr/bin/env bash
# Run one gate stage and print a single line that states its UTC start and end, wall seconds and
# exit status. The stage's own exit status is the script's exit status.
#
# Usage: tools/gate-stage.sh NAME COMMAND [ARGS...]
set -u

if [[ $# -lt 2 ]]; then
    echo "usage: tools/gate-stage.sh NAME COMMAND [ARGS...]" >&2
    exit 2
fi

name=$1
shift
start=$(date -u +%Y-%m-%dT%H:%M:%SZ)
t0=$(date +%s.%N)
"$@"
code=$?
t1=$(date +%s.%N)
end=$(date -u +%Y-%m-%dT%H:%M:%SZ)
wall=$(awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.1f", b - a }')
echo "gate-stage: ${name} start=${start} end=${end} wall=${wall}s exit=${code}"
exit "$code"
