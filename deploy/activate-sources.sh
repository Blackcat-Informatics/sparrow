#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Activate a group of sources one after the other: enable and start the unit that delivers a source,
# wait until the store holds a record of that source received since that start, and go on. At the
# first source without one, stop: no later unit is enabled or started. README.md, "Activate the
# sources", describes the procedure.
# Exit 0: each source has a record. 1: a source has none, and the last lines name it and the sources
# that were not activated. 2: refused before any unit was started.
set -euo pipefail
umask 022

if (($# == 1)) && [[ $1 == -h || $1 == --help ]]; then
    cat <<'USAGE'
Usage: deploy/activate-sources.sh [--user] [--socket PATH] [--wait SECONDS] SOURCE=UNIT...

Enable and start each UNIT in the order given, and wait for a record of its SOURCE in the store
before the next one. Several sources can name one unit, such as a shipper's timer.

  --user          the units belong to the calling account's service manager (default: the system's)
  --socket PATH   the store's private or query socket (default: socket_path of the daemon's configuration)
  --wait SECONDS  how long to wait for the record of one source (default: 600)

A source must write a record during the wait. For one that is quiet, make its program write a line.
USAGE
    exit 0
fi

refuse() {
    printf '%s: %s; no unit was started\n' "${0##*/}" "$*" >&2
    exit 2
}
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

MANAGER=(systemctl) SOCKET='' WAIT=600
while (($#)); do
    case $1 in
        --user) MANAGER=(systemctl --user); shift ;;
        --socket | --wait)
            [[ -n ${2:-} ]] || refuse "$1 needs a value"
            if [[ $1 == --socket ]]; then SOCKET=$2; else WAIT=$2; fi
            shift 2 ;;
        -*) refuse "unknown argument $1 (see --help)" ;;
        *) break ;;
    esac
done
(($#)) || refuse "name at least one SOURCE=UNIT (see --help)"
[[ $WAIT =~ ^[1-9][0-9]{0,5}$ ]] || refuse "--wait takes a number of seconds, not $WAIT"
POLL_SECONDS=${SPARROW_POLL_SECONDS:-5}
WORK=$(mktemp -d)
trap 'rm -rf -- "$WORK"' EXIT

SOURCES=() UNITS=()
for pair in "$@"; do
    [[ $pair == ?*=?* && ${pair#*=} != *=* ]] || refuse "$pair is not SOURCE=UNIT"
    SOURCES+=("${pair%%=*}") UNITS+=("${pair#*=}")
done
[[ -n $SOCKET ]] || SOCKET=$(config_value socket_path) || refuse "give --socket"

# The instant now, with milliseconds: a record received in the same second, but before a start,
# proves nothing.
instant() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }

# held SOURCE SINCE: succeeds when the store holds a record of SOURCE received since SINCE, fails
# with 1 when it holds none and with 2, with the reason in ERROR, when it gives no complete answer.
held() {
    local page before rows
    before=$(date -u -d '+2 seconds' +%Y-%m-%dT%H:%M:%SZ)
    if ! page=$(timeout "$STATUS_SECONDS" "$CLI_LINK" "$SOCKET" records --source "$1" \
        --received-from "$2" --received-before "$before" --scan-budget 100000 --page-size 1 2>"$WORK/error") \
        || ! rows=$(python3 -I -c 'import json,sys; v = json.load(sys.stdin); print(len(v["rows"]) or ("more" if v["page"]["has_more"] else 0))' <<<"$page" 2>/dev/null); then
        ERROR=$(tail -n 3 -- "$WORK/error")
        ERROR=${ERROR:-no usable answer within $STATUS_SECONDS s}
        return 2
    fi
    if [[ $rows == more ]]; then
        ERROR='the search ended at its scan budget'
        return 2
    fi
    ((rows > 0))
}

for n in "${!SOURCES[@]}"; do
    [[ $("${MANAGER[@]}" show -p LoadState --value "${UNITS[n]}") == loaded ]] \
        || refuse "${UNITS[n]}, for the source ${SOURCES[n]}, is not a unit that ${MANAGER[*]} can load"
    answer=0; held "${SOURCES[n]}" "$(instant)" || answer=$?
    ((answer != 2)) || refuse "the store does not answer a search for ${SOURCES[n]}: $ERROR"
done

# stop_at N REASON: name the source and unit N and what was left out.
stop_at() {
    local n=$1 rest
    rest=("${SOURCES[@]:n+1}")
    printf '%s: STOPPED at the source %s: %s\n' "${0##*/}" "${SOURCES[n]}" "$2" >&2
    printf '%s: %s is %s and was left as it is\n' "${0##*/}" "${UNITS[n]}" \
        "$("${MANAGER[@]}" show -p ActiveState --value "${UNITS[n]}" || true)" >&2
    printf '%s: not activated: %s\n' "${0##*/}" "${rest[*]:-none}" >&2
    exit 1
}

# Each unit's records count from its own start: before it, another writer or a unit that already ran
# can have sent one. Sources that share a unit share its start, because one pass can deliver them all.
declare -A STARTED
for n in "${!SOURCES[@]}"; do
    : "${STARTED[${UNITS[n]}]:=$(instant)}"
    since=${STARTED[${UNITS[n]}]}
    "${MANAGER[@]}" enable --now "${UNITS[n]}" || stop_at "$n" "${UNITS[n]} could not be enabled and started"
    deadline=$((SECONDS + WAIT))
    while true; do
        answer=0; ERROR=''; held "${SOURCES[n]}" "$since" || answer=$?
        ((answer != 0)) || break
        ((SECONDS < deadline)) || stop_at "$n" "no record received since $since after a wait of $WAIT s${ERROR:+; the last search failed: $ERROR}"
        sleep "$POLL_SECONDS"
    done
    note "${SOURCES[n]}: the store holds a record received since the start of ${UNITS[n]} at $since"
done
note "all ${#SOURCES[@]} sources have a record"
