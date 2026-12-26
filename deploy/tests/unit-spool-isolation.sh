#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks that two units spooled by deploy/libexec/sparrow-unit-spool from one journal stay apart when one of
# them is killed and started again, and that a spool started after a reset holds only later lines.
#
# journalctl is replaced by a test double that selects by --unit, --after-cursor and --since=@SECONDS. mv, which
# the program uses only to move a cursor into place, is replaced by one that can kill the program's process group
# with SIGKILL just before or just after a chosen move, so each interruption falls at an exact record. Prints
# PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
script=$here/../libexec/sparrow-unit-spool
work=$(mktemp -d "${TMPDIR:-/tmp}/unit-spool-isolation.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
fail() { printf 'unit-spool-isolation: FAIL: %s\n' "$*" >&2; exit 1; }

mkdir -p "$work/bin"
cat > "$work/bin/journalctl" <<'DOUBLE'
#!/usr/bin/env bash
unit= after= since=0
for arg in "$@"; do
    case $arg in
        --unit=*) unit=${arg#*=} ;;
        --after-cursor=*) after=${arg#*=} ;;
        --since=@*) since=${arg#*=@} ;;
        --output=json | --follow | --no-pager | --lines=all) ;;
        *) printf 'journalctl double: unexpected argument %s\n' "$arg" >&2; exit 2 ;;
    esac
done
exec jq -c --arg unit "$unit" --arg after "$after" --argjson since "$since" '
select(._SYSTEMD_UNIT == $unit or .UNIT == $unit)
| select($after == "" or .__CURSOR > $after)
| select((.__REALTIME_TIMESTAMP | tonumber) >= $since * 1000000)' "$JOURNAL_FIXTURE"
DOUBLE
cat > "$work/bin/mv" <<'DOUBLE'
#!/usr/bin/env bash
if [[ -n ${KILL_AT_MOVE:-} ]]; then
    printf 'move\n' >> "$KILL_COUNT"
    if (( $(wc -l < "$KILL_COUNT") == KILL_AT_MOVE )); then
        [[ $KILL_WHEN == before ]] || "$REAL_MV" "$@"
        kill -KILL 0
    fi
fi
exec "$REAL_MV" "$@"
DOUBLE
chmod +x "$work/bin/journalctl" "$work/bin/mv"
REAL_MV=$(command -v mv)
export REAL_MV PATH=$work/bin:$PATH JOURNAL_FIXTURE=$work/journal.jsonl SPARROW_UNIT_SPOOL_OWN_LINES=keep

# Forty entries, one a second: the units take turns, and every fourth pair is written by the service manager.
# The second unit's name extends the first one's.
units=(example-sync.service example-sync-desktop.service)
base=1795785000
jq -nc --argjson base "$base" --args '
range(40) as $i
| $ARGS.positional[$i % 2] as $unit
| {__CURSOR: "s=fixture;i=\(100 + $i)", __REALTIME_TIMESTAMP: "\(($base + $i) * 1000000)", PRIORITY: "6"}
  + if ($i / 2 | floor) % 4 == 3
    then {MESSAGE: "manager notice \($i)", UNIT: $unit, _SYSTEMD_UNIT: "init.scope", _COMM: "systemd"}
    else {MESSAGE: "own line \($i)", _SYSTEMD_UNIT: $unit, _COMM: "example"} end' "${units[@]}" > "$JOURNAL_FIXTURE"

records() { cat -- "$1"/unit-spool-*.jsonl; }
# spool RUN UNIT runs the program for UNIT with the spool and cursor of RUN.
spool() { bash "$script" "$2" "$work/$1/$2" "$work/$1/$2.cursor"; }
# labels DIR prints how many records DIR holds for each unit and source.
labels() { records "$1" | jq -r '"\(.unit) \(.source)"' | sort | uniq -c | sed 's/^ *//'; }
expected_labels() { printf '5 %s systemd-manager\n15 %s systemd-unit\n' "$1" "$1"; }

# Without an interruption each spool holds its own unit's twenty lines, under that unit's name only.
for unit in "${units[@]}"; do
    spool whole "$unit"
    [[ $(labels "$work/whole/$unit") == "$(expected_labels "$unit")" ]] || fail "wrong counts or labels for $unit"
done

# With the default, only the five manager lines of each unit are spooled.
for unit in "${units[@]}"; do
    (unset SPARROW_UNIT_SPOOL_OWN_LINES; spool default "$unit")
    [[ $(labels "$work/default/$unit") == "5 $unit systemd-manager" ]] || fail "the default kept lines of the process of $unit"
done

# The first unit is killed at its eighth record while the second one runs to its end. A kill before the cursor
# moves repeats that one record on the next start; a kill after it repeats none. The second spool never changes.
first=${units[0]} second=${units[1]}
for when in before after; do
    rc=0
    { KILL_AT_MOVE=8 KILL_WHEN=$when KILL_COUNT=$work/$when.moves \
        setsid --wait bash "$script" "$first" "$work/$when/$first" "$work/$when/$first.cursor"; } 2>/dev/null || rc=$?
    [[ $rc -eq 137 ]] || fail "the program was not killed $when the move (exit $rc)"
    [[ $(records "$work/$when/$first" | wc -l) -eq 8 ]] || fail "a kill $when the move did not leave eight records"
    spool "$when" "$second"
    cp -R -- "$work/$when/$second" "$work/$when/second.before"
    cp -- "$work/$when/$second.cursor" "$work/$when/second.cursor.before"

    spool "$when" "$first"
    records "$work/whole/$first" > "$work/$when/expected"
    [[ $when == after ]] || sed -i 8p "$work/$when/expected"
    cmp -s <(records "$work/$when/$first") "$work/$when/expected" || fail "a restart after a kill $when the move lost, moved or repeated a record"
    diff -r "$work/$when/second.before" "$work/$when/$second" >/dev/null || fail "the restart of $first changed the spool of $second"
    cmp -s "$work/$when/second.cursor.before" "$work/$when/$second.cursor" || fail "the restart of $first moved the cursor of $second"
    cmp -s <(records "$work/$when/$second") <(records "$work/whole/$second") || fail "the kill of $first changed the records of $second"
done

# A reset: the spool and cursor are new and the backfill begins at the reset. No earlier line is spooled, also when
# the first start is killed before it has a cursor and the backfill runs again.
reset=$((base + 20))
export SPARROW_UNIT_SPOOL_SINCE=@$reset
for unit in "${units[@]}"; do
    spool reset "$unit"
    cmp -s <(records "$work/reset/$unit") <(records "$work/whole/$unit" | jq -c "select(.realtime_usec >= $reset * 1000000)") \
        || fail "the spool of $unit after a reset is not the lines from the reset on"
    [[ $(records "$work/reset/$unit" | wc -l) -eq 10 ]] || fail "the spool of $unit after a reset does not hold ten lines"
done
rc=0
{ KILL_AT_MOVE=1 KILL_WHEN=before KILL_COUNT=$work/reset.moves \
    setsid --wait bash "$script" "$first" "$work/again/$first" "$work/again/$first.cursor"; } 2>/dev/null || rc=$?
[[ $rc -eq 137 && ! -e $work/again/$first.cursor ]] || fail "the first start was not killed before it had a cursor"
spool again "$first"
cmp -s <(records "$work/again/$first") <(records "$work/reset/$first"; records "$work/reset/$first") \
    || fail "a repeated backfill is not the lines from the reset on, twice"

printf 'PASS\n'
