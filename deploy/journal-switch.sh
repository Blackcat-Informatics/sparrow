#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Switch the journal forwarder, sparrow-journal@system.service, to a kept forwarder image, or roll back
# to the previous one. deploy/restart.sh switches only the daemon, so the forwarder keeps its image
# until this script moves it. The unit is stopped, the links are switched and the unit is started,
# also when it was stopped or failing before. The forwarder's cursor and spool are not written here.
# The new image must stay up on one process, deliver entries between two reports of its counts, and keep
# its cursor at or after the position it had. Otherwise the old image is started again. Exit 0: the requested image
# runs. 3: the switch failed and the old image runs again. 1: refused before the stop, or the last line
# states what is left and names the recovery step (RECOVERY.md, "Forwarder image").
set -euo pipefail
umask 022

if (($# == 1)) && [[ $1 == -h || $1 == --help ]]; then
    cat <<'USAGE'
Usage: deploy/journal-switch.sh [--rev REV]
       deploy/journal-switch.sh --rollback

Without --rollback, switch sparrow-journal@system.service to the forwarder image for REV (default: the
newest sparrow-journal image in ./bin), keeping the current one as the rollback. With --rollback, switch
back to the previous one. Exit 0: the requested image runs. 3: the switch failed and the old image runs
again. 1: refused before the stop, or the last line states what is left.
USAGE
    exit 0
fi
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

JOURNAL_UNIT=${SPARROW_JOURNAL_UNIT:-sparrow-journal@system.service}
JOURNAL_CONFIG=${SPARROW_JOURNAL_CONFIG:-/etc/sparrow/journal.toml}
# The longest wait for a stop, and for the second report of the counts, a minute after the start.
JOURNAL_SECONDS=${SPARROW_JOURNAL_SECONDS:-120}
JOURNAL_LINK=$LIBEXEC/sparrow-journal
JOURNAL_PREVIOUS=$LIBEXEC/sparrow-journal.previous

MODE=forward REV=''
case ${1:-} in
    --rollback) MODE=rollback; shift ;;
    --rev) REV=${2:?--rev needs a revision}; shift 2 ;;
    '') ;;
    *) die "unknown argument $1 (see --help)" ;;
esac
(($# == 0)) || die "unexpected arguments: $*"

state_dir=$(sed -n 's/^state_dir[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' "$JOURNAL_CONFIG") \
    || die "cannot read $JOURNAL_CONFIG"
[[ -n $state_dir ]] || die "$JOURNAL_CONFIG names no state_dir"
cursor=$state_dir/system/cursor

property() {
    "${SYSTEMCTL[@]}" show -p "$1" --value "$JOURNAL_UNIT" || echo unknown
}

# One field of the journal cursor in the text given: s is the sequence series, i the number in it.
cursor_field() {
    tr ';' '\n' <<<"$2" | sed -n "s/^$1=//p"
}

# Whether cursor text $2 is at or after cursor text $1. Numbers are compared within one series, and the
# entry times across two.
not_behind() {
    local key=i old new
    [[ $(cursor_field s "$1") == "$(cursor_field s "$2")" ]] || key=t
    old=$(cursor_field $key "$1")
    new=$(cursor_field $key "$2")
    [[ $old =~ ^[0-9a-f]+$ && $new =~ ^[0-9a-f]+$ ]] && ((16#$new >= 16#$old))
}

# Stop the unit whatever its state. A stop that ends in failed has ended too.
stop_unit() {
    local deadline=$((SECONDS + JOURNAL_SECONDS)) now
    "${SYSTEMCTL[@]}" stop "$JOURNAL_UNIT" || true
    while now=$(property ActiveState); [[ $now != inactive && $now != failed ]]; do
        ((SECONDS < deadline)) || return 1
        sleep 1 || true
    done
}

# One number of a counts line.
count_field() {
    sed -n "s/.*\"$1\":\([0-9][0-9]*\).*/\1/p" <<<"$2"
}

# Start the forwarder and check it. On failure `why` states what was wrong. The forwarder logs its counts
# as it starts, before it has sent anything, and then once a minute: only a later report shows whether
# the daemon takes its entries. The lines are selected by process, so an earlier one's do not count.
bring_up() {
    local started pid from counts='' first last after
    "${SYSTEMCTL[@]}" reset-failed "$JOURNAL_UNIT" || true
    started=$(date +%s)
    "${SYSTEMCTL[@]}" start "$JOURNAL_UNIT" || { why="the unit did not start"; return 1; }
    pid=$(property MainPID)
    from=$SECONDS
    while :; do
        [[ $(property ActiveState) == active && $(property MainPID) == "$pid" ]] \
            || { why="the forwarder did not stay up"; return 1; }
        counts=$(journalctl "_PID=$pid" --since "@$started" -o cat --no-pager | grep '"held":') || counts=''
        [[ $counts != *$'\n'* ]] || break
        ((SECONDS - from < JOURNAL_SECONDS)) \
            || { why="the forwarder did not log its counts twice in $JOURNAL_SECONDS s"; return 1; }
        sleep 1 || true
    done
    first=$(head -n 1 <<<"$counts")
    last=$(tail -n 1 <<<"$counts")
    note "forwarder counts: $last"
    [[ $last == *'"held":null'* ]] || { why="the forwarder is holding its events"; return 1; }
    [[ $(count_field spool_bytes "$last") == 0 ]] \
        || (($(count_field confirmed "$last") > $(count_field confirmed "$first"))) \
        || { why="the daemon confirmed no entry between two reports"; return 1; }
    [[ -e $cursor || -n $cursor_before ]] || return 0
    after=$(cat -- "$cursor") || { why="the cursor is gone"; return 1; }
    [[ -z $cursor_before ]] || not_behind "$cursor_before" "$after" \
        || { why="the cursor is behind the position it had"; return 1; }
    note "last forwarded entry: $(journalctl --cursor="$after" -n 1 -o short-iso --no-pager | tail -n 1)" || true
}

# Run a function in a subshell that stops at its first error, and set `status` to its exit status.
# As the condition of an `if`, the function would run on past an error.
attempt() {
    set +e
    (set -e; "$@")
    status=$?
    set -e
}

# Point the links at the new pair: the old image becomes the rollback.
# shellcheck disable=SC2329  # attempt runs it
switch_links() {
    swap_link "$JOURNAL_PREVIOUS" "$old"
    swap_link "$JOURNAL_LINK" "${image##*/}"
}

# Put the rollback link back as it was.
# shellcheck disable=SC2329  # attempt runs it
restore_previous() {
    if [[ -n $old_previous ]]; then
        swap_link "$JOURNAL_PREVIOUS" "$old_previous"
    else
        rm -f -- "$JOURNAL_PREVIOUS"
    fi
}

# Put the links back, start the old image and end the script.
return_to_old() {
    local reason=$1
    stop_unit || die "$reason, and $JOURNAL_UNIT did not stop; it is $(property ActiveState) (RECOVERY.md, \"Forwarder image\")"
    attempt restore_previous
    ((status == 0)) || note "sparrow-journal.previous could not be restored"
    attempt swap_link "$JOURNAL_LINK" "$old"
    [[ $(readlink -- "$JOURNAL_LINK") == "$old" ]] \
        || die "$reason, and the links could not be restored; $JOURNAL_UNIT is stopped (RECOVERY.md, \"Forwarder image\")"
    if bring_up; then
        note "$reason; $old runs again"
        exit 3
    fi
    die "$reason, and $old does not come up: $why; $JOURNAL_UNIT is $(property ActiveState) (RECOVERY.md, \"Forwarder image\")"
}

if [[ $MODE == rollback ]]; then
    previous=$(readlink -- "$JOURNAL_PREVIOUS") || die "no previous forwarder image to roll back to"
    image=$LIBEXEC/$previous
    note "rolling back to $previous"
else
    if [[ -n $REV ]]; then
        image=$(find "$SPARROW_BIN" -maxdepth 1 -type f -name "sparrow-journal-schema*-$REV" | head -n 1)
    else
        image=$(find "$SPARROW_BIN" -maxdepth 1 -type f -name 'sparrow-journal-schema*-*' -printf '%T@ %p\n' \
            | sort -n | tail -n 1 | cut -d' ' -f2-)
    fi
    [[ -n $image ]] || die "no sparrow-journal image${REV:+ for $REV} in $SPARROW_BIN; run make install-bin"
fi
verify_image "$image" 'usage: sparrow-journal'
new=${image##*/}
old=$(readlink -- "$JOURNAL_LINK" || true)
old_previous=$(readlink -- "$JOURNAL_PREVIOUS" || true)
[[ -n $old ]] || die "no forwarder image is linked at $JOURNAL_LINK; install the forwarder first"
[[ $old != "$new" ]] || die "$JOURNAL_UNIT is on $new already and is $(property ActiveState)"
cursor_before=''
[[ ! -e $cursor ]] || cursor_before=$(cat -- "$cursor") || die "cannot read $cursor"
if [[ $MODE != rollback ]]; then
    image=$(install_image "$image") || die "could not place $new in $LIBEXEC"
fi

# From the stop on, the script runs to its outcome: a lost terminal, a closed pipe and Ctrl-C do not
# leave the unit stopped.
trap '' HUP INT PIPE
trap : TERM
stop_unit || die "$JOURNAL_UNIT did not stop; it is $(property ActiveState), and its image is unchanged (RECOVERY.md, \"Forwarder image\")"
attempt switch_links
((status == 0)) || return_to_old "the forwarder image links could not be switched to $new"
bring_up || return_to_old "$new did not come up: $why"
note "$JOURNAL_UNIT runs $new; the rollback is $old (deploy/journal-switch.sh --rollback)"
