#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Switch the journal forwarder, sparrow-journal@system.service, to a kept forwarder image, or roll back
# to the previous one. deploy/restart.sh switches only the daemon, so the forwarder keeps its image
# until this script moves it. The forwarder's cursor and spool are under its state directory and are
# not touched: the stop keeps them, the start reads them, and the check refuses a cursor that is missing
# or shorter than it was. A new image that does not start is replaced by the old one, which is started
# again. Exit 0: the requested image runs. 3: the switch failed and the old image runs again. 1: refused
# before the stop, or the last line states what is left and names the recovery step (RECOVERY.md,
# "Forwarder image").
set -euo pipefail
umask 022

if (($# == 1)) && [[ $1 == -h || $1 == --help ]]; then
    cat <<'USAGE'
Usage: deploy/journal-switch.sh [--rev REV]
       deploy/journal-switch.sh --rollback

Without --rollback, switch sparrow-journal@system.service to the forwarder image for REV (default: the
newest sparrow-journal image in ./bin), keeping the current one as the rollback. With --rollback, switch
back to the previous one. Exit 0: the requested image runs. 3: the switch failed and the old image runs
again. 1: refused before the stop, or the last line states what is left and names the recovery step.
USAGE
    exit 0
fi
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

JOURNAL_UNIT=${SPARROW_JOURNAL_UNIT:-sparrow-journal@system.service}
JOURNAL_STATE=${SPARROW_JOURNAL_STATE:-/var/lib/sparrow-journal/system}
JOURNAL_SECONDS=${SPARROW_JOURNAL_SECONDS:-30}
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

journal_state() {
    "${SYSTEMCTL[@]}" show -p ActiveState --value "$JOURNAL_UNIT" || echo unknown
}

# The forwarder's cursor, as a size and whether it exists. A switch keeps both or moves the size forward.
cursor_size() {
    if [[ -f $JOURNAL_STATE/cursor ]]; then
        stat -c %s -- "$JOURNAL_STATE/cursor"
    else
        echo absent
    fi
}

# Wait until the unit is in the state given, for at most JOURNAL_SECONDS.
wait_for_state() {
    local want=$1 deadline=$((SECONDS + JOURNAL_SECONDS))
    while [[ $(journal_state) != "$want" ]] && ((SECONDS < deadline)); do
        sleep 1 || true
    done
    [[ $(journal_state) == "$want" ]]
}

if [[ $MODE == rollback ]]; then
    previous=$(readlink -- "$JOURNAL_PREVIOUS" 2>/dev/null) || die "no previous forwarder image to roll back to"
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
old=$(readlink -- "$JOURNAL_LINK" 2>/dev/null || true)
old_previous=$(readlink -- "$JOURNAL_PREVIOUS" 2>/dev/null || true)
[[ -n $old ]] || die "no forwarder image is linked at $JOURNAL_LINK; install the forwarder first"
[[ $old != "$new" ]] || die "$JOURNAL_UNIT already runs $new"
[[ $(journal_state) == active || $(journal_state) == inactive ]] \
    || die "$JOURNAL_UNIT is $(journal_state); it must be settled before its image is switched"
cursor_before=$(cursor_size)
if [[ $MODE != rollback ]]; then
    image=$(install_image "$image") || die "could not place $new in $LIBEXEC"
fi

# Point the links at the old pair and at the rollback it had.
restore_links() {
    swap_link "$JOURNAL_LINK" "$old"
    if [[ -n $old_previous ]]; then
        swap_link "$JOURNAL_PREVIOUS" "$old_previous"
    else
        rm -f -- "$JOURNAL_PREVIOUS"
    fi
}

# Start the forwarder and check that it runs on the link it should, and that its cursor is kept.
bring_up() {
    "${SYSTEMCTL[@]}" reset-failed "$JOURNAL_UNIT" 2>/dev/null || true
    "${SYSTEMCTL[@]}" start "$JOURNAL_UNIT"
    wait_for_state active || return 1
    [[ $(readlink -- "$JOURNAL_LINK") == "${image##*/}" ]] || return 1
    local now
    now=$(cursor_size)
    if [[ $cursor_before != absent ]]; then
        [[ $now != absent ]] && ((now >= cursor_before)) || return 1
    fi
}

# Stop the forwarder and put the links back; start the old image when the new one did not come up.
return_to_old() {
    local reason=$1
    if [[ $(journal_state) != inactive ]]; then
        "${SYSTEMCTL[@]}" stop "$JOURNAL_UNIT" || true
        wait_for_state inactive || die "$reason, and $JOURNAL_UNIT did not stop; it is $(journal_state) (RECOVERY.md, \"Forwarder image\")"
    fi
    restore_links
    if bring_up_old; then
        note "$reason; $old runs again"
        exit 3
    fi
    die "$reason, and $old does not come up; $JOURNAL_UNIT is $(journal_state) (RECOVERY.md, \"Forwarder image\")"
}

# Start the image the links name now, without the check of the new image's link.
bring_up_old() {
    "${SYSTEMCTL[@]}" reset-failed "$JOURNAL_UNIT" 2>/dev/null || true
    "${SYSTEMCTL[@]}" start "$JOURNAL_UNIT" || return 1
    wait_for_state active
}

if [[ $(journal_state) == inactive ]]; then
    note "$JOURNAL_UNIT is stopped; the new image is linked and not started"
    swap_link "$JOURNAL_PREVIOUS" "$old"
    swap_link "$JOURNAL_LINK" "${image##*/}"
    exit 0
fi

"${SYSTEMCTL[@]}" stop "$JOURNAL_UNIT" || true
wait_for_state inactive || die "$JOURNAL_UNIT did not stop; it is $(journal_state), and its image is unchanged (RECOVERY.md, \"Forwarder image\")"
if ! swap_link "$JOURNAL_PREVIOUS" "$old" || ! swap_link "$JOURNAL_LINK" "${image##*/}"; then
    restore_links
    return_to_old "the forwarder image links could not be switched to $new"
fi
if ! bring_up; then
    return_to_old "$new did not come up with its cursor kept"
fi
note "$JOURNAL_UNIT runs $new; the rollback is $old (deploy/journal-switch.sh --rollback)"
