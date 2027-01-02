#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Replace the running image with a kept one, or roll back to the previous image. The candidate is
# installed and verified while the old daemon still runs; the stop goes through the drain; the
# image the links named becomes the rollback (.previous). After the start the daemon must answer
# status, the ingest socket must accept a connection and the store identity must be the one the old
# daemon reported. When the old daemon does not stop cleanly or the links cannot be switched, the
# script starts the old image again. When the new image does not get there, with --rollback too, the
# script goes back to the old image if both have the same schema. An image of a higher schema may have upgraded the store's format, which
# the old image cannot read, so that switch is never undone here (RECOVERY.md, "Rollback"). An image
# that does not support the store's segment files is never started, by --rollback either. A daemon
# that reports another store identity is stopped and nothing is started. A daemon that waits for a
# condition such as free space keeps running (RECOVERY.md, "Start waiting").
# Exit 0: the requested image runs. 3: the switch failed and the old image runs again. 1: refused
# before the stop, or the outcome is in the last line and needs the operator.
set -euo pipefail
umask 022

if (($# == 1)) && [[ $1 == -h || $1 == --help ]]; then
    cat <<'USAGE'
Usage: deploy/restart.sh [--rev REV]
       deploy/restart.sh --rollback

Without --rollback, restart sparrow.service on the image pair for REV (default: the newest pair in
./bin), keeping the current pair as the rollback. With --rollback, swap back to the previous pair.

Exit 0: the requested image runs. 3: the switch failed and the old image runs again. 1: refused
before the stop, or the last line states what is left and needs the operator.
USAGE
    exit 0
fi
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

MODE=forward REV=''
case ${1:-} in
    --rollback) MODE=rollback; shift ;;
    --rev) REV=${2:?--rev needs a revision}; shift 2 ;;
    '') ;;
    *) die "unknown argument $1 (see --help)" ;;
esac
(($# == 0)) || die "unexpected arguments: $*"
WORK=$(mktemp -d)
trap 'rm -rf -- "$WORK"' EXIT

if [[ $MODE == rollback ]]; then
    previous=$(readlink -- "$LIBEXEC/sparrowd.previous" 2>/dev/null) || die "no previous image to roll back to"
    daemon=$LIBEXEC/$previous
    cli=$LIBEXEC/$(readlink -- "$LIBEXEC/sparrow.previous")
    note "rolling back to $previous; an image cannot undo a store-format upgrade its successor made"
else
    images=$(select_images "$REV") || exit 1
    read -r daemon cli <<<"$images"
fi
require_settled
data=$(config_value data_dir)
data=$(realpath -e -- "$data") || die "configured store directory does not exist"
require_store_layout "$data"
# Read now, so a path that cannot be read is refused here and not taken for a failed image later.
ingest_socket_path >/dev/null || exit 1
# The checks run on the kept images before anything is installed, so a refusal changes nothing.
verify_image "$daemon" 'usage: sparrowd --config'
verify_image "$cli" 'usage: sparrow'
refuse_schema_downgrade "$daemon"
refuse_unread_segments "$daemon"
refuse_configuration "$daemon"
refuse_start_limit
if [[ $MODE != rollback ]]; then
    daemon=$(install_image "$daemon") || exit 1
    cli=$(install_image "$cli") || exit 1
fi

store=''
if unit_active; then
    # A unit that has just started (by systemd, say) may not answer yet.
    wait_ready
    store=$(status_json | status_field store_id)
    [[ $(readlink -- "$LIBEXEC/sparrowd") != "${daemon##*/}" ]] || note "already on ${daemon##*/}; restarting it"
fi
old_daemon=$(readlink -- "$LIBEXEC/sparrowd" 2>/dev/null || true)
old_cli=$(readlink -- "$LIBEXEC/sparrow" 2>/dev/null || true)
old_previous_daemon=$(readlink -- "$LIBEXEC/sparrowd.previous" 2>/dev/null || true)
old_previous_cli=$(readlink -- "$LIBEXEC/sparrow.previous" 2>/dev/null || true)

# Run a function in a subshell that stops at its first error, and set `status` to its exit status.
# As the condition of an `if`, the function would run on past an error.
attempt() {
    set +e
    (set -e; "$@")
    status=$?
    set -e
}

# The exit status of bring_up for a daemon that reports another store.
readonly OTHER_STORE=42

# Start the selected image, wait until it serves both sockets, compare the store and print the
# receipt. A daemon that stops answering on the way has not come up.
# shellcheck disable=SC2329  # attempt runs it
bring_up() {
    local now
    note "starting $SPARROW_UNIT on $(readlink -- "$LIBEXEC/sparrowd")"
    "${SYSTEMCTL[@]}" start "$SPARROW_UNIT"
    wait_ready
    wait_ingest
    if [[ -n $store ]]; then
        now=$(status_json | status_field store_id)
        if [[ $now != "$store" ]]; then
            note "store identity changed from $store to $now"
            exit "$OTHER_STORE"
        fi
    fi
    receipt
}

# Stop the unit whatever its state. A daemon that does not drain in time is killed by systemd. The
# stop goes on when its systemctl is killed, so the stop is asked for again until it has ended.
stop_unit() {
    local deadline=$((SECONDS + 150))
    "${SYSTEMCTL[@]}" stop "$SPARROW_UNIT" || true
    while [[ $(unit_state) == deactivating ]] && ((SECONDS < deadline)); do
        sleep 1 || true
        "${SYSTEMCTL[@]}" stop "$SPARROW_UNIT" || true
    done
    case $(unit_state) in
        inactive | failed) ;;
        *) die "$SPARROW_UNIT did not stop and is $(unit_state); stop it before anything else (RECOVERY.md, \"Rollback\")" ;;
    esac
}

# End the script for the outcomes that no other image can improve: another store, and a daemon that
# waits for a condition such as free space, which clears while it runs. IMAGE is the one that ran, and
# REASON is why an earlier step failed, if one did.
end_without_switch() {
    local image=$1 before=${2:+$2; } text
    if ((status == OTHER_STORE)); then
        stop_unit
        die "$before$image reports another store than $store; $SPARROW_UNIT is stopped (RECOVERY.md, \"Rollback\")"
    fi
    [[ $(unit_state) == active ]] || return 0
    text=$("${SYSTEMCTL[@]}" show -p StatusText --value "$SPARROW_UNIT")
    [[ $text != 'waiting to '* ]] \
        || die "$before$image runs and is $text; it proceeds by itself when that clears (RECOVERY.md, \"Start waiting\")"
}

# Point the links at the old pair and at the rollback it had.
# shellcheck disable=SC2329  # attempt runs it
restore_links() {
    swap_link "$LIBEXEC/sparrowd" "$old_daemon"
    swap_link "$LIBEXEC/sparrow" "$old_cli"
    if [[ -n $old_previous_daemon && -n $old_previous_cli ]]; then
        swap_link "$LIBEXEC/sparrowd.previous" "$old_previous_daemon"
        swap_link "$LIBEXEC/sparrow.previous" "$old_previous_cli"
    else
        rm -f -- "$LIBEXEC/sparrowd.previous" "$LIBEXEC/sparrow.previous"
    fi
}

# Start the image that ran before, which the links name, and end the script. REASON is why the switch
# failed. A daemon that does not serve in time is left to systemd: it can be replaying its log, and
# the unit retries a crash. It does not retry a daemon that refused to start.
return_to_old() {
    local reason=$1
    # The start limit counts the starts of the image that failed, not of the one started here.
    "${SYSTEMCTL[@]}" reset-failed "$SPARROW_UNIT" || true
    attempt bring_up
    if ((status == 0)); then
        note "$reason; $old_daemon runs again"
        exit 3
    fi
    end_without_switch "$old_daemon" "$reason"
    die "$reason, and $old_daemon does not serve; $SPARROW_UNIT is $(unit_state) on $old_daemon (RECOVERY.md, \"Rollback\")"
}

# Return the links to the old pair, then the unit to the state it had. The daemon's link decides
# which image starts, so a rollback link that cannot be restored does not keep the service down.
switch_back() {
    local reason=$1
    attempt restore_links
    [[ -n $old_daemon && $(readlink -- "$LIBEXEC/sparrowd") == "$old_daemon" ]] \
        || die "$reason, and the image links could not be restored; $SPARROW_UNIT is $(unit_state). Correct the cause, then name the image with deploy/start.sh --rev"
    ((status == 0)) || note "not every image link could be restored; check sparrow and .previous in $LIBEXEC"
    [[ -n $store ]] || die "$reason; the links name $old_daemon again, and $SPARROW_UNIT stays stopped as before"
    return_to_old "$reason"
}

new=${daemon##*/}
# From the stop on, the script runs to its outcome: a lost terminal, a closed pipe and Ctrl-C do not
# leave the unit stopped. SIGTERM has a handler and is not ignored, because a child inherits an
# ignored signal and `timeout` must still be able to end a CLI that hangs.
trap '' HUP INT PIPE
trap : TERM
attempt drain_stop
if ((status != 0)); then
    # The old daemon still runs when systemd could not stop it; drain_stop has said so.
    [[ $(unit_state) != active ]] || exit 1
    [[ -n $store ]] || die "$new was not started; $SPARROW_UNIT is $(unit_state)"
    # A restart of the same image goes on: the start below is the recovery.
    [[ $old_daemon == "$new" ]] || return_to_old "$new was not started, because $old_daemon did not stop cleanly"
fi
# The old daemon can have written its first segment of a newer version after the check above.
attempt refuse_unread_segments "$daemon"
if ((status != 0)); then
    [[ -n $store ]] || die "$new was not started, and $SPARROW_UNIT stays stopped as before"
    return_to_old "$new was not started"
fi
attempt select_current "$daemon" "$cli"
((status == 0)) || switch_back "the image links could not be switched to $new"
attempt bring_up
((status != 0)) || exit 0
end_without_switch "$new"
if [[ -z $old_daemon || -z $old_cli || $old_daemon == "$new" ]]; then
    die "$new did not come up, and this restart does not switch again; $SPARROW_UNIT is $(unit_state) (RECOVERY.md, \"Rollback\")"
fi
if [[ $(image_schema "$new") != "$(image_schema "$old_daemon")" ]]; then
    [[ $(unit_state) != active ]] \
        || die "$new runs and does not serve yet; it can still be upgrading the store, which $old_daemon cannot open afterwards (RECOVERY.md, \"Rollback\")"
    stop_unit
    die "$new did not come up; $SPARROW_UNIT is stopped, because $old_daemon cannot open a store of a newer schema (RECOVERY.md, \"Rollback\")"
fi

# Within one schema the old image can take over, if it supports the segment files that the new one
# wrote. A new daemon that runs without serving stays up when no other image can replace it.
ran=$(unit_state)
attempt refuse_unread_segments "$LIBEXEC/$old_daemon"
[[ $status == 0 || $ran != active ]] \
    || die "$new runs and does not serve yet; it stays, because $old_daemon does not support the segment files that $new wrote (RECOVERY.md, \"Rollback\")"
stop_unit
# The new daemon can have written its first segment until it stopped.
((status != 0)) || attempt refuse_unread_segments "$LIBEXEC/$old_daemon"
if ((status != 0)); then
    [[ $ran != active ]] || "${SYSTEMCTL[@]}" start "$SPARROW_UNIT" || true
    die "$new did not come up, and $old_daemon does not support the segment files that $new wrote; $SPARROW_UNIT is $(unit_state) on $new (RECOVERY.md, \"Rollback\")"
fi
switch_back "$new did not come up"
