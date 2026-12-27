#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Switch an account's user unit sparrow.service from one kept image pair to another, on a host
# that runs Sparrow as user units (deploy/README.md, "User-unit hosts").
#
# What an upgrade relies on: Sparrow backs up nothing but the archive age-out to GTS files, so
# this script takes no backup and requires none. The undo is the kept previous image (FROM stays in
# the libexec directory) and the link swap that points the daemon and CLI links back at it. That
# undo holds only while TO has not changed the store's format: the store's fence makes FROM refuse
# a store TO has upgraded. For a format-changing TO, --keep-copy DIR keeps a copy of the closed
# store, taken after the daemon stops and before TO opens it; the way back after TO has opened the
# store is that copy (deploy/README.md, "User-unit hosts"), and without one the way out is to fix
# forward on TO. deploy/restart.sh is the system unit's counterpart.
# Every check that can refuse runs before anything changes. Run it only when the restart is authorized.
set -euo pipefail
umask 077
# A command that fails under errexit ends the script; without this line the exit prints nothing.
# The trap names the command, its line and its status, so no failure exits silently.
set -E
on_error() {
    local status=$1 line=$2 command=$3
    ((status == 0)) || printf '%s ERROR at line %s: `%s` exited %s\n' "$(date -u +%FT%T.%3NZ)" "$line" "$command" "$status" >&2
}
trap 'on_error $? "$LINENO" "$BASH_COMMAND"' ERR

usage() {
    cat <<'USAGE'
Usage: deploy/user-unit-upgrade.sh --from DAEMON_IMAGE --to DAEMON_IMAGE [--keep-copy DIR [--hold-after-copy [--hold-answer FIFO]]]

Switch the user unit sparrow.service (systemctl --user) from the kept daemon image --from to
--to, both names under the libexec directory such as sparrowd-schema68-2aa56a9 and
sparrowd-schema69-3a64e08. Each CLI image is the daemon's name with sparrowd- replaced by
sparrow-; the schema numbers come from the names. Run as the account that owns the unit, never as root.

SPARROW_TEST_LIMITS_EARLIER_SHA256 (test only) replaces the earlier drop-in digest the script accepts;
production hosts leave it unset.

What the upgrade relies on: no backup exists to restore from (Sparrow backs up nothing but the
archive age-out to GTS files). The undo is the kept previous image and the link swap. A
format-changing upgrade has no undo of that kind: once TO opens the store and upgrades its
format, FROM refuses it (the store fence). --keep-copy DIR keeps a copy of the store for that
case: after the daemon has stopped and before TO starts, the store is copied to the new
directory DIR (a reflink copy when the store and every file in it have copy-on-write off, a full
copy otherwise), the copy's file list is compared with the store's and DIR takes its name only
then. DIR must be a new name in an existing directory outside the store, and the filesystem
must hold the store's size plus 10 GiB. The way back after TO has opened the store is to put
that copy in the store's place (deploy/README.md, "User-unit hosts"); without it the only way
out is forward on TO.

--hold-after-copy (needs --keep-copy) pauses the switch once the copy is complete and before the
links change or TO starts, so a rehearsal of the lift can run on a second copy under a scratch
unit while the daemon is down. The script prints the kept copy, the seconds since the daemon
stopped and the instructions, then waits, with no timeout (the daemon is down for the whole
hold; each prompt repeats the elapsed time). Answer "proceed" to switch the links and start TO as
usual, or "abort" to start the FROM image again on the unchanged store, start sparrow-ship-files.timer
if it was active, and exit non-zero. End of input, Ctrl-C, SIGTERM and SIGHUP abort the same way,
and so does an answer pipe that is closed empty or removed. The restore does not depend on any
output: it comes first, and the outcome is written to DIR.abort.log beside the kept copy, to the
journal through logger when it exists, and to the terminal. The answer is read from the terminal,
and the prompt goes to /dev/tty even when stdout is redirected. --hold-answer FIFO names an
existing named pipe the answer is written to, for example "echo proceed > FIFO"; whenever it is
given the answer is read from it and not from the terminal, and no terminal is needed. A last
line without a newline counts. The script refuses the option, before anything changes, without
--keep-copy, and without a terminal or a FIFO.

Before anything changes it refuses unless: the daemon link names --from; all four images are
executable; the --to pair is byte-identical to the kept pair in SPARROW_BIN; the --to daemon
carries cap_net_bind_service (getcap: a human with root runs setcap, this script never does);
server.toml sets the ingest keys and names neither backup_root nor backup_keep (both keys
were removed; delete those two lines first, which the --from image also accepts); the unit's drop-in directory
holds no .conf but an identical limits.conf (deploy/systemd/user/sparrow.service.d); and the
running daemon reports the --from schema. Then it stops sparrow-ship-files.timer and waits for the
shipper, stops the unit, installs limits.conf (LimitNOFILE=65536, the store refuses to open below
2048) with daemon-reload and checks the unit's LimitNOFILESoft, switches the links, starts the
unit, waits up to 600 s for the first status answer, checks the store identity and the --to
schema, prints the migrations, watches and ingest socket, and starts sparrow-ship-files.timer again. It
exits 0 without waiting for the online backfill, which continues in the running daemon; watch it
with "sparrow SOCKET status" (migrations) and journalctl --user -u sparrow.service. If the
shipper is still running when the timer has been stopped, the run starts the timer again if it
was active before and changes nothing else.

Environment (defaults are the user-unit layout):
  SPARROW_PREFIX   images in PREFIX/libexec/sparrow, CLI link PREFIX/bin/sparrow   ~/.local
  SPARROW_CONFIG   the daemon's server.toml, with ship-files.toml beside it; the store
                   (data_dir) and sockets are read from it       ~/.config/sparrow/server.toml
  SPARROW_USER_UNIT  the user unit switched and its drop-in directory           sparrow.service
  SPARROW_SHIP_TIMER the user timer that ships the spool, stopped for the switch; empty runs no
                   shipper and says so; a rehearsal names a scratch timer     sparrow-ship-files.timer
  SPARROW_BIN      the kept images the --to pair must match      <repository>/bin

Recovery depends on where it failed; the FAILED line names the unit and timer states.
- An aborted hold: the FROM image runs again on the unchanged store and the timer is restored;
  the exit status is 1 and the message says so. If the FROM image does not answer status, read
  journalctl --user -u sparrow.service.
- Before "stop timers": nothing stopped and the links name FROM. Fix the cause and rerun.
- From "stop timers" up to "switch links": the links still name FROM and the store is untouched.
  Start sparrow.service (if stopped) and sparrow-ship-files.timer. An installed limits.conf may stay:
  either image needs it. A failed --keep-copy leaves DIR.partial: inspect it, remove that one
  path, and rerun.
- At "switch links", before "start sparrow.service": check both links with readlink; one may
  name TO and the other FROM. Point both at FROM and recover as in the step above, or both at
  TO and start sparrow.service, then continue as below.
- After "start sparrow.service": unless the FAILED line shows the unit inactive or failed, the
  daemon runs TO with the timer stopped, and TO may have accepted ingest and watch work. Go
  forward first: wait for "sparrow SOCKET status" to answer (a slow open passes 600 s without
  failing), confirm its store_id and the TO schema, then start sparrow-ship-files.timer.
  Roll back by pointing the links at FROM only if TO did not change the store's format (the FROM
  image refuses a store TO upgraded: the store fence) and FROM supports the segment files that
  TO wrote (README.md, "Upgrades and rollback"). After a format change there is no undo:
  fix forward on TO.
USAGE
}

FROM='' TO='' KEEP_COPY='' HOLD=0 HOLD_ANSWER=''
while (($#)); do
    case $1 in
        -h | --help) usage; exit 0 ;;
        --from | --to)
            (($# >= 2)) && [[ -n $2 ]] || { printf 'user-unit-upgrade.sh: %s needs a daemon image name\n' "$1" >&2; exit 2; }
            if [[ $1 == --from ]]; then FROM=$2; else TO=$2; fi
            shift 2
            ;;
        --keep-copy)
            (($# >= 2)) && [[ -n $2 ]] || { printf 'user-unit-upgrade.sh: --keep-copy needs a new directory name\n' >&2; exit 2; }
            KEEP_COPY=$2
            shift 2
            ;;
        --hold-after-copy) HOLD=1; shift ;;
        --hold-answer)
            (($# >= 2)) && [[ -n $2 ]] || { printf 'user-unit-upgrade.sh: --hold-answer needs a named pipe path\n' >&2; exit 2; }
            HOLD_ANSWER=$2
            shift 2
            ;;
        *) printf 'user-unit-upgrade.sh: unknown argument %s (see --help)\n' "$1" >&2; exit 2 ;;
    esac
done
[[ -n $FROM ]] || { printf 'user-unit-upgrade.sh: --from is required (see --help)\n' >&2; exit 2; }
[[ -n $TO ]] || { printf 'user-unit-upgrade.sh: --to is required (see --help)\n' >&2; exit 2; }
if ((HOLD)); then
    [[ -n $KEEP_COPY ]] || { printf 'user-unit-upgrade.sh: --hold-after-copy is defined after the store copy and needs --keep-copy DIR\n' >&2; exit 2; }
    if [[ -n $HOLD_ANSWER ]]; then
        [[ -p $HOLD_ANSWER ]] || { printf 'user-unit-upgrade.sh: --hold-answer %s is not an existing named pipe (mkfifo it first)\n' "$HOLD_ANSWER" >&2; exit 2; }
    else
        [[ -t 0 ]] || { printf 'user-unit-upgrade.sh: --hold-after-copy needs a terminal on stdin or --hold-answer FIFO\n' >&2; exit 2; }
    fi
elif [[ -n $HOLD_ANSWER ]]; then
    printf 'user-unit-upgrade.sh: --hold-answer needs --hold-after-copy\n' >&2; exit 2
fi

# The user-unit layout, set before lib.sh applies its system-unit defaults. lib.sh's own scope
# stays system: its unit helpers address SPARROW_UNIT, and it refuses user scope for
# sparrow.service, so this script drives the user manager itself (USER_SYSTEMCTL) and uses only
# lib.sh's image, link, configuration and store-copy helpers. A test instance's SPARROW_SCOPE and
# SPARROW_UNIT name no unit this script addresses, so they are cleared.
unset SPARROW_SCOPE SPARROW_UNIT
# The user unit this script switches. The default is the host's sparrow.service; a rehearsal names
# its own scratch unit, and the drop-in directory follows the same name.
UNIT=${SPARROW_USER_UNIT:-sparrow.service}
[[ $UNIT =~ ^[A-Za-z0-9@._-]+\.service$ ]] || {
    echo "user-unit-upgrade: SPARROW_USER_UNIT must name a .service unit, not $UNIT" >&2
    exit 1
}
# The user timer that ships the daemon's spool, and its service. The default is the host's
# sparrow-ship-files.timer. A rehearsal names a scratch timer of the same shape, or sets the variable
# empty: then the run stops and starts no shipper and says so ("no shipper in this run").
SHIP_TIMER=${SPARROW_SHIP_TIMER-sparrow-ship-files.timer}
if [[ -n $SHIP_TIMER ]]; then
    [[ $SHIP_TIMER =~ ^[A-Za-z0-9@._-]+\.timer$ ]] || {
        echo "user-unit-upgrade: SPARROW_SHIP_TIMER must name a .timer unit, not $SHIP_TIMER" >&2
        exit 1
    }
fi
SHIP_UNIT=${SHIP_TIMER%.timer}.service
SPARROW_PREFIX=${SPARROW_PREFIX:-${HOME:?}/.local}
export SPARROW_PREFIX
SPARROW_CONFIG=${SPARROW_CONFIG:-${HOME:?}/.config/sparrow/server.toml}
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"
USER_SYSTEMCTL=(systemctl --user)

((EUID != 0)) || die "run as the account that owns the user unit, not as root"
for name in "$FROM" "$TO"; do
    [[ $name =~ ^sparrowd-schema[0-9]+-[A-Za-z0-9._-]+$ ]] \
        || die "$name is not a daemon image name sparrowd-schemaN-REV"
done
[[ $FROM != "$TO" ]] || die "--from and --to are both $FROM"
FROM_CLI=sparrow-${FROM#sparrowd-} TO_CLI=sparrow-${TO#sparrowd-}
FROM_SCHEMA=$(image_schema "$FROM") || exit 1
TO_SCHEMA=$(image_schema "$TO") || exit 1
# The switch gate: the first status answer within 10 minutes. The measured first open of schema 69
# on a copy of the live store under the unit's limits answered status in 117.2 s
# (measured 2026-11-07, image 3a64e08), so 600 s is the gate's whole
# budget, about five times the measurement, not a backfill bound: the open does not wait for the
# online migrations.
STATUS_SECONDS=600

stamp() { date -u +%FT%T.%3NZ; }
log() { printf '%s %s\n' "$(stamp)" "$*"; }
# A unit has settled when it is stopped; is-active's status alone counts "activating" as stopped.
settled() {
    local state
    state=$("${USER_SYSTEMCTL[@]}" show -p ActiveState --value "$1")
    [[ $state == inactive || $state == failed ]]
}

# Preconditions, all before anything changes.
current=$(readlink -- "$LIBEXEC/sparrowd" 2>/dev/null || true)
[[ $current == "$FROM" ]] || die "unexpected daemon link $LIBEXEC/sparrowd -> ${current:-none}, not $FROM"
refuse_schema_downgrade "$LIBEXEC/$TO"
for image in "$TO" "$TO_CLI" "$FROM" "$FROM_CLI"; do
    [[ -f $LIBEXEC/$image && -x $LIBEXEC/$image ]] || die "missing or not executable: $LIBEXEC/$image"
done
for image in "$TO" "$TO_CLI"; do
    cmp -s -- "$SPARROW_BIN/$image" "$LIBEXEC/$image" || die "$LIBEXEC/$image differs from $SPARROW_BIN/$image"
done
refuse_unread_segments "$LIBEXEC/$TO"
# The unit's descriptor limit. A user unit that sets none inherits the user manager's soft limit
# of 1024, under which table reads failed with EMFILE; the store refuses to open below 2048.
# The stopped window installs this drop-in. Any other drop-in in the unit's
# directory is refused, so nothing unreviewed changes the unit while the daemon is down.
LIMITS_SOURCE=$(dirname -- "${BASH_SOURCE[0]}")/systemd/user/sparrow.service.d/limits.conf
DROPIN_DIR=${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/$UNIT.d
LIMIT_NOFILE=65536
[[ -r $LIMITS_SOURCE ]] || die "cannot read $LIMITS_SOURCE"
# The user unit's CPU quota, installed by the same stopped window: CPUQuota=300%.
CPU_SOURCE=$(dirname -- "${BASH_SOURCE[0]}")/systemd/user/sparrow.service.d/cpu.conf
[[ -r $CPU_SOURCE ]] || die "cannot read $CPU_SOURCE"
# The one earlier copy this script accepts, by sha256: the drop-in the a50820e image installed. The
# stopped window replaces it with LIMITS_SOURCE, so a host converges and this digest can be retired.
# SPARROW_TEST_LIMITS_EARLIER_SHA256 is a test-only override of that digest; production leaves it unset.
EARLIER_LIMITS_SHA256=a6153c21e948a4e22209a19b352f5843ee4f6a48d45a1280d2114a40149637b3
earlier_sha256=${SPARROW_TEST_LIMITS_EARLIER_SHA256:-$EARLIER_LIMITS_SHA256}
for dropin in "$DROPIN_DIR"/*.conf; do
    [[ -e $dropin ]] || continue
    if [[ $dropin == "$DROPIN_DIR/limits.conf" ]]; then
        cmp -s -- "$LIMITS_SOURCE" "$dropin" && continue
        [[ $(sha256sum -- "$dropin" | cut -d' ' -f1) == "$earlier_sha256" ]] && continue
    fi
    if [[ $dropin == "$DROPIN_DIR/cpu.conf" ]]; then
        cmp -s -- "$CPU_SOURCE" "$dropin" && continue
    fi
    die "foreign drop-in $dropin; only $LIMITS_SOURCE, the earlier copy with sha256 $earlier_sha256 and $CPU_SOURCE are accepted there. Move it aside or bring it into the repository first"
done
command -v getcap >/dev/null || die "getcap is missing; it checks the --to daemon's bind capability"
caps=$(getcap -- "$LIBEXEC/$TO" 2>/dev/null || true)
[[ $caps == *cap_net_bind_service* ]] \
    || die "$LIBEXEC/$TO lacks cap_net_bind_service; a human with root runs: setcap cap_net_bind_service=ep $LIBEXEC/$TO"
# Digests of the images the window installs, for the record: the --to pair is byte-identical to the
# kept pair (checked above), so these name what runs.
for image in "$TO" "$TO_CLI"; do
    log "image $LIBEXEC/$image sha256 $(sha256sum -- "$LIBEXEC/$image" | cut -d' ' -f1)"
done
grep -q '^ingest_socket_path = ' "$SPARROW_CONFIG" || die "$SPARROW_CONFIG lacks the ingest keys"
# The online backup keys were removed, and the server file refuses unknown keys, so the --to
# image would fail to load a file that still names them, after this script had stopped the daemon.
if grep -Eq '^[[:space:]]*(backup_root|backup_keep)[[:space:]]*=' "$SPARROW_CONFIG"; then
    die "$SPARROW_CONFIG still sets backup_root or backup_keep; the --to image refuses them. Delete those two lines (the --from image accepts the file without them) and run this again"
fi
STORE=$(config_value data_dir) || exit 1
SOCKET=$(config_value socket_path) || exit 1
INGEST_SOCKET=$(config_value ingest_socket_path) || exit 1
# The store's copy-on-write attribute does not gate the switch. A store that keeps copy-on-write
# is copied byte by byte (check_store_copy says full), and the switch runs on it unchanged.
if no_copy_on_write "$STORE"; then
    log "store $STORE has no copy-on-write (lsattr shows C)"
else
    log "store $STORE keeps copy-on-write (lsattr shows no C)"
fi
# The store copy's method and size, checked while nothing has changed; the copy itself is made in
# the stopped window, below.
if [[ -n $KEEP_COPY ]]; then
    copy_plan=$(check_store_copy "$STORE" "$KEEP_COPY") || exit 1
    log "store copy planned at $KEEP_COPY: ${copy_plan%% *} copy of $STORE, ${copy_plan##* } bytes"
fi
# Start sparrow-ship-files.timer again if it was active before this script stopped it.
restore_ship_timer() {
    ((ship_timer_was_active == 0)) || "${USER_SYSTEMCTL[@]}" start "$SHIP_TIMER"
}
# Wait for the first status answer, not for pressure "ready". pressure.phase is the disk-budget
# maintenance state (sparrow-core storage/pressure.rs): it opens ready, or awaitingReclamation
# when a recovered marker says so, and only data-budget admission and pressure passes move it.
# The schema 69 migrations never set it, so it is not a migration signal, and gating on it would
# wait on budget maintenance, which a switch cannot hurry. It is reported by the switch instead.
# Sets out to the status answer.
wait_first_status() {
    local state deadline
    out=''
    deadline=$((SECONDS + STATUS_SECONDS))
    while :; do
        state=$("${USER_SYSTEMCTL[@]}" show -p ActiveState --value $UNIT)
        if [[ $state == inactive || $state == failed ]]; then
            "${USER_SYSTEMCTL[@]}" status --no-pager --lines=20 $UNIT >&2 || true
            die "$UNIT is $state before its first status answer"
        fi
        if out=$("$CLI_LINK" "$SOCKET" status 2>/dev/null); then break; fi
        ((SECONDS < deadline)) || die "no status answer within ${STATUS_SECONDS}s, the switch gate; the daemon is left running"
        sleep 5
    done
}
elapsed_since_stop() { awk -v a="$EPOCHREALTIME" -v b="$T0" 'BEGIN{printf "%.1f", a-b}'; }
# Say LINE during the hold. Every write here is non-fatal: a dead terminal must never stop the
# restore. In terminal mode the line also goes to /dev/tty when stdout is redirected (a log
# file), so the prompt still shows on the terminal.
hold_say() {
    printf '%s\n' "$1" || true
    if [[ -z $HOLD_ANSWER && ! -t 1 ]]; then
        { printf '%s\n' "$1" >/dev/tty; } 2>/dev/null || true
    fi
}
# The abort's durable record: KEEP_COPY.abort.log beside the kept copy, the journal through
# logger when it exists, then the terminal. None of the writes can fail the abort.
abort_note() {
    local line
    line="$(stamp) $*"
    { printf '%s\n' "$line" >>"$KEEP_COPY.abort.log"; } 2>/dev/null || true
    if command -v logger >/dev/null; then logger -t user-unit-upgrade -- "$line" || true; fi
    hold_say "$line"
}
# The hold's abort: nothing has changed since the copy (links name FROM, the store is untouched),
# so the old image starts again, the timer comes back and the script exits non-zero. The restore
# comes first and does not depend on any output succeeding (the terminal may be gone: SIGHUP).
abort_hold() {
    local started=1 answered=1 timer_ok=1 down
    # Ignored, not reset: a later hangup or interrupt (the login shell's SIGHUP after the terminal
    # read ended, or a second Ctrl-C) must not kill the restore half way.
    trap '' INT TERM HUP PIPE
    set +e
    # This function restarts FROM itself, so the EXIT handler must not roll back a second time.
    STOPPED=0
    down=$(elapsed_since_stop)
    "${USER_SYSTEMCTL[@]}" start $UNIT || started=0
    if ((started)); then
        (wait_first_status) >/dev/null 2>&1 || answered=0
    fi
    if ((started && answered)); then
        restore_ship_timer || timer_ok=0
        if ((timer_ok)); then
            abort_note "hold aborted ($1) after $down s down: $FROM runs again on the unchanged store, the links name $FROM, $SHIP_TIMER is restored if it was active; the kept copy $KEEP_COPY remains"
        else
            abort_note "hold aborted ($1) after $down s down: $FROM runs again on the unchanged store and the links name $FROM, but starting $SHIP_TIMER FAILED (timer: $("${USER_SYSTEMCTL[@]}" is-active $SHIP_TIMER)); start it by hand; the kept copy $KEEP_COPY remains"
        fi
    else
        abort_note "hold aborted ($1) after $down s down: starting $FROM again FAILED or it does not answer status ($UNIT: $("${USER_SYSTEMCTL[@]}" is-active $UNIT)); the links name $FROM, the store is unchanged, $SHIP_TIMER is NOT restarted; read journalctl --user -u $UNIT and deploy/user-unit-upgrade.sh --help"
    fi
    exit 1
}
# Read one answer line into the variable named by $1: from the answer pipe, opened afresh for each
# answer (the read blocks until a writer appears; nothing polls), or from the terminal. A last
# line without a newline counts. Returns non-zero when nothing could be read: the pipe is gone
# or closed empty, or the terminal ended.
read_answer() {
    local -n into=$1
    into=''
    if [[ -n $HOLD_ANSWER ]]; then
        read -r into <"$HOLD_ANSWER" || [[ -n $into ]]
    else
        { printf 'proceed or abort> ' >/dev/tty; } 2>/dev/null || printf 'proceed or abort> '
        read -r into || [[ -n $into ]]
    fi
}
# Wait for proceed or abort, with no timeout: the daemon is down for the whole hold.
hold_after_copy() {
    local answer=''
    trap 'abort_hold SIGINT' INT
    trap 'abort_hold SIGTERM' TERM
    trap 'abort_hold SIGHUP' HUP
    trap '' PIPE # a dead output must not kill the script while the daemon is down
    while :; do
        hold_say "$(stamp) HOLD: $UNIT has been down $(elapsed_since_stop) s. The closed store is kept at $KEEP_COPY."
        hold_say "Rehearse the lift on a second copy now, then answer: \"proceed\" switches the links and starts $TO; \"abort\" starts $FROM again on the unchanged store."
        read_answer answer || { hold_say ''; abort_hold "no answer: input ended or the answer pipe is gone"; }
        case $answer in
            proceed) break ;;
            abort) abort_hold "answered abort" ;;
            *) hold_say "not an answer: $answer" ;;
        esac
    done
    trap - INT TERM HUP PIPE
    log "hold released after $(elapsed_since_stop) s down: proceeding"
}
# After the preconditions, a failure says what state it left (the recovery note is in --help).
# The shipper timer's state for a report: "none" when this run has no shipper.
ship_state() {
    if [[ -n $SHIP_TIMER ]]; then
        "${USER_SYSTEMCTL[@]}" is-active "$SHIP_TIMER"
    else
        echo none
    fi
}
# Set once this run has stopped the unit, and once it has started TO. A failure between the two rolls
# back by itself: FROM is started again on the unchanged store with the config backup restored. After
# TO has started, the store may be upgraded, and FROM would refuse it, so the run does not roll back.
STOPPED=0 TO_STARTED=0 CONFIG_BACKUP=''
# Start FROM again after a failure while the unit is stopped, and say what state it left.
rollback_after_stop() {
    local ok=1 current
    set +e
    log "rollback: restoring $FROM after a failure before $TO started"
    current=$(readlink -- "$LIBEXEC/sparrowd" 2>/dev/null || true)
    if [[ $current != "$FROM" ]]; then
        swap_link "$LIBEXEC/sparrowd" "$FROM" && swap_link "$CLI_LINK" "$LIBEXEC/$FROM_CLI" || ok=0
    fi
    cp -p -- "$CONFIG_BACKUP" "$SPARROW_CONFIG" || ok=0
    "${USER_SYSTEMCTL[@]}" start "$UNIT" || ok=0
    if ((ok)); then (wait_first_status) >/dev/null 2>&1 || ok=0; fi
    restore_ship_timer || ok=0
    if ((ok)); then
        log "rollback: $FROM answers status on $SOCKET; the links name $FROM; the config is restored from $CONFIG_BACKUP; timer: ship $(ship_state)"
    else
        printf '%s ROLLBACK FAILED: %s is %s, links %s, config from %s; read journalctl --user -u %s and deploy/user-unit-upgrade.sh --help\n' \
            "$(date -u +%FT%T.%3NZ)" "$UNIT" "$("${USER_SYSTEMCTL[@]}" is-active "$UNIT")" \
            "$(readlink -- "$LIBEXEC/sparrowd" 2>/dev/null || echo none)" "$CONFIG_BACKUP" "$UNIT" >&2
    fi
}
# The EXIT handler: prints the FAILED line for any nonzero exit, then rolls back when the unit is
# stopped and TO has not started. A die or an errexit ends here alike.
finish() {
    local rc=$?
    trap - ERR
    ((rc == 0)) && return
    printf '%s FAILED (exit %s). %s is %s; timer: ship %s. Read the recovery note: deploy/user-unit-upgrade.sh --help\n' \
        "$(stamp)" "$rc" "$UNIT" "$("${USER_SYSTEMCTL[@]}" is-active "$UNIT")" \
        "$(ship_state)" >&2
    if ((STOPPED && !TO_STARTED)); then
        rollback_after_stop
    elif ((TO_STARTED)); then
        printf '%s NOT rolled back: %s was started and may have opened the store; the way back is by hand (deploy/user-unit-upgrade.sh --help)\n' \
            "$(stamp)" "$TO" >&2
    fi
}
trap finish EXIT
# Every precondition the stop depends on is checked here, before anything changes. The first status
# can refuse with RESOURCE_LIMIT while the daemon's RPC permits are busy, so it is retried for a
# bounded time (a retry costs five seconds; the twelfth failure refuses).
before=''
for attempt in $(seq 12); do
    if before=$("$CLI_LINK" "$SOCKET" status 2>/dev/null); then break; fi
    ((attempt < 12)) || die "the running daemon does not answer status on $SOCKET after 12 attempts"
    sleep 5
done
# The config backup the way back restores. It is a new name, never an overwrite.
CONFIG_BACKUP="$SPARROW_CONFIG.before-$TO.$(date -u +%Y%m%dT%H%M%SZ)"
[[ ! -e $CONFIG_BACKUP ]] || die "$CONFIG_BACKUP already exists; the backup name is taken"
cp -p -- "$SPARROW_CONFIG" "$CONFIG_BACKUP"
cmp -s -- "$SPARROW_CONFIG" "$CONFIG_BACKUP" || die "the config backup $CONFIG_BACKUP does not match $SPARROW_CONFIG"
log "config backup $CONFIG_BACKUP"
STORE_ID=$(status_field store_id <<<"$before")
FORMAT=$(status_field store_format <<<"$before")
schema=$(status_field schema_version <<<"$before")
[[ $schema == "$FROM_SCHEMA" ]] || die "the running daemon reports schema $schema, not $FROM's $FROM_SCHEMA"
log "store_id before: $STORE_ID, format $FORMAT, schema $schema"
# Whether the shipper timer ran before this script stopped it: the abort path restores it.
ship_timer_was_active=0
if [[ -n $SHIP_TIMER ]]; then
    "${USER_SYSTEMCTL[@]}" is-active --quiet "$SHIP_TIMER" && ship_timer_was_active=1
    log "stop timers"
    "${USER_SYSTEMCTL[@]}" stop "$SHIP_TIMER"
    for _ in $(seq 360); do
        settled "$SHIP_UNIT" && break
        sleep 5
    done
    if ! settled "$SHIP_UNIT"; then
        restore_ship_timer
        die "the shipper is still running; $SHIP_TIMER is started again if it was active before, nothing else changed"
    fi
else
    log "no shipper in this run (SPARROW_SHIP_TIMER is empty)"
fi
T0=$EPOCHREALTIME
log "stop $UNIT"
STOPPED=1
"${USER_SYSTEMCTL[@]}" stop $UNIT
settled $UNIT || die "$UNIT has not settled"
# A daemon belongs to this switch when it runs with this switch's configuration. Another daemon on
# the host, such as the live one under a different configuration, is not this unit's process.
# ps exits 1 when no sparrowd runs at all, which is the normal answer after a stop: the pipeline's
# status is therefore not checked, and an empty result means no daemon remains.
remaining=$(ps -C sparrowd -o pid=,args= 2>/dev/null | awk -v cfg="$SPARROW_CONFIG" \
    '{ for (i = 2; i < NF; i++) if ($i == "--config" && $(i + 1) == cfg) { print; break } }' || true)
if [[ -n $remaining ]]; then
    printf '%s\n' "$remaining" >&2
    die "a sparrowd process for $SPARROW_CONFIG remains"
fi
log "daemon stopped"
# FROM can have written its first segment of a newer version after the check above.
refuse_unread_segments "$LIBEXEC/$TO"
if [[ -n $KEEP_COPY ]]; then
    log "copy the closed store to $KEEP_COPY"
    keep_store_copy "$STORE" "$KEEP_COPY"
fi
if ((HOLD)); then
    hold_after_copy
fi

log "install $DROPIN_DIR/limits.conf (LimitNOFILE=$LIMIT_NOFILE)"
install -D -m 0644 -- "$LIMITS_SOURCE" "$DROPIN_DIR/limits.conf"
log "install $DROPIN_DIR/cpu.conf (CPUQuota=300%)"
install -D -m 0644 -- "$CPU_SOURCE" "$DROPIN_DIR/cpu.conf"
"${USER_SYSTEMCTL[@]}" daemon-reload
soft=$("${USER_SYSTEMCTL[@]}" show -p LimitNOFILESoft --value $UNIT)
[[ $soft == "$LIMIT_NOFILE" ]] \
    || die "$UNIT has LimitNOFILESoft=$soft after daemon-reload, not $LIMIT_NOFILE; another unit setting overrides $DROPIN_DIR/limits.conf"
quota=$("${USER_SYSTEMCTL[@]}" show -p CPUQuotaPerSecUSec --value $UNIT)
[[ $quota == "3s" ]] \
    || die "$UNIT has CPUQuotaPerSecUSec=$quota after daemon-reload, not 3s; another unit setting overrides $DROPIN_DIR/cpu.conf"

log "switch links"
swap_link "$LIBEXEC/sparrowd" "$TO"
swap_link "$CLI_LINK" "$LIBEXEC/$TO_CLI"
log "start $UNIT ($TO)"
TO_STARTED=1
"${USER_SYSTEMCTL[@]}" start $UNIT

wait_first_status
log "status answers; downtime $(elapsed_since_stop) s"
python3 -I -c 'import json, sys
v = json.load(sys.stdin)
# counts=pending (schema 70 and newer, while the store counters seed): live_records is exact
# only through the seeding watermark, not a total. An older image reports no counts; exact.
print("store_id=%s schema=%s format=%s live_records=%s counts=%s pressure=%s pressure_failure=%s durability_failure=%s query_only=%s"
      % (v["store_id"], v["schema_version"], v["store_format"], v["live_records"], v.get("counts", "exact"),
         v["pressure"]["phase"], v["pressure"]["failure"], v["durability"]["failure"], v["query_only"]))' <<<"$out"
now=$(status_field store_id <<<"$out")
[[ $now == "$STORE_ID" ]] || die "STORE ID CHANGED from $STORE_ID to $now; stop and read the recovery note"
schema=$(status_field schema_version <<<"$out")
[[ $schema == "$TO_SCHEMA" ]] || die "the daemon reports schema $schema, not $TO's $TO_SCHEMA"
python3 -I -c 'import json, sys
v = json.load(sys.stdin)
rows = v.get("migrations")
if rows is None:
    print("migrations: status reports none")
for r in rows or []:
    print("migration name=%s done=%s total=%s failure=%s" % (r["name"], r["done"], r["total"], r["failure"]))
for w in v["consume_watches"]:
    print("watch id=%s coverage=%s pending_claims=%s failure=%s"
          % (w.get("id"), w.get("coverage"), w.get("pending_claims"), w.get("failure")))' <<<"$out"
stat -c 'ingest socket %n %a %U:%G' -- "$INGEST_SOCKET"
if [[ -n $SHIP_TIMER ]]; then
    "${USER_SYSTEMCTL[@]}" start "$SHIP_TIMER"
    log "timer: ship $("${USER_SYSTEMCTL[@]}" is-active "$SHIP_TIMER")"
else
    log "no shipper in this run"
fi
log "switched to $TO. Any online backfill continues in the running daemon; watch it with:"
printf '  %s %s status   (migrations: done/total, failure)\n' "$CLI_LINK" "$SOCKET"
printf "  journalctl --user -u $UNIT -g 'sparrowd: (migration|online migration failed)'\n"
