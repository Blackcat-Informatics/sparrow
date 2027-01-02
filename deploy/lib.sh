# shellcheck shell=bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Shared by the deploy scripts; sourced, never run. Every
# location below has a production default and an environment override, so the same scripts drive
# a test instance (deploy/test-instance.sh) without editing them.
#
#   SPARROW_UNIT      the daemon's unit                     sparrow.service
#   SPARROW_SCOPE     system or user (systemctl --user)     system
#   SPARROW_PREFIX    images, CLI link and lexicons         /usr/local
#   SPARROW_CONFIG    the daemon's configuration            /etc/sparrow/server.toml
#   SPARROW_BIN       the kept images (make install-bin)    <repository>/bin

DEPLOY_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
REPO_DIR=$(cd -- "$DEPLOY_DIR/.." && pwd)
SPARROW_UNIT=${SPARROW_UNIT:-sparrow.service}
SPARROW_SCOPE=${SPARROW_SCOPE:-system}
SPARROW_PREFIX=${SPARROW_PREFIX:-/usr/local}
SPARROW_CONFIG=${SPARROW_CONFIG:-/etc/sparrow/server.toml}
SPARROW_BIN=${SPARROW_BIN:-$REPO_DIR/bin}
LIBEXEC=$SPARROW_PREFIX/libexec/sparrow
CLI_LINK=$SPARROW_PREFIX/bin/sparrow
# The system unit's store and intake, on the state volume. The unit, the AppArmor profile and
# config/tmpfiles-sparrow.conf name the same paths. install.sh and uninstall.sh read them.
# shellcheck disable=SC2034
STORE_DIR=/mnt/xfs-2/sparrow/store-live
# shellcheck disable=SC2034
INTAKE_DIR=/mnt/xfs-2/sparrow/intake-live
# The daemon takes up to TimeoutStopSec (120 s) to drain; startup can wait longer for disk space.
READY_SECONDS=${SPARROW_READY_SECONDS:-120}
INGEST_SECONDS=${SPARROW_INGEST_SECONDS:-60}
STATUS_SECONDS=${SPARROW_STATUS_SECONDS:-30}

case $SPARROW_SCOPE in
    system) SYSTEMCTL=(systemctl) ;;
    user) SYSTEMCTL=(systemctl --user) ;;
    *) printf 'deploy: SPARROW_SCOPE must be system or user, not %s\n' "$SPARROW_SCOPE" >&2; exit 2 ;;
esac

die() {
    printf '%s: %s\n' "${0##*/}" "$*" >&2
    exit 1
}

# A terminal or a pipe that is gone does not stop a step.
note() {
    printf '%s: %s\n' "${0##*/}" "$*" || true
}

# While the old user unit exists, user scope with the default unit name would address it. systemctl
# reads "sparrow" as "sparrow.service", so both spellings are refused.
[[ $SPARROW_SCOPE != user || ${SPARROW_UNIT%.service} != sparrow ]] \
    || die "SPARROW_SCOPE=user needs SPARROW_UNIT naming a test unit (deploy/test-instance.sh env), never sparrow.service"

# unit_answer_is_down ANSWER: succeeds only for the explicit answer of systemctl is-active that a
# unit is down. An empty answer, from a query that could not reach the manager, is not down.
unit_answer_is_down() {
    case ${1-} in
        inactive | failed) return 0 ;;
        *) return 1 ;;
    esac
}

# user_unit_answer ACCOUNT UNIT: the user manager's is-active answer for UNIT under ACCOUNT. Empty when
# the manager cannot be reached. The answer goes to unit_answer_is_down.
user_unit_answer() {
    systemctl --user --machine="$1@.host" is-active "$2" 2>/dev/null || true
}

# Host changes made so far, for the final report and for report_partial: CHANGED lists files and
# links written, RAN the host commands run (their effects are not itemized).
CHANGED=() RAN=()

# Run a host-changing command, or print it when staging (DEST set, as install.sh and uninstall.sh
# do for SPARROW_DESTDIR).
host() {
    if [[ -n ${DEST:-} ]]; then
        note "staged, not run: $*"
    else
        "$@"
        RAN+=("$*")
    fi
}

# An EXIT trap: a failure part way still reports what had changed.
report_partial() {
    local status=$?
    if ((status != 0 && ${#CHANGED[@]} + ${#RAN[@]})); then
        printf '%s: failed after changing:\n' "${0##*/}" >&2
        printf '  %s\n' "${CHANGED[@]}" "${RAN[@]/#/ran: }" >&2
    fi
}

# The final report of a script that changes the host.
report_changes() {
    if ((${#CHANGED[@]})); then
        printf '%s: changed:\n' "${0##*/}"
        printf '  %s\n' "${CHANGED[@]}"
    else
        printf '%s: nothing changed\n' "${0##*/}"
    fi
    if ((${#RAN[@]})); then
        printf '%s: ran (effects not itemized; README.md, "Layout", gives the result):\n' "${0##*/}"
        printf '  %s\n' "${RAN[@]}"
    fi
}

# A string value of a top-level key in the daemon's TOML configuration.
config_value() {
    local key=$1 value
    [[ -r $SPARROW_CONFIG ]] || die "cannot read $SPARROW_CONFIG"
    value=$(sed -n "s/^$key *= *\"\\([^\"]*\\)\".*/\\1/p" "$SPARROW_CONFIG" | head -n 1)
    [[ -n $value ]] || die "$SPARROW_CONFIG sets no $key"
    printf '%s\n' "$value"
}

# A Unix socket path must fit sockaddr_un's sun_path: 107 bytes and the terminating NUL. The daemon
# refuses a longer one only after it has created the store, so check before starting it.
require_socket_length() {
    local socket=$1
    ((${#socket} <= 107)) || die "socket path $socket is ${#socket} bytes; a Unix socket path is \
limited to 107. Choose a shorter data_dir (for a test instance, a shorter SCRATCH)"
}

# kept_image NAME [REV]: the kept image of NAME for a revision, or the newest one. Prints nothing when
# there is none. An image's name holds an abbreviated commit, so a longer form of the same commit, such
# as the full one in an order, is shortened until it names an image. The repository must then resolve
# both forms to one commit, so that a wrong tail selects nothing.
kept_image() {
    local name=$1 given=${2:-} rev=${2:-} image commit
    if [[ -z $rev ]]; then
        find "$SPARROW_BIN" -maxdepth 1 -type f -name "$name-schema*-*" -printf '%T@ %p\n' \
            | sort -n | tail -n 1 | cut -d' ' -f2-
        return
    fi
    while true; do
        image=$(find "$SPARROW_BIN" -maxdepth 1 -type f -name "$name-schema*-$rev" | head -n 1)
        [[ -z $image && $rev =~ ^[0-9a-f]{8,40}$ ]] || break
        rev=${rev%?}
    done
    if [[ -n $image && $rev != "$given" ]]; then
        commit=$(git -C "$REPO_DIR" rev-parse --verify "$given^{commit}") \
            && [[ $commit == "$(git -C "$REPO_DIR" rev-parse --verify "$rev^{commit}")" ]] \
            || { note "$given is not the commit of ${image##*/} in $REPO_DIR" >&2; return; }
    fi
    printf '%s\n' "$image"
}

# The kept image pair for a revision, or the newest pair in ./bin. Prints "DAEMON CLI".
select_images() {
    local rev=${1:-} daemon cli
    daemon=$(kept_image sparrowd "$rev")
    [[ -n $daemon ]] || die "no sparrowd image${rev:+ for $rev} in $SPARROW_BIN; run make install-bin"
    cli=$SPARROW_BIN/sparrow-${daemon##*/sparrowd-}
    [[ -f $cli ]] || die "no CLI image $cli to match $daemon"
    printf '%s %s\n' "$daemon" "$cli"
}

# Copy a kept image into LIBEXEC under its own name: a temporary copy, compared, then renamed, so
# a half-copied image never carries the final name. An installed image is never overwritten.
install_image() {
    local source=$1 target candidate
    target=$LIBEXEC/${source##*/}
    if [[ -e $target ]]; then
        cmp -s -- "$source" "$target" || die "$target exists and differs from $source; refusing to overwrite an image"
        printf '%s\n' "$target"
        return
    fi
    install -d -m 0755 -- "$LIBEXEC"
    candidate=$(mktemp "$LIBEXEC/.candidate.XXXXXX")
    cp --reflink=auto -- "$source" "$candidate"
    chmod 0755 -- "$candidate"
    cmp -s -- "$source" "$candidate" || { rm -f -- "$candidate"; die "copy of $source does not match"; }
    sync -- "$candidate"
    mv -T -n -- "$candidate" "$target"
    [[ ! -e $candidate ]] || { rm -f -- "$candidate"; die "$target appeared while installing it"; }
    printf '%s\n' "$target"
}

# The image executes on this host: each binary prints its usage line when given no arguments.
verify_image() {
    local image=$1 expected=$2 output
    output=$("$image" 2>&1 || true)
    [[ $output == *"$expected"* ]] || die "$image did not run on this host: $output"
}

# Refuse a configuration that IMAGE does not accept. The image that ran before reads the same file, so
# after a stop neither would start. The check opens no store.
refuse_configuration() {
    local image=$1 answer
    answer=$("$image" --check-config "$SPARROW_CONFIG" 2>&1) \
        || die "${image##*/} does not accept $SPARROW_CONFIG, and nothing was changed: $answer"
}

# Replace a symbolic link atomically (rename over it).
swap_link() {
    local link=$1 target=$2 next
    next=$(dirname -- "$link")/.${link##*/}.next
    ln -sfn -- "$target" "$next"
    mv -T -- "$next" "$link"
}

# Respect a start limit set by the installed unit or a local override.
# Diagnose repeated failures before the unit start limit is reset (RECOVERY.md, "Unit start-limit hit").
refuse_start_limit() {
    [[ $("${SYSTEMCTL[@]}" show -p Result --value "$SPARROW_UNIT") != start-limit-hit ]] \
        || die "$SPARROW_UNIT hit its start limit; diagnose it (RECOVERY.md, \"Unit start-limit hit\"), \
then run: ${SYSTEMCTL[*]} reset-failed $SPARROW_UNIT"
}

# The schema number N in an image name sparrowd-schemaN-REV.
image_schema() {
    local name=${1##*/}
    name=${name#sparrowd-schema}
    name=${name%%-*}
    [[ $name =~ ^[0-9]+$ ]] || die "cannot read the schema from image name ${1##*/}"
    printf '%s\n' "$name"
}

# Refuse an image whose schema is older than the current one's: the current image may have upgraded
# the store's format, which an older image cannot open (RECOVERY.md, "Rollback"). The rule compares
# the schema numbers in the image names; it does not read the store's format.
refuse_schema_downgrade() {
    local daemon=$1 current new old
    current=$(readlink -- "$LIBEXEC/sparrowd" 2>/dev/null || true)
    [[ -n $current ]] || return 0
    new=$(image_schema "$daemon") || exit 1
    old=$(image_schema "$current") || exit 1
    ((new >= old)) || die "${daemon##*/} is schema $new, older than the current $current; it \
cannot open a store that image upgraded. Fix forward (RECOVERY.md, \"Rollback\")"
}

# The registry versions of the segment files that IMAGE does not name as read, or nothing. DIR holds the files.
# The fourth byte of a segment file is its version. The usage line of an image names the versions it
# reads, and an image that names none reads version 1 only.
unread_segments() {
    local image=$1 dir=$2 usage reads=1
    usage=$("$image" 2>&1 || true)
    [[ ! $usage =~ reads\ segment\ registry\ versions\ ([0-9\ ]+) ]] || reads=${BASH_REMATCH[1]}
    # shellcheck disable=SC2086  # each version is an argument
    python3 -I - "$dir" $reads <<'PY'
import os, sys
reads, found = {int(v) for v in sys.argv[2:]}, set()
try:
    names = [name for name in os.listdir(sys.argv[1]) if name.endswith(".gts")]
except FileNotFoundError:
    names = []  # a store that has not started yet
for name in names:
    try:
        with open(os.path.join(sys.argv[1], name), "rb") as file:
            head = file.read(4)
    except FileNotFoundError:
        continue  # the running daemon retired it
    if len(head) == 4:
        found.add(head[3])
print(*sorted(found - reads))
PY
}

# Refuse an image that does not name the version of a segment file of the configured store: its daemon
# refuses to start when a crash has cut the newest file. The schema number does not show this. A store without segments has nothing to refuse.
refuse_unread_segments() {
    local image=$1 dir unread
    [[ -r $SPARROW_CONFIG ]] || die "cannot read $SPARROW_CONFIG"
    grep -q '^[[:space:]]*segment_store_path[[:space:]]*=' "$SPARROW_CONFIG" || return 0
    dir=$(config_value segment_store_path) || exit 1
    unread=$(unread_segments "$image" "$dir") || die "cannot read the segment files in $dir"
    [[ -z $unread ]] || die "${image##*/} does not support the segment files of registry version $unread in \
$dir, and refuses to start when a crash has cut the newest one. Do not move such a file away, \
which takes its records out of the store: an image that supports the version reads it. Fix forward (RECOVERY.md, \"Rollback\")"
}

# Point the stable names at an image pair, keeping the pair they named as .previous.
select_current() {
    local daemon=$1 cli=$2 old
    old=$(readlink -- "$LIBEXEC/sparrowd" 2>/dev/null || true)
    if [[ -n $old && $old != "${daemon##*/}" ]]; then
        swap_link "$LIBEXEC/sparrowd.previous" "$old"
        swap_link "$LIBEXEC/sparrow.previous" "$(readlink -- "$LIBEXEC/sparrow")"
    fi
    swap_link "$LIBEXEC/sparrowd" "${daemon##*/}"
    swap_link "$LIBEXEC/sparrow" "${cli##*/}"
    install -d -m 0755 -- "$(dirname -- "$CLI_LINK")"
    if [[ -n ${DEST:-} ]]; then
        swap_link "$CLI_LINK" ../libexec/sparrow/sparrow
    else
        swap_link "$CLI_LINK" "$LIBEXEC/sparrow"
    fi
}

# The unit's ActiveState. is-active's exit status is 0 only for "active", so gating on it treats a
# unit that is starting, stopping or between automatic restarts as stopped.
unit_state() {
    "${SYSTEMCTL[@]}" show -p ActiveState --value "$SPARROW_UNIT" || echo unknown
}

# Refuse unless the unit is settled, active or stopped: switching image links under a unit that is
# starting, draining or between automatic restarts would race its start.
require_settled() {
    local state
    state=$(unit_state)
    case $state in
        active | inactive | failed) ;;
        *) die "$SPARROW_UNIT is $state; wait until it is active or stopped (deploy/stop.sh stops it)" ;;
    esac
}

unit_active() {
    "${SYSTEMCTL[@]}" is-active --quiet "$SPARROW_UNIT"
}

# What the kernel log on standard input says about denials of the daemon's AppArmor profile since
# START, in Unix seconds: "denied N", "incomplete" when it holds none but can lack one, or "none". The
# log is that of journalctl -o short-unix, from at least 10 seconds before START.
#
# The kernel logs at most 10 audit lines in 5 seconds, together with other messages under the same
# limit, and drops the rest. It reports the number with the next message under that limit after the 5
# seconds, whichever function sends it. So 10 messages in 5 seconds can hide a loss until a later
# audit line.
apparmor_log_answer() {
    awk -v start="$1" '
        { at[NR % 10] = $1 }
        NR >= 10 && $1 - at[(NR + 1) % 10] <= 5 { burst = $1 }
        / audit: / { audit = $1 }
        $1 < start { next }
        /apparmor="DENIED".*profile="sparrow"/ { denied++ }
        /: [0-9]+ callbacks suppressed/ || /audit_lost=[0-9]/ || / audit: .*(limit exceeded|audit_backlog=)/ { dropped = 1 }
        END {
            if (burst + 5 >= start && burst && audit <= burst + 5) dropped = 1
            print denied ? "denied " denied : dropped ? "incomplete" : "none"
        }'
}

# The daemon's typed status over its private socket, as JSON on stdout. A daemon that accepts the
# connection and does not answer within STATUS_SECONDS counts as a failure.
status_json() {
    local socket
    socket=$(config_value socket_path) || exit 1
    timeout "$STATUS_SECONDS" "$LIBEXEC/sparrow" "$socket" status
}

# The producers' socket from the configuration; empty when it sets none.
ingest_socket_path() {
    [[ -r $SPARROW_CONFIG ]] || die "cannot read $SPARROW_CONFIG"
    if grep -q '^[[:space:]]*ingest_socket_path[[:space:]]*=' "$SPARROW_CONFIG"; then
        config_value ingest_socket_path
    fi
}

# Whether the Unix socket at $1 accepts a connection.
socket_accepts() {
    python3 -I -c 'import socket, sys
s = socket.socket(socket.AF_UNIX); s.settimeout(5)
try: s.connect(sys.argv[1])
except OSError as e: sys.exit(f"{sys.argv[1]}: {e}")' "$1"
}

# Wait until the producers' socket accepts a connection, when the configuration sets one.
wait_ingest() {
    local socket deadline=$((SECONDS + INGEST_SECONDS)) reason
    socket=$(ingest_socket_path) || exit 1
    [[ -n $socket ]] || return 0
    while ! reason=$(socket_accepts "$socket" 2>&1); do
        ((SECONDS < deadline)) || die "the ingest socket accepts no connection within ${INGEST_SECONDS}s: $reason"
        sleep 1
    done
}

# One field of status_json's output.
status_field() {
    python3 -I -c 'import json,sys; v=json.load(sys.stdin); [v := v[k] for k in sys.argv[1:]]; print(v)' "$@"
}

# Field of a JSON document on stdin, by key path (a list index is a number); an object, a
# list, a boolean or null prints as JSON.
json_field() {
    python3 -I -c 'import json,sys; v=json.load(sys.stdin)
for k in sys.argv[1:]: v=v[int(k)] if isinstance(v,list) else v[k]
print(json.dumps(v) if isinstance(v,(dict,list,bool)) or v is None else v)' "$@"
}

# Wait until the started daemon answers status on its socket, or the unit fails.
wait_ready() {
    local deadline=$((SECONDS + READY_SECONDS))
    while ((SECONDS < deadline)); do
        if ! "${SYSTEMCTL[@]}" is-active --quiet "$SPARROW_UNIT"; then
            "${SYSTEMCTL[@]}" status --no-pager --lines=20 "$SPARROW_UNIT" >&2 || true
            die "$SPARROW_UNIT is not active"
        fi
        if status_json >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
    done
    die "$SPARROW_UNIT did not answer status within ${READY_SECONDS}s (a full disk makes it wait: see RECOVERY.md)"
}

# Stop the daemon through its SIGINT drain and report what it still held. When the stop
# fails, the last line names the state the unit is left in, and the exit status is 1.
drain_stop() {
    local socket main
    local -r STOP_FAILED="systemctl could not stop $SPARROW_UNIT, and nothing was started; the unit is"
    socket=$(config_value socket_path)
    local state
    state=$("${SYSTEMCTL[@]}" is-active "$SPARROW_UNIT" || true)
    case $state in
        active) ;;
        inactive | failed)
            note "$SPARROW_UNIT is $state"
            return 0 ;;
        *)
            # Activating covers a restart loop: stopping cancels the pending restart.
            "${SYSTEMCTL[@]}" stop "$SPARROW_UNIT" || die "$STOP_FAILED $(unit_state)"
            note "$SPARROW_UNIT was $state (no drain: the daemon was not serving); stopped"
            return 0 ;;
    esac
    if status_json >"$WORK/before-stop.json" 2>/dev/null; then
        python3 -I -c 'import json, sys
for w in json.load(open(sys.argv[1]))["consume_watches"]:
    if w["pending_claims"]:
        print("watch", w["id"], "holds", w["pending_claims"], "pending claim(s); they resume at the next start")' "$WORK/before-stop.json"
    else
        note "status unavailable before stop; stopping anyway"
    fi
    main=$("${SYSTEMCTL[@]}" show -p MainPID --value "$SPARROW_UNIT")
    "${SYSTEMCTL[@]}" stop "$SPARROW_UNIT" || die "$STOP_FAILED $(unit_state)"
    if [[ $("${SYSTEMCTL[@]}" show -p Result --value "$SPARROW_UNIT") != success ]]; then
        "${SYSTEMCTL[@]}" status --no-pager --lines=20 "$SPARROW_UNIT" >&2 || true
        die "$SPARROW_UNIT did not stop cleanly (pid $main) and is $(unit_state); the next start replays its log (RECOVERY.md, \"Crash recovery\")"
    fi
    if [[ -e $socket ]]; then
        die "the daemon exited but left $socket; it is removed at the next start under the store lock, never by hand"
    fi
    note "$SPARROW_UNIT stopped through its drain (pid $main); socket removed"
}

# The receipt every lifecycle script ends with.
# Each value is captured on its own line, so a failure stops the script rather than printing blank.
receipt() {
    local status state pid daemon cli previous fields store schema pressure watches durability
    status=$(status_json)
    state=$("${SYSTEMCTL[@]}" is-active "$SPARROW_UNIT" || true)
    pid=$("${SYSTEMCTL[@]}" show -p MainPID --value "$SPARROW_UNIT")
    daemon=$(readlink -- "$LIBEXEC/sparrowd")
    cli=$(readlink -- "$LIBEXEC/sparrow")
    previous=$(readlink -- "$LIBEXEC/sparrowd.previous" 2>/dev/null || echo none)
    fields=$(python3 -I -c 'import json, sys
v = json.load(sys.stdin)
print(v["store_id"], v["schema_version"], v["pressure"]["phase"], len(v["consume_watches"]),
      v["durability"]["failure"])' <<<"$status")
    # The failure, last, may hold spaces.
    read -r store schema pressure watches durability <<<"$fields"
    {
        printf 'receipt: unit=%s state=%s pid=%s\n' "$SPARROW_UNIT" "$state" "$pid"
        printf 'receipt: daemon=%s cli=%s previous=%s\n' "$daemon" "$cli" "$previous"
        printf 'receipt: store_id=%s schema=%s pressure=%s durability_failure=%s watches=%s\n' \
            "$store" "$schema" "$pressure" "$durability" "$watches"
    } || true
}

# Copy-on-write is off for the store. On btrfs, a file or directory created in a directory
# that carries the no-copy-on-write attribute (chattr +C) inherits it. So the attribute is set on
# a directory before anything is written there. A file that already holds data keeps
# copy-on-write, so an existing store is rewritten by copy while it is closed
# (require_store_layout refuses it). btrfs refuses a reflink between a copy-on-write file and a
# no-copy-on-write one, and cp --reflink=auto then copies every byte. So a copy's directory takes
# its source's attribute (match_copy_on_write).

on_btrfs() {
    [[ $(findmnt -no FSTYPE -T "$1" 2>/dev/null) == btrfs ]]
}

no_copy_on_write() {
    local flags
    flags=$(lsattr -d -- "$1" 2>/dev/null) || return 1
    [[ ${flags%% *} == *C* ]]
}

# The number of regular files under $1 that still have copy-on-write.
copy_on_write_files() (
    set -o pipefail
    cd -- "$1" || exit 1
    # lsattr separates results with line breaks. Print only the flags for a path
    # that contains a line break, including one in a parent directory.
    find . -type f \( -path $'*\n*' -exec bash -c '
        for file; do
            flags=$(lsattr -d -- "$file") || exit 1
            printf "%s\n" "${flags%% *}"
        done
    ' bash {} + -o -exec lsattr -d -- {} + \) | awk '$1 !~ /C/ { count++ } END { print count + 0 }'
)

# Switch copy-on-write off for DIR where its filesystem has the attribute. It is never a failure
# for the caller. A directory that already holds copy-on-write files is left as it is, because new
# files would inherit the attribute and the store would be mixed, so no reflink copy of it would
# works. Restart refuses such a store (require_store_layout).
switch_off_copy_on_write() {
    local dir=$1 output count
    if [[ -n ${DEST:-} ]]; then
        note "staged, not run: chattr +C $dir"
        return 0
    fi
    on_btrfs "$dir" || return 0
    no_copy_on_write "$dir" && return 0
    if ! count=$(copy_on_write_files "$dir"); then
        note "could not check existing file attributes in $dir, so its attributes stay unchanged"
        return 0
    fi
    if ((count > 0)); then
        note "$dir holds copy-on-write files; it is left as it is, and restart refuses it (deploy/RECOVERY.md)"
        return 0
    fi
    output=$(chattr +C -- "$dir" 2>&1) || note "copy-on-write stays on for $dir: $output"
}

# Give the empty directory DIR the copy-on-write attribute of SOURCE's directory, so that a reflink
# copy of SOURCE into DIR shares extents instead of copying every byte.
match_copy_on_write() {
    local source=$1 dir=$2 flag=-C output
    on_btrfs "$dir" || return 0
    no_copy_on_write "$source" && flag=+C
    output=$(chattr "$flag" -- "$dir" 2>&1) || die "cannot chattr $flag $dir to match $source: $output"
}

# Bytes available to an unprivileged writer on the filesystem holding PATH. Run it in a command
# substitution followed by "|| exit 1", since die there ends only the subshell.
free_bytes() {
    local free
    free=$(df -B1 --output=avail -- "$1" | tail -n 1) || die "cannot read the free space of $1"
    free=${free//[[:space:]]/}
    [[ $free =~ ^[0-9]+$ ]] || die "df reports no free space for $1"
    printf '%s\n' "$free"
}

# Refuse while any process holds a file under the store DIR open. find reads each descriptor's
# link target itself, where a shell loop forks once per descriptor on the host.
refuse_open_store() {
    local holder
    local pattern=${1//[\\*?[]/\\&}   # -lname reads glob characters; the path is literal
    holder=$(find /proc/[0-9]*/fd -maxdepth 1 -lname "$pattern/*" -print -quit 2>/dev/null || true)
    [[ -z $holder ]] || die "process ${holder#/proc/} still holds a file in $1 open; stop the daemon first"
}

# The listing the store copy is compared by: every directory (name, type, mode) and every other
# entry (name, type, size, mode, link target) under DIR, sockets left out, sorted. A directory's
# size counts its entry names, so it is not listed.
store_listing() (
    set -o pipefail
    cd -- "$1" || exit 1
    find . ! -type s \( -type d -printf '%P\0%y %m\0\0' -o -printf '%P\0%y %s %m\0%l\0' \) |
        while IFS= read -r -d '' path && IFS= read -r -d '' metadata && IFS= read -r -d '' target; do
            printf '%q %s %q\0' "$path" "$metadata" "$target"
        done | LC_ALL=C sort -z
)

store_listings_match() (
    local lists
    lists=$(mktemp -d) || exit 1
    trap 'rm -f -- "$lists/source" "$lists/copy"; rmdir -- "$lists"' EXIT
    store_listing "$1" > "$lists/source" || exit 1
    store_listing "$2" > "$lists/copy" || exit 1
    cmp -s -- "$lists/source" "$lists/copy"
)

store_file_bytes_match() (
    cd -- "$1" || exit 1
    find . -type f -exec bash -c '
        copy=$1
        shift
        for file; do
            cmp -s -- "$file" "$copy/$file" || {
                printf "the copy of %q differs from the source\n" "$file" >&2
                exit 1
            }
        done
    ' bash "$2" {} +
)

# Whether a reflink copy of the store DIR can share its extents.
can_reflink_store() {
    local count
    on_btrfs "$1" && no_copy_on_write "$1" || return 1
    count=$(copy_on_write_files "$1") || return 1
    ((count == 0))
}

# The checks that precede a store copy, all before anything changes: DEST is a new name in an
# existing directory outside SOURCE, and the filesystem has the room. Prints "reflink" or "full",
# the method keep_store_copy will use, and the bytes SOURCE holds. Free space must exceed the
# store's size plus 10 GiB in both methods: a reflink copy writes almost nothing at first, but it
# holds every extent the running store later rewrites or compacts away, so in the end it can cost
# the whole store.
check_store_copy() {
    local source dest parent method need free
    source=$(realpath -e -- "$1") || die "$1 does not exist"
    dest=$2
    [[ $dest == /* && $dest != *..* ]] || die "the store copy $dest is not an absolute path without .."
    [[ ! -e $dest && ! -L $dest ]] || die "the store copy $dest already exists; choose a new name"
    [[ ! -e $dest.partial ]] || die "$dest.partial is left from an earlier attempt; inspect it and remove it"
    parent=$(realpath -e -- "$(dirname -- "$dest")") || die "the directory of $dest does not exist"
    [[ $parent/ != "$source"/* ]] || die "the store copy $dest lies inside $source"
    [[ -d $parent && -w $parent && -x $parent ]] || die "$parent is not a directory this user can create in"
    if can_reflink_store "$source"; then method=reflink; else method=full; fi
    if [[ $method == reflink ]]; then
        [[ $(findmnt -no SOURCE -T "$source" | sed 's/\[.*//') == "$(findmnt -no SOURCE -T "$parent" | sed 's/\[.*//')" ]] \
            || die "$parent is not on the filesystem of $source; a reflink copy needs the same one"
    fi
    need=$(du -s -B1 -- "$source" | cut -f1)
    free=$(free_bytes "$parent") || exit 1
    ((free > need + 10 * 1024 ** 3)) \
        || die "only $free bytes free in $parent; a copy of $source (${need} bytes) needs that plus 10 GiB"
    printf '%s %s\n' "$method" "$need"
}

# Copy the closed store SOURCE to the new directory DEST: a reflink copy when check_store_copy says
# reflink, a full copy with a byte comparison of every file when it says full. The copy is made
# in DEST.partial, listed against SOURCE and renamed to DEST only when the listing matches, so a
# DEST that exists is a complete copy. Nothing in SOURCE changes. The Unix sockets a closed store
# can leave are neither copied nor compared.
keep_store_copy() {
    local source dest method files bytes
    source=$(realpath -e -- "$1") || die "$1 does not exist"
    dest=$2
    method=$(check_store_copy "$source" "$dest") || exit 1
    method=${method%% *}
    refuse_open_store "$source"
    mkdir -- "$dest.partial"
    match_copy_on_write "$source" "$dest.partial"
    if [[ $method == reflink ]]; then
        cp -a --reflink=always -- "$source/." "$dest.partial/" \
            || die "reflink copy of $source failed; $source is unchanged and $dest.partial is kept for inspection"
    else
        cp -a --reflink=never -- "$source/." "$dest.partial/" \
            || die "copy of $source failed; $source is unchanged and $dest.partial is kept for inspection"
    fi
    find "$dest.partial" -type s -delete
    store_listings_match "$source" "$dest.partial" \
        || die "the copy's file list differs from $source or cannot be read; $source is unchanged and $dest.partial is kept"
    if [[ $method == full ]]; then
        store_file_bytes_match "$source" "$dest.partial" \
            || die "file comparison failed; $source is unchanged and $dest.partial is kept"
    fi
    files=$(find "$dest.partial" -type f -printf . | wc -c)
    bytes=$(find "$dest.partial" -type f -printf '%s\n' | awk '{s += $1} END {print s + 0}')
    sync -f -- "$dest.partial"
    mv -T -- "$dest.partial" "$dest"
    sync -f -- "$dest"
    note "kept a $method copy of $source at $dest: $files files, $bytes bytes"
}

# Refuse a store that is not in the no-copy-on-write layout. On btrfs, install.sh sets the attribute
# on the empty store directory, so every file created there has no copy-on-write. A directory without
# the attribute, or one holding a file with copy-on-write, is the old layout. Restart does not
# convert it: the check runs before the daemon is stopped and changes nothing.
require_store_layout() {
    local data=$1 flags count
    [[ -d $data ]] || die "$data is not a directory"
    on_btrfs "$data" || return 0
    flags=$(lsattr -d -- "$data") || die "cannot read copy-on-write attributes of $data"
    if [[ ${flags%% *} == *C* ]]; then
        count=$(copy_on_write_files "$data") || die "cannot check file attributes under $data"
        if ((count == 0)); then
            return 0
        fi
    fi
    die "$data is in the old layout: it lacks the no-copy-on-write attribute or holds files with copy-on-write. Restart does not convert a store; see deploy/RECOVERY.md, Store in the old layout"
}

# The tmpfiles entry that gives ACCOUNT the ingest directory DIR: entry to the directory, and a default
# ACL that gives read and write access to each socket the daemon binds there. A default mask rw- keeps
# the daemon's exact-mode checks true: its chmod to 0660 sets the mask. The type is `a`, which sets the
# ACL of the directory only. The type `A` is recursive: on a bound socket it replaces the account's
# write access with r-x and narrows the mask, so every client loses the socket until the next bind.
ingest_acl_entry() {
    printf 'a %s - - - - u:%s:r-x,d:u::rw-,d:u:%s:rw-,d:g::rw-,d:m::rw-,d:o::---\n' "$2" "$1" "$1"
}

# Whether ACCOUNT can read and write the bound socket SOCKET through its ACL. getfacl marks an entry
# that the mask narrows with `#effective`, so the whole line matches only when the access is in force.
ingest_socket_grants() {
    grep -qxF "user:$1:rw-" <<<"$(getfacl -p -- "$2" 2>/dev/null)"
}

# Write the unit drop-in for archive directory $1 to file $2, from deploy/config/archive.conf.example.
render_archive_dropin() {
    # A backslash, an ampersand and the delimiter are text in the directory, not sed syntax.
    local directory
    directory=$(printf '%s' "$1" | sed 's/[\\&|]/\\&/g')
    sed "s|/<archive-dir>|$directory|g" "$DEPLOY_DIR/config/archive.conf.example" >"$2"
}
