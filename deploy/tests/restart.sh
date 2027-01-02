#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks what deploy/restart.sh leaves behind when the new image does not come up: the old image
# runs again after a stop that is not clean, a link switch that fails, and a switch or a rollback
# within one schema. A stop that systemd refuses names the state of the unit, the unit is stopped
# after a crash of a newer schema, two images that fail are left to systemd, a daemon with another
# store identity is stopped, and a daemon that waits for a condition keeps running. It also checks that
# deploy/check.sh refuses a process that does not run the installed image, and an ingest socket that
# takes no connection. A stub systemctl and stub images stand in for the service, so it runs
# as an unprivileged user and touches no host state. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
deploy=$here/..
work=$(mktemp -d "${TMPDIR:-/tmp}/restart-test.XXXXXX")
stop_stub() { if [[ -f $work/pid ]]; then kill "$(<"$work/pid")" 2>/dev/null || true; rm -f -- "$work/pid"; fi; }
trap 'stop_stub; rm -rf -- "$work"' EXIT
fail() { printf 'restart: FAIL: %s\n' "$*" >&2; [[ ! -f $work/out ]] || cat -- "$work/out" >&2; exit 1; }

mkdir -p "$work/stub" "$work/bin" "$work/store"
export WORK_STUB=$work PATH=$work/stub:$PATH
export SPARROW_SCOPE=user SPARROW_UNIT=restart-test.service SPARROW_PREFIX=$work/prefix SPARROW_CONFIG=$work/server.toml
export SPARROW_BIN=$work/bin SPARROW_READY_SECONDS=2 SPARROW_INGEST_SECONDS=3 SPARROW_STATUS_SECONDS=1
libexec=$work/prefix/libexec/sparrow
# restart.sh refuses a store with copy-on-write on btrfs; other filesystems lack the attribute.
chattr +C "$work/store" 2>/dev/null || true

cat > "$work/server.toml" <<TOML
socket_path = "$work/store/rpc.sock"
data_dir = "$work/store"
segment_store_path = "$work/segments"
ingest_socket_path = "$work/ingest.sock"
ingest_socket_gid = $(id -g)
TOML

# A listener for the ingest socket. It is the unit's main process.
cat > "$work/stub/listen.py" <<'PY'
import os, signal, socket, sys
path = sys.argv[1]
if len(sys.argv) > 2:
    s = socket.socket(socket.AF_UNIX); s.bind(path); os.chmod(path, 0o660); s.listen(64)
signal.pause()
PY

# KIND names a fault: crash and deaf (no ingest socket), mute (no status), late (answers status once
# and then hangs), wait (runs and waits for space), other (another store), once (one start only),
# unclean (the stop ends in a timeout), litter (the stop leaves the socket), halfstop (systemctl fails
# and the daemon has ended), stuck (systemctl fails and the daemon runs),
# deaflinger (deaf, and its stop goes on after systemctl was killed), signal (the start ends with a SIGTERM to the script), replays and fills (from the second start on it
# runs without an answer, and fills waits for space),
# readerwrites, readerfails and readerdeaf (a segment of version 3 at the stop, at a start that
# fails, or from a daemon that then takes no connection).
# The stub reads the kind of the selected image from its last word and keeps the unit's state in files.
cat > "$work/stub/systemctl" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
[[ $1 != --user ]] || shift
state() { cat "$WORK_STUB/state"; }
image=$(readlink "$SPARROW_PREFIX/libexec/sparrow/sparrowd")
kind=${image##*-}
case $1 in
    start)
        printf 'start %s\n' "$image" >> "$WORK_STUB/calls"
        rm -f "$WORK_STUB/store/rpc.sock"
        # The image `once` comes up at its first start only.
        [[ $kind != once || $(grep -c 'once$' "$WORK_STUB/calls") == 1 ]] || kind=crash
        case $kind in
            readerfails) cp -- "$WORK_STUB/newer.gts" "$WORK_STUB/segments/2.gts"; echo failed > "$WORK_STUB/state"; exit 0 ;;
            readerdeaf) cp -- "$WORK_STUB/newer.gts" "$WORK_STUB/segments/2.gts"; python3 -I "$WORK_STUB/stub/listen.py" "$WORK_STUB/ingest.sock" > /dev/null 2>&1 & ;;
            crash*) echo failed > "$WORK_STUB/state"; exit 0 ;;
            deaf* | wait*) python3 -I "$WORK_STUB/stub/listen.py" "$WORK_STUB/ingest.sock" > /dev/null 2>&1 & ;;
            *) python3 -I "$WORK_STUB/stub/listen.py" "$WORK_STUB/ingest.sock" bind > /dev/null 2>&1 & ;;
        esac
        echo $! > "$WORK_STUB/pid"; echo active > "$WORK_STUB/state"
        # The parent is the subshell of the step, and its parent is the script.
        [[ $kind != signal ]] || kill -TERM "$(ps -o ppid= -p "$PPID" | tr -d ' ')" "$PPID" ;;
    stop)
        printf 'stop\n' >> "$WORK_STUB/calls"
        [[ $kind != stuck ]] || exit 4
        # The reader of the script's output ends during the stop.
        if [[ -f $WORK_STUB/reader ]]; then kill "$(<"$WORK_STUB/reader")"; rm -- "$WORK_STUB/reader"; sleep 0.2; fi
        if [[ $kind == deaflinger && $(state) == active ]]; then
            echo deactivating > "$WORK_STUB/state"
            (sleep 0.5; kill "$(<"$WORK_STUB/pid")"; rm -f "$WORK_STUB/pid"; echo inactive > "$WORK_STUB/state") > /dev/null 2>&1 &
            exit 143
        fi
        while [[ $(state) == deactivating ]]; do sleep 0.1; done
        [[ $kind != readerwrites ]] || cp -- "$WORK_STUB/newer.gts" "$WORK_STUB/segments/2.gts"
        [[ ! -f $WORK_STUB/pid ]] || { kill "$(<"$WORK_STUB/pid")"; rm -f "$WORK_STUB/pid"; }
        rm -f "$WORK_STUB/ingest.sock"; echo inactive > "$WORK_STUB/state"
        case $kind in
            unclean) echo failed > "$WORK_STUB/state" ;;
            litter) : > "$WORK_STUB/store/rpc.sock" ;;
            halfstop) echo failed > "$WORK_STUB/state"; exit 1 ;;
        esac ;;
    is-active) [[ ${2:-} == --quiet ]] || state; [[ $(state) == active ]] ;;
    show)
        case $* in
            *ActiveState*) state ;;
            *MainPID*) cat "$WORK_STUB/pid" 2>/dev/null || echo 0 ;;
            *Result*) if [[ $kind == unclean ]]; then echo timeout; else echo success; fi ;;
            *StatusText*) if [[ $kind == wait* || $kind == fills ]]; then echo 'waiting to open the store: only 5 bytes free'; else echo starting; fi ;;
            *) echo 0 ;;
        esac ;;
    status | reset-failed) ;;
    *) printf 'stub systemctl: %s\n' "$*" >&2; exit 2 ;;
esac
STUB
# mv replaces the image links. The file `links` names the fault: `all` fails every replacement, and
# `cli` fails the first one of the CLI link, when the daemon link already names the new image.
cat > "$work/stub/mv" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
fault=$(cat "$WORK_STUB/links" 2>/dev/null || true)
case $fault:${*: -1} in
    all:*/libexec/sparrow/sparrow | all:*/libexec/sparrow/sparrowd | all:*/libexec/sparrow/*.previous) exit 1 ;;
    cli:*/libexec/sparrow/sparrow) rm -- "$WORK_STUB/links"; exit 1 ;;
esac
PATH=${PATH#*:} exec mv "$@"
STUB
chmod +x "$work/stub/systemctl" "$work/stub/mv"

# image SCHEMA KIND: a daemon and a CLI. The CLI of a mute image never answers, and the CLI of an
# other-store image names another store.
image() {
    local store=store:one mute='' reads='' refuses=''
    [[ $2 != other* ]] || store=store:two
    [[ $2 != mute* && $2 != wait* ]] || mute='sleep 30'
    # shellcheck disable=SC2016  # the CLI expands it
    [[ $2 != late* ]] || mute='if [ -e "$WORK_STUB/answered" ]; then sleep 30; fi; : > "$WORK_STUB/answered"'
    # shellcheck disable=SC2016  # the CLI expands it
    [[ $2 != replays && $2 != fills ]] || mute='[ "$(grep -c "^start.*-'$2'\$" "$WORK_STUB/calls")" -lt 2 ] || sleep 30'
    [[ $2 != reader* ]] || reads='; reads segment registry versions 1 3'
    # shellcheck disable=SC2016  # the daemon expands it
    [[ $2 != refuses ]] || refuses='[ "$1" != --check-config ] || { echo "unknown field in $2"; exit 78; }'
    printf '#!/bin/sh\n%s\necho "usage: sparrowd --config %s%s"\n' "$refuses" "$2" "$reads" > "$work/bin/sparrowd-schema$1-$2"
    cat > "$work/bin/sparrow-schema$1-$2" <<CLI
#!/bin/sh
[ \$# -gt 0 ] || { echo "usage: sparrow $2"; exit 0; }
$mute
echo '{"store_id":"$store","schema_version":$1,"pressure":{"phase":"ready"},"durability":{"failure":null},"consume_watches":[]}'
CLI
    chmod +x "$work/bin/"*"-schema$1-$2"
}
for spec in "7 older" "7 good" "7 next" "7 crash" "7 deaf" "7 mute" "7 other" "7 once" "7 late" "7 wait" "7 unclean" "7 litter" "7 halfstop" "7 signal" "7 deaflinger" "7 replays" "7 fills" "7 stuck" "7 refuses" "7 reader" "7 readerwrites" "7 readerfails" "7 readerdeaf" "8 crash8" "8 mute8" "8 wait8"; do
    read -r schema kind <<<"$spec"
    image "$schema" "$kind"
done

# begin KIND: the unit runs schema 7 image KIND, and `older` is its rollback.
begin() {
    stop_stub
    rm -rf -- "$work/prefix" "$work/calls" "$work/ingest.sock" "$work/answered" "$work/links"
    mkdir -p "$libexec"
    cp -- "$work"/bin/* "$libexec/"
    ln -s "sparrowd-schema7-$1" "$libexec/sparrowd"
    ln -s "sparrow-schema7-$1" "$libexec/sparrow"
    ln -s sparrowd-schema7-older "$libexec/sparrowd.previous"
    ln -s sparrow-schema7-older "$libexec/sparrow.previous"
    systemctl --user start "$SPARROW_UNIT"
    # shellcheck source-path=SCRIPTDIR source=../lib.sh
    (source "$deploy/lib.sh"; wait_ingest)
}
# expect NAME STATUS STATE CURRENT PREVIOUS ARGS...: run restart.sh and compare what it leaves.
expect() {
    local name=$1 want=$2 state=$3 current=$4 previous=$5 got=0
    shift 5
    bash "$deploy/restart.sh" "$@" > "$work/out" 2>&1 || got=$?
    [[ $got == "$want" ]] || fail "$name: exit $got, not $want"
    [[ $(<"$work/state") == "$state" ]] || fail "$name: the unit is $(<"$work/state"), not $state"
    [[ $(readlink "$libexec/sparrowd") == "sparrowd-$current" && $(readlink "$libexec/sparrow") == "sparrow-$current" ]] \
        || fail "$name: the links name $(readlink "$libexec/sparrowd"), not $current"
    [[ $(readlink "$libexec/sparrowd.previous") == "sparrowd-$previous" && $(readlink "$libexec/sparrow.previous") == "sparrow-$previous" ]] \
        || fail "$name: the rollback is $(readlink "$libexec/sparrowd.previous"), not $previous"
}

begin good; expect "a good image" 0 active schema7-next schema7-good --rev next
for kind in crash deaf mute late; do
    begin good; expect "a $kind image" 3 active schema7-good schema7-older --rev "$kind"
done
begin good; expect "a failed image of a newer schema" 1 inactive schema8-crash8 schema7-good --rev crash8
begin good; expect "a newer schema that still opens" 1 active schema8-mute8 schema7-good --rev mute8
begin good; expect "a newer schema that waits" 1 active schema8-wait8 schema7-good --rev wait8
# Segment files: version 3 is read by the reader images only.
segment() { mkdir -p "$work/segments"; printf '\x87\x01\x02%b\x01' "\\x0$2" > "$work/segments/$1.gts"; }
segment newer 3; mv -- "$work/segments/newer.gts" "$work/newer.gts"
segment 1 1
begin good; expect "an image that reads the old segments" 0 active schema7-reader schema7-good --rev reader
expect "a rollback before a newer segment" 0 active schema7-good schema7-reader --rollback
begin good; expect "a switch before a newer segment" 0 active schema7-reader schema7-good --rev reader
segment 2 3
expect "a rollback to an image that cannot read a segment" 1 active schema7-reader schema7-good --rollback
[[ $(grep -c '^stop' "$work/calls") == 1 ]] || fail "a rollback to an image that cannot read a segment: the daemon was stopped"
[[ $(tail -n 1 "$work/out") == *'registry version 3'* ]] || fail "a rollback to an image that cannot read a segment: the version is not named"
rm -- "$work/segments/2.gts"
begin readerwrites; expect "a newer segment written at the stop" 3 active schema7-readerwrites schema7-older --rollback
[[ $(tail -n 1 "$work/out") == *'runs again'* ]] || fail "a newer segment written at the stop: the result is not named"
rm -- "$work/segments/2.gts"
begin good; expect "a failed image that left a newer segment" 1 inactive schema7-readerfails schema7-good --rev readerfails
rm -- "$work/segments/2.gts"
begin good; expect "a deaf image that left a newer segment" 1 active schema7-readerdeaf schema7-good --rev readerdeaf
[[ $(grep -c '^stop' "$work/calls") == 1 ]] || fail "a deaf image that left a newer segment: the daemon was stopped"
rm -r -- "$work/segments"
begin good; expect "an image that waits" 1 active schema7-wait schema7-good --rev wait
grep -q 'waiting to open the store: only 5 bytes free' "$work/out" || fail "an image that waits: the reason is not named"
begin good
# shellcheck disable=SC2031  # only the subshell of begin sources lib.sh
systemctl --user stop "$SPARROW_UNIT"
expect "a unit stopped before" 1 inactive schema7-good schema7-older --rev crash
for kind in unclean litter halfstop; do
    begin "$kind"; expect "a stop that ends $kind" 3 active "schema7-$kind" schema7-older --rev next
    [[ $(grep '^start' "$work/calls" | sort -u) == "start sparrowd-schema7-$kind" ]] || fail "a stop that ends $kind: another image was started"
    [[ $(tail -n 1 "$work/out") == *"did not stop cleanly; sparrowd-schema7-$kind runs again" ]] || fail "a stop that ends $kind: the result is not named"
done
for fault in all cli; do
    begin good; echo "$fault" > "$work/links"
    expect "links that fail ($fault)" 3 active schema7-good schema7-older --rev next
    grep -q 'start sparrowd-schema7-next' "$work/calls" && fail "links that fail ($fault): the new image was started"
done
begin good
ln -sfn sparrowd-schema7-crash "$libexec/sparrowd.previous"; ln -sfn sparrow-schema7-crash "$libexec/sparrow.previous"
expect "a rollback that fails" 3 active schema7-good schema7-crash --rollback
begin good; expect "a switch that a signal interrupts" 3 active schema7-good schema7-older --rev signal
begin good; expect "a failed image whose stop outlives systemctl" 3 active schema7-good schema7-older --rev deaflinger
begin good
rm -f -- "$work/output"; mkfifo "$work/output"
cat "$work/output" > /dev/null & echo $! > "$work/reader"
got=0; bash "$deploy/restart.sh" --rev next > "$work/output" 2>&1 || got=$?
[[ $got == 0 && $(<"$work/state") == active && $(readlink "$libexec/sparrowd") == sparrowd-schema7-next ]] \
    || fail "output that is lost at the stop: exit $got, the unit is $(<"$work/state")"
begin unclean; expect "the same image after a stop that is not clean" 0 active schema7-unclean schema7-older --rev unclean
begin replays; expect "an old image that replays its log" 1 active schema7-replays schema7-older --rev crash
[[ $(tail -n 1 "$work/calls") == start* ]] || fail "an old image that replays its log: it was stopped"
begin fills; echo all > "$work/links"; expect "an old image that waits" 1 active schema7-fills schema7-older --rev next
[[ $(tail -n 1 "$work/out") == *'links could not be switched'*'waiting to open the store'* ]] || fail "an old image that waits: the cause is not named"
begin good; echo all > "$work/links"
# shellcheck disable=SC2031  # only the subshell of begin sources lib.sh
systemctl --user stop "$SPARROW_UNIT"
expect "links that fail under a stopped unit" 1 inactive schema7-good schema7-older --rev next
begin stuck; expect "an old daemon that systemd does not stop" 1 active schema7-stuck schema7-older --rev next
[[ $(tail -n 1 "$work/out") == *'could not stop'*'the unit is active' ]] || fail "an old daemon that systemd does not stop: the state is not named"
[[ $(grep -c '^start' "$work/calls") == 1 ]] || fail "an old daemon that systemd does not stop: an image was started"
begin good; expect "another store identity" 1 inactive schema7-other schema7-good --rev other
[[ $(grep -c '^start' "$work/calls") == 2 ]] || fail "another store identity: a further image was started"
begin once; expect "two images that fail" 1 failed schema7-once schema7-older --rev crash

# A configuration the script cannot read is refused while the old daemon still runs.
begin good
sed -i "s/^\(ingest_socket_path = \)\"\(.*\)\"/\1'\2'/" "$work/server.toml"
expect "an unreadable ingest path" 1 active schema7-good schema7-older --rev next
grep -qx stop "$work/calls" && fail "an unreadable ingest path: the old daemon was stopped"
sed -i "s/^\(ingest_socket_path = \)'\(.*\)'/\1\"\2\"/" "$work/server.toml"

# The same for a configuration that the new image does not accept, with --rollback too.
begin good; expect "a configuration the image refuses" 1 active schema7-good schema7-older --rev refuses
[[ $(tail -n 1 "$work/out") == *"unknown field in $work/server.toml" ]] || fail "a configuration the image refuses: the cause is not named"
ln -sfn sparrowd-schema7-refuses "$libexec/sparrowd.previous"; ln -sfn sparrow-schema7-refuses "$libexec/sparrow.previous"
expect "a rollback to an image that refuses the configuration" 1 active schema7-good schema7-refuses --rollback
grep -qx stop "$work/calls" && fail "a configuration the image refuses: the old daemon was stopped"

# check.sh reads the process behind the unit, so a stub process is never the installed image.
begin good
bash "$deploy/check.sh" > "$work/out" 2>&1 && fail "check.sh passes a process that runs another image"
grep -q '^FAIL  process .* runs an image with SHA-256' "$work/out" || fail "check.sh does not name the image that runs"
grep -q '^PASS  installed image equals the kept' "$work/out" || fail "check.sh does not compare the kept image"
grep -q '^PASS  ingest socket' "$work/out" || fail "check.sh does not accept a serving ingest socket"
kill "$(<"$work/pid")"
bash "$deploy/check.sh" > "$work/out" 2>&1 || true
grep -q '^FAIL  ingest socket .*refused' "$work/out" || fail "check.sh passes an ingest socket that takes no connection"
printf 'changed\n' >> "$libexec/sparrowd-schema7-good"
bash "$deploy/check.sh" > "$work/out" 2>&1 || true
grep -q '^FAIL  installed image .* differs from the kept' "$work/out" || fail "check.sh passes a changed image"
printf 'restart: PASS\n'
