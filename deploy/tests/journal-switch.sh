#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks deploy/journal-switch.sh with a stub systemctl, journalctl, mv and stub forwarder images: a
# successful switch with a newer and shorter cursor, a stopped unit, an image that starts and then
# crashes, one that is restarted at once, one that holds its events after its first report, one that
# delivers nothing, one that reports once, one that moves the cursor back, a link switch that fails once and
# one that keeps failing, links that cannot be restored, a stop that ends in failed, a lost terminal
# during the stop, a rollback, and a refusal of the running image. It runs as an unprivileged user and
# touches no host state. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
deploy=$here/..
work=$(mktemp -d "${TMPDIR:-/tmp}/journal-switch-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
fail() { printf 'journal-switch: FAIL: %s\n' "$*" >&2; [[ ! -f $work/out ]] || cat -- "$work/out" >&2; exit 1; }

mkdir -p "$work/stub" "$work/bin" "$work/prefix/libexec/sparrow" "$work/state/system"
export PATH=$work/stub:$PATH
export SPARROW_SCOPE=user SPARROW_UNIT=journal-test-daemon.service SPARROW_JOURNAL_UNIT=journal-test@system.service
export SPARROW_PREFIX=$work/prefix SPARROW_BIN=$work/bin SPARROW_JOURNAL_CONFIG=$work/journal.toml
export SPARROW_JOURNAL_SECONDS=4
libexec=$work/prefix/libexec/sparrow
printf 'state_dir = "%s"\n' "$work/state" > "$work/journal.toml"
cursor=$work/state/system/cursor
printf '%s' 's=aa;i=10;b=bb;m=1;t=1000000;x=1' > "$cursor"

# A forwarder image: it prints the usage line that journal-switch.sh checks for.
image() {
    printf '#!/bin/sh\necho "usage: sparrow-journal --config FILE system|user"\nexit 1\n' > "$work/bin/sparrow-journal-schema77-$1"
    chmod 0755 "$work/bin/sparrow-journal-schema77-$1"
}
for name in old1 new2 crash3 held4 back5 stuck6 loop7 idle8 once9; do image "$name"; done
cp "$work/bin/sparrow-journal-schema77-old1" "$libexec/"
ln -sfn sparrow-journal-schema77-old1 "$libexec/sparrow-journal"

# systemctl: the unit's state and process number are files. An image named crash is active once and then
# restarting; one named loop is always active, on a new process each time; one named back moves the
# cursor back; every other start moves it on, to a shorter text.
cat > "$work/stub/systemctl" <<'STUB'
#!/bin/sh
[ "$1" = --user ] && shift
command=$1
case $command in
    show)
        case $3 in
            ActiveState)
                now=$(cat "$W/unit")
                echo "$now"
                case $(readlink "$LINK")$now in *crash*active) echo activating > "$W/unit" ;; esac ;;
            MainPID)
                pid=$(cat "$W/pid")
                echo "$pid"
                case $(readlink "$LINK") in *loop*) echo $((pid + 1)) > "$W/pid" ;; esac ;;
        esac ;;
    start)
        echo active > "$W/unit"
        echo $(($(cat "$W/pid") + 1)) > "$W/pid"
        rm -f "$W/reported"
        case $(readlink "$LINK") in
            *stuck*) touch "$W/link-fails"; echo failed > "$W/unit"; exit 1 ;;
            *back*) printf '%s' 's=aa;i=1;b=bb;m=1;t=1;x=1' > "$CURSOR" ;;
            *) n=$(($(cat "$W/starts") + 1)); echo "$n" > "$W/starts"
               printf 's=aa;i=%x;t=1000000' $((32 + n)) > "$CURSOR" ;;
        esac ;;
    stop)
        if [ -f "$W/hangup" ]; then rm -f "$W/hangup"; kill -HUP "$PPID"; fi
        if [ -f "$W/stop-fails" ]; then echo failed > "$W/unit"; exit 1; fi
        echo inactive > "$W/unit" ;;
    reset-failed) ;;
    *) exit 2 ;;
esac
STUB
# journalctl: the first reading has the report of the start, and a later one also has the next report and
# a line about a skipped entry.
cat > "$work/stub/journalctl" <<'STUB'
#!/bin/sh
counts() { echo "{\"instance\":\"system\",\"confirmed\":$1,\"spool_bytes\":0,\"held\":$2}"; }
case $1 in
    _PID=*)
        [ "$1" = "_PID=$(cat "$W/pid")" ] || exit 1
        counts 5 null
        if [ ! -f "$W/reported" ]; then touch "$W/reported"; exit 0; fi
        case $(readlink "$LINK") in
            *once*) ;;
            *held*) counts 6 '"refused"' ;;
            *idle*) counts 5 null ;;
            *) counts 6 null ;;
        esac
        echo '{"instance":"system","unreadable":1,"skipped":"a reason"}' ;;
    *) echo 'an entry' ;;
esac
STUB
# mv: fails when it renames onto the forwarder link, once or for as long as the file says.
cat > "$work/stub/mv" <<'STUB'
#!/bin/sh
case $* in
    *"/sparrow-journal")
        if [ -f "$W/link-fails-once" ]; then rm -f "$W/link-fails-once"; exit 1; fi
        [ ! -f "$W/link-fails" ] || exit 1 ;;
esac
exec /bin/mv "$@"
STUB
chmod +x "$work/stub/"*
export W=$work LINK=$libexec/sparrow-journal CURSOR=$cursor
echo active > "$work/unit"
echo 0 > "$work/starts"
echo 42 > "$work/pid"

# run STATUS ARGS...: the script must exit with STATUS.
run() {
    local want=$1 got=0
    shift
    "$deploy/journal-switch.sh" "$@" >"$work/out" 2>&1 || got=$?
    [[ $got == "$want" ]] || fail "$*: exit $got, not $want"
}
# runs IMAGE STATE CHECK: the link names IMAGE and the unit is in STATE.
runs() {
    [[ $(readlink "$LINK") == "sparrow-journal-schema77-$1" ]] || fail "$3: the link is $(readlink "$LINK")"
    [[ $(cat "$work/unit") == "$2" ]] || fail "$3: the unit is $(cat "$work/unit"), not $2"
}

run 0 --rev new2
runs new2 active "a switch to an image whose cursor is newer and shorter"
[[ $(readlink "$libexec/sparrow-journal.previous") == sparrow-journal-schema77-old1 ]] || fail "the rollback is not the old image"
run 3 --rev crash3
runs new2 active "an image that starts and then crashes"
run 3 --rev held4
runs new2 active "an image that holds its events"
grep -q 'is holding its events' "$work/out" || fail "an image that holds its events: another reason"
run 3 --rev loop7
runs new2 active "an image that is restarted at once"
run 3 --rev idle8
runs new2 active "an image that delivers nothing"
run 3 --rev once9
runs new2 active "an image that reports once"
run 3 --rev back5
runs new2 active "an image that moves the cursor back"
touch "$work/link-fails-once"
run 3 --rev old1
runs new2 active "a link switch that fails once"
touch "$work/link-fails"
run 3 --rev old1
runs new2 active "a link switch that keeps failing while the link still names the old image"
[[ $(readlink "$libexec/sparrow-journal.previous") == sparrow-journal-schema77-old1 ]] || fail "a link switch that keeps failing: the rollback link was not put back"
rm -f "$work/link-fails"
run 1 --rev stuck6
rm -f "$work/link-fails"
runs stuck6 inactive "links that cannot be restored"
[[ $(tail -n 1 "$work/out") == *'could not be restored'*'RECOVERY.md'* ]] || fail "links that cannot be restored: no recovery line"
run 0 --rev new2
runs new2 active "a switch from a stopped unit on a bad image"
run 1 --rev new2
touch "$work/hangup"
run 0 --rev old1
runs old1 active "a lost terminal during the stop"
touch "$work/stop-fails"
run 0 --rollback
rm -f "$work/stop-fails"
runs new2 active "a rollback after a stop that ends in failed"
echo inactive > "$work/unit"
run 0 --rev old1
runs old1 active "a switch of a stopped unit"

printf 'journal-switch: PASS\n'
