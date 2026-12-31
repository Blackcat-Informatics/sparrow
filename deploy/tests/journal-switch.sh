#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks deploy/journal-switch.sh with a stub systemctl, stub forwarder images and a stub mv that fails
# once on the link switch. It covers a successful switch that keeps the cursor, a switch whose new image
# does not start (the old one runs again, exit 3), a failed link switch (the old image runs again, exit 3),
# a rollback, and a refusal when the image is already running. It runs as an unprivileged user and touches
# no host state. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
deploy=$here/..
work=$(mktemp -d "${TMPDIR:-/tmp}/journal-switch-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
fail() { printf 'journal-switch: FAIL: %s\n' "$*" >&2; exit 1; }

mkdir -p "$work/stub" "$work/bin" "$work/prefix/libexec/sparrow" "$work/state"
export PATH=$work/stub:$PATH
export SPARROW_SCOPE=user SPARROW_UNIT=journal-test-daemon.service SPARROW_JOURNAL_UNIT=journal-test@system.service SPARROW_PREFIX=$work/prefix
export SPARROW_BIN=$work/bin SPARROW_JOURNAL_STATE=$work/state SPARROW_JOURNAL_SECONDS=2
libexec=$work/prefix/libexec/sparrow
printf '%s' 12345 > "$work/state/cursor"

# A forwarder image: it prints the usage line that journal-switch.sh checks for.
image() {
    printf '#!/bin/sh\necho "usage: sparrow-journal --config FILE system|user"\nexit 1\n' > "$1"
    chmod 0755 "$1"
}
image "$work/bin/sparrow-journal-schema77-old1"
image "$work/bin/sparrow-journal-schema77-new2"
image "$work/bin/sparrow-journal-schema77-bad3"
cp "$work/bin/sparrow-journal-schema77-old1" "$libexec/"
ln -sfn sparrow-journal-schema77-old1 "$libexec/sparrow-journal"

# systemctl: the unit is active unless its link names a bad image; the state is kept in a file.
cat > "$work/stub/systemctl" <<'STUB'
#!/bin/sh
state=$WORK_STATE
[ "$1" = --user ] && shift
case $1 in
    show) cat "$state" ;;
    start)
        target=$(readlink "$LIBEXEC_LINK")
        case $target in
            *bad*) echo failed > "$state"; exit 1 ;;
        esac
        echo active > "$state" ;;
    stop) echo inactive > "$state" ;;
    reset-failed) ;;
    *) exit 2 ;;
esac
STUB
# mv: fails once when it renames onto the forwarder link, the switch the rehearsal makes fail.
cat > "$work/stub/mv" <<'STUB'
#!/bin/sh
case $* in
    *"/sparrow-journal")
        if [ -f "$FAIL_LINK_ONCE" ]; then rm -f -- "$FAIL_LINK_ONCE"; exit 1; fi ;;
esac
exec /bin/mv "$@"
STUB
chmod +x "$work/stub/systemctl" "$work/stub/mv"
export WORK_STATE=$work/unit-state LIBEXEC_LINK=$libexec/sparrow-journal FAIL_LINK_ONCE=$work/fail-link
echo active > "$WORK_STATE"

run() { "$deploy/journal-switch.sh" "$@"; }
cursor_is_kept() { [[ $(stat -c %s "$work/state/cursor") -ge 5 ]] || fail "$1: the cursor was lost"; }
linked() { [[ $(readlink "$libexec/sparrow-journal") == "$1" ]] || fail "$2: the link is $(readlink "$libexec/sparrow-journal"), not $1"; }
state() { [[ $(cat "$WORK_STATE") == "$1" ]] || fail "$2: the unit is $(cat "$WORK_STATE"), not $1"; }

# 1. A successful switch to the new image keeps the cursor and keeps the old image as the rollback.
run --rev new2 >"$work/out" 2>&1 || fail "switch to new2: $(cat "$work/out")"
linked sparrow-journal-schema77-new2 "switch"
state active "switch"
cursor_is_kept "switch"
[[ $(readlink "$libexec/sparrow-journal.previous") == sparrow-journal-schema77-old1 ]] \
    || fail "switch: the rollback is not the old image"

# 2. An image that does not start is replaced by the old one, which runs again: exit 3.
bad_status=0
run --rev bad3 >"$work/out" 2>&1 || bad_status=$?
[[ $bad_status == 3 ]] || fail "a new image that does not start: exit $bad_status, not 3: $(cat "$work/out")"
linked sparrow-journal-schema77-new2 "a new image that does not start"
state active "a new image that does not start"

# 3. A failed link switch to the old image leaves the image that ran before running: exit 3.
touch "$FAIL_LINK_ONCE"
link_status=0
run --rev old1 >"$work/out" 2>&1 || link_status=$?
[[ $link_status == 3 ]] || fail "a failed link switch: exit $link_status, not 3: $(cat "$work/out")"
linked sparrow-journal-schema77-new2 "a failed link switch"
state active "a failed link switch"

# 4. Asking for the running image is refused and changes nothing.
already=0
run --rev new2 >"$work/out" 2>&1 || already=$?
[[ $already == 1 ]] || fail "the running image: exit $already, not 1"
linked sparrow-journal-schema77-new2 "the running image"

# 5. The rollback returns to the previous image, and the cursor is kept.
run --rollback >"$work/out" 2>&1 || fail "rollback: $(cat "$work/out")"
linked sparrow-journal-schema77-old1 "rollback"
state active "rollback"
cursor_is_kept "rollback"

printf 'journal-switch: PASS\n'
