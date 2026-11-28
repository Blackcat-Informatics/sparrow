#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks deploy/uninstall.sh in staging mode (SPARROW_DESTDIR): it removes every unit file, the
# AppArmor profile, the tmpfiles entry and the CLI link install.sh stages, prints each host step it
# would run (disable, daemon-reload, the hand-back of /var/lib/sparrow to the named account) without
# running it, and keeps the configuration, images, helpers and the sysusers entry. Its argument
# refusals change nothing. It runs as an unprivileged user and touches no host state. Prints PASS,
# or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
deploy=$here/..
script=$deploy/uninstall.sh
work=$(mktemp -d "${TMPDIR:-/tmp}/uninstall-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
fail() { printf 'uninstall: FAIL: %s\n' "$*" >&2; exit 1; }
account=$(id -un)

# A staged install's shape, as install.sh writes it under SPARROW_DESTDIR.
dest=$work/root
stage() {
    rm -rf -- "$dest"
    mkdir -p "$dest/etc/systemd/system" "$dest/etc/apparmor.d" "$dest/etc/tmpfiles.d" "$dest/etc/sysusers.d" \
        "$dest/etc/sparrow" "$dest/usr/local/libexec/sparrow" "$dest/usr/local/bin"
    for unit in "$deploy"/systemd/*.service "$deploy"/systemd/*.timer; do
        cp -- "$unit" "$dest/etc/systemd/system/"
    done
    cp -- "$deploy/apparmor/sparrow" "$dest/etc/apparmor.d/sparrow"
    cp -- "$deploy/config/tmpfiles-sparrow.conf" "$dest/etc/tmpfiles.d/sparrow.conf"
    cp -- "$deploy/config/sysusers-sparrow.conf" "$dest/etc/sysusers.d/sparrow.conf"
    : > "$dest/etc/sparrow/server.toml"
    : > "$dest/usr/local/libexec/sparrow/sparrow-ship"
    : > "$dest/usr/local/libexec/sparrow/sparrow-schema1-example"
    ln -s sparrow-schema1-example "$dest/usr/local/libexec/sparrow/sparrow"
    ln -s ../libexec/sparrow/sparrow "$dest/usr/local/bin/sparrow"
}

stage
out=$(SPARROW_DESTDIR=$dest bash "$script" --account "$account" 2>&1) || { printf '%s\n' "$out" >&2; fail "staged uninstall exited non-zero"; }
for unit in "$deploy"/systemd/*.service "$deploy"/systemd/*.timer; do
    [[ ! -e $dest/etc/systemd/system/${unit##*/} ]] || fail "unit ${unit##*/} was not removed"
done
[[ ! -e $dest/etc/apparmor.d/sparrow ]] || fail "the AppArmor profile was not removed"
[[ ! -e $dest/etc/tmpfiles.d/sparrow.conf ]] || fail "the tmpfiles entry was not removed"
[[ ! -L $dest/usr/local/bin/sparrow ]] || fail "the staged CLI link was not removed"
for kept in etc/sysusers.d/sparrow.conf etc/sparrow/server.toml usr/local/libexec/sparrow/sparrow-ship \
    usr/local/libexec/sparrow/sparrow-schema1-example usr/local/libexec/sparrow/sparrow; do
    [[ -e $dest/$kept || -L $dest/$kept ]] || fail "$kept was removed; it is kept"
done
for step in "systemctl disable sparrow.service sparrow-ship.timer" "systemctl daemon-reload" \
    "chown $account:root /var/lib/sparrow" "chmod 0700 /var/lib/sparrow" \
    "chown -R $account:$account /var/lib/sparrow/store" "chown -R $account:$account /var/lib/sparrow/intake"; do
    grep -qF "staged, not run: $step" <<<"$out" || fail "the host step \"$step\" was not printed: $out"
done

# A CLI link that names another program belongs to the account and stays.
stage
ln -sfn /elsewhere/sparrow "$dest/usr/local/bin/sparrow"
SPARROW_DESTDIR=$dest bash "$script" --account "$account" >/dev/null 2>&1 || fail "staged uninstall with a foreign CLI link exited non-zero"
[[ $(readlink -- "$dest/usr/local/bin/sparrow") == /elsewhere/sparrow ]] || fail "a CLI link to another program was removed"

# Refusals change nothing: no --account, and an account that does not exist.
stage
if SPARROW_DESTDIR=$dest bash "$script" >/dev/null 2>&1; then fail "a run without --account was accepted"; fi
if SPARROW_DESTDIR=$dest bash "$script" --account no-such-account-for-uninstall-test >/dev/null 2>&1; then
    fail "an account that does not exist was accepted"
fi
if SPARROW_DESTDIR=$dest bash "$script" --account root >/dev/null 2>&1; then fail "root was accepted as the hand-back account"; fi
# The guard that refuses while the account's user units run accepts only an explicit inactive or
# failed answer. An empty answer (the manager was not reached) and any other answer refuse.
# A separate shell sources lib.sh; its answers are checked there.
bash -c '
    SPARROW_SCOPE=system . "$1"
    unit_answer_is_down "inactive" && unit_answer_is_down "failed" || exit 1
    if unit_answer_is_down ""; then exit 1; fi
    if unit_answer_is_down "active"; then exit 1; fi
    if unit_answer_is_down "unknown"; then exit 1; fi
    exit 0
' _ "$deploy/lib.sh" || fail "the guard's answer decision is wrong"
[[ -e $dest/etc/systemd/system/sparrow.service && -e $dest/etc/apparmor.d/sparrow && -L $dest/usr/local/bin/sparrow ]] \
    || fail "a refused run changed the staged files"

printf 'PASS\n'
