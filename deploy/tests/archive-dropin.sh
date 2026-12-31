#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Renders the archive unit drop-in for a sample directory with deploy/lib.sh's render_archive_dropin,
# the function deploy/install.sh --archive calls, and checks the output: the directory replaces every
# placeholder, the mount and write lines name it, and no other line changes. Prints PASS, or names the
# failed check and exits 1. It writes only to a temporary directory.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source-path=SCRIPTDIR source=../lib.sh
source "$here/../lib.sh"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
archive=/mnt/archive-share/sparrow
render_archive_dropin "$archive" "$work/archive.conf"
out=$work/archive.conf
fail() { printf 'archive-dropin: FAIL: %s\n' "$1" >&2; exit 1; }
grep -qx "RequiresMountsFor=$archive" "$out" || fail "mount line does not name the directory"
grep -qx "ReadWritePaths=-$archive" "$out" || fail "write line does not name the directory"
grep -q '<archive-dir>' "$out" && fail "a placeholder was left"
grep -q 'ReadWritePaths\|RequiresMountsFor' "$out" || fail "no directive rendered"
# The template has one comment line naming the placeholder; the rendered file has no other change.
want=$(sed 's|/<archive-dir>|'"$archive"'|g' "$DEPLOY_DIR/config/archive.conf.example")
[[ $(cat "$out") == "$want" ]] || fail "output differs from the template with the directory substituted"
render_archive_dropin '/mnt/a&b|c' "$work/special.conf"
grep -qxF 'ReadWritePaths=-/mnt/a&b|c' "$work/special.conf" || fail "a directory with sed syntax is changed"
grep -qF "render_archive_dropin \"\$ARCHIVE\" " "$DEPLOY_DIR/install.sh" || fail "install.sh does not call render_archive_dropin"
printf 'archive-dropin: PASS\n'
