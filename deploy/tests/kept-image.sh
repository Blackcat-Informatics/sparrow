#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks which kept image a revision selects for the scripts that take --rev: the short form and the
# full commit select the same one, a revision without an image selects none, and no revision selects
# the newest. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/kept-image-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
export SPARROW_BIN=$work
# shellcheck source-path=SCRIPTDIR source=../lib.sh
source "$here/../lib.sh"

touch -d '2 hours ago' "$work/sparrowd-schema7-abc1234" "$work/sparrow-schema7-abc1234"
touch -d '1 hour ago' "$work/sparrowd-schema7-def5678" "$work/sparrow-schema7-def5678"
touch "$work/sparrow-journal-schema7-abc1234"

# selects WANT REV: the pair the daemon's scripts select.
selects() {
    local got
    got=$(select_images "$2" 2>/dev/null) || got=none
    [[ $got == "$1" ]] || { printf 'kept-image: FAIL: "%s" selects %s, not %s\n' "$2" "$got" "$1" >&2; exit 1; }
}
old="$work/sparrowd-schema7-abc1234 $work/sparrow-schema7-abc1234"
selects "$old" abc1234
selects "$old" abc123400000000000000000000000000000beef
selects none abc1235000000000000000000000000000000000
selects none abc1234-other
selects none abc123
selects "$work/sparrowd-schema7-def5678 $work/sparrow-schema7-def5678" ''
[[ $(kept_image sparrow-journal abc1234000) == "$work/sparrow-journal-schema7-abc1234" ]] \
    || { echo 'kept-image: FAIL: the forwarder image is not found by a longer revision' >&2; exit 1; }
echo "kept-image: PASS"
