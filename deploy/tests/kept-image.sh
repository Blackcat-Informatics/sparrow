#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks which kept image a revision selects for the scripts that take --rev: the short form and the
# full commit select the same one, a revision without an image or with a wrong tail selects none, and no
# revision selects the newest. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/kept-image-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
export SPARROW_BIN=$work
# shellcheck source-path=SCRIPTDIR source=../lib.sh
source "$here/../lib.sh"

# The images of two commits in a scratch repository. kept_image resolves a longer revision in REPO_DIR.
REPO_DIR=$work/repository
git init -q "$REPO_DIR"
tree=$(git -C "$REPO_DIR" mktree < /dev/null)
commit() {
    git -C "$REPO_DIR" -c user.name=test -c user.email=test@example.invalid commit-tree -m "$1" "$tree"
}
first=$(commit first) second=$(commit second)
a=${first:0:7} b=${second:0:7}
touch -d '2 hours ago' "$work/sparrowd-schema7-$a" "$work/sparrow-schema7-$a"
touch -d '1 hour ago' "$work/sparrowd-schema7-$b" "$work/sparrow-schema7-$b"
touch "$work/sparrow-journal-schema7-$a"
# The full commit with another last character.
wrong=${first%?}0
[[ $wrong != "$first" ]] || wrong=${first%?}1

# selects WANT REV: the pair the daemon's scripts select.
selects() {
    local got
    got=$(select_images "$2" 2>/dev/null) || got=none
    [[ $got == "$1" ]] || { printf 'kept-image: FAIL: "%s" selects %s, not %s\n' "$2" "$got" "$1" >&2; exit 1; }
}
old="$work/sparrowd-schema7-$a $work/sparrow-schema7-$a"
selects "$old" "$a"
selects "$old" "$first"
selects "$old" "${first:0:12}"
selects none "$wrong"
selects none "$a-other"
selects none "${a:0:6}"
selects "$work/sparrowd-schema7-$b $work/sparrow-schema7-$b" ''
rm -- "$work/sparrowd-schema7-$b"
selects none "$second"
[[ $(kept_image sparrow-journal "$first") == "$work/sparrow-journal-schema7-$a" ]] \
    || { echo 'kept-image: FAIL: the forwarder image is not found by a longer revision' >&2; exit 1; }
echo "kept-image: PASS"
