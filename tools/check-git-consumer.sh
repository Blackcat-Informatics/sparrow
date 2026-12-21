#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Build sparrow-test-support from a clean clone of the committed HEAD, in a directory outside this
# repository, with no sibling PurRDF checkout. Then corrupt one bundled lexicon in that clone and
# check that the build fails and names the file. The clone is removed on exit.
#
#   tools/check-git-consumer.sh
#
# Commit the change first: the clone takes the committed HEAD, not the working tree.
set -euo pipefail

(($# == 0)) || { echo "usage: check-git-consumer.sh" >&2; exit 2; }
checkout=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
if [[ -n $(git -C "$checkout" status --porcelain --untracked-files=no) ]]; then
    echo "check-git-consumer: commit the change first; the clone takes the committed HEAD" >&2
    exit 2
fi
scratch=$(mktemp -d -- "${TMPDIR:-/tmp}/sparrow-git-consumer.XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
git clone --quiet --no-hardlinks -- "$checkout" "$scratch/src"
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$scratch/target}

(cd -- "$scratch/src" && cargo build --locked -p sparrow-test-support)

victim=$(ls -1 -- "$scratch/src/crates/sparrow-test-support/lexicons/artifacts" | grep '\.cbor$' | head -n 1)
[[ -n $victim ]] || { echo "check-git-consumer: no bundled .cbor artifact to corrupt" >&2; exit 1; }
printf 'corrupt' >> "$scratch/src/crates/sparrow-test-support/lexicons/artifacts/$victim"
set +e
output=$(cd -- "$scratch/src" && cargo build --locked -p sparrow-test-support 2>&1)
status=$?
set -e
if ((status == 0)); then
    echo "check-git-consumer: a corrupted bundled lexicon still built" >&2
    exit 1
fi
if ! grep -q "$victim" <<<"$output" || ! grep -q "does not match its BLAKE3 digest" <<<"$output"; then
    printf '%s\n' "$output" >&2
    echo "check-git-consumer: the failure does not name the corrupted file" >&2
    exit 1
fi
echo "check-git-consumer: clean clone builds; a corrupted lexicon fails by name"
