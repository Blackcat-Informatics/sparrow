#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Compare a packaged crate with what crates.io holds under its name and version. The release workflow
# uploads a crate only when `pending` prints true, and passes only when `verify` succeeds.
#
#   tools/release-registry.sh pending NAME-VERSION.crate   print true when crates.io lacks the version,
#                                                          false when it holds these bytes
#   tools/release-registry.sh verify NAME-VERSION.crate    wait until the index states the version, then
#                                                          compare its digest and the served file
#
# Exit 0: as above. 1: crates.io holds other contents, or gives no usable answer. 2: wrong arguments.
set -euo pipefail

fail() { printf 'error: %s\n' "$*" >&2; exit 1; }

[[ $# == 2 && ($1 == pending || $1 == verify) && ${2##*/} =~ ^([a-z][a-z0-9_-]{3,})-([0-9]+\.[0-9]+\.[0-9]+)\.crate$ ]] \
    || { echo "usage: ${0##*/} pending|verify NAME-VERSION.crate" >&2; exit 2; }
NAME=${BASH_REMATCH[1]} VERSION=${BASH_REMATCH[2]}
BUILT=$(sha256sum -- "$2")
BUILT=${BUILT%% *}
WORK=$(mktemp -d)
trap 'rm -rf -- "$WORK"' EXIT

# stated: the digest that the index states for the version, or nothing when the index lacks the crate
# or the version. Any other answer than 200 and 404 fails, so an outage never looks like an absence.
stated() {
    local code
    code=$(curl --silent --show-error --location --retry 3 --max-time 60 --output "$WORK/index" --write-out '%{http_code}' \
        "https://index.crates.io/${NAME:0:2}/${NAME:2:2}/$NAME") || return 1
    case $code in
        200) jq -r --arg version "$VERSION" 'select(.vers == $version) | .cksum' "$WORK/index" ;;
        404) ;;
        *) printf 'the crates.io index answers %s for %s\n' "$code" "$NAME" >&2; return 1 ;;
    esac
}

require_built() {
    [[ $2 == "$BUILT" ]] || fail "$1 $NAME $VERSION with the digest $2; the packaged file has $BUILT"
}

if [[ $1 == pending ]]; then
    held=$(stated) || fail "cannot tell whether crates.io holds $NAME $VERSION"
    if [[ -z $held ]]; then
        echo true
    else
        require_built 'crates.io holds' "$held"
        echo false
    fi
    exit 0
fi

# A new version reaches the index and the download host within minutes of its upload.
for attempt in {1..30}; do
    if held=$(stated) && [[ -n $held ]]; then
        require_built 'the crates.io index states' "$held"
        if curl --fail --silent --show-error --location --max-time 60 --output "$WORK/served" \
            "https://static.crates.io/crates/$NAME/$NAME-$VERSION.crate"; then
            served=$(sha256sum -- "$WORK/served")
            require_built 'crates.io serves' "${served%% *}"
            echo "crates.io states and serves $NAME $VERSION with the digest $BUILT"
            exit 0
        fi
    fi
    echo "crates.io does not serve $NAME $VERSION yet (attempt $attempt of 30)" >&2
    ((attempt == 30)) || sleep 10
done
fail "crates.io does not serve $NAME $VERSION after 30 attempts"
