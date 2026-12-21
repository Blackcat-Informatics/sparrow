#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Copy the PurRDF text lexicon artifacts of the locked release into
# crates/sparrow-test-support/lexicons/artifacts, with a BLAKE3 manifest at
# crates/sparrow-test-support/lexicons/BLAKE3SUMS. The bytes come from tools/purrdf-lexicons.sh,
# which reads them from the PurRDF repository at the revision in registry/compatibility.toml, so
# the bundle is the pinned revision's bytes. Run this when the pinned revision advances.
#
#   tools/vendor-text-lexicons.sh ROOT
#
# ROOT is the canonical checkout root, which holds the sibling PurRDF repository the registry names.
# The build of sparrow-test-support reads only the bundle and its manifest; it never runs this script.
set -euo pipefail

(($# == 1)) || { echo "usage: vendor-text-lexicons.sh ROOT" >&2; exit 2; }
command -v b3sum >/dev/null || { echo "vendor-text-lexicons: b3sum is required to write the manifest" >&2; exit 1; }
checkout=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
root=$(cd -- "$1" && pwd)
work=$checkout/.stage/lexicons-vendor
rm -rf -- "$work"
mkdir -p -- "$work"
trap 'rm -rf -- "$work"' EXIT

generated=$("$checkout/tools/purrdf-lexicons.sh" "$root" "$work")
revision=${generated##*/lexicons-}
revision=${revision%%/*}
[[ $revision =~ ^[0-9a-f]{40}$ ]] || { echo "vendor-text-lexicons: cannot read the revision from $generated" >&2; exit 1; }

dest=$checkout/crates/sparrow-test-support/lexicons
rm -rf -- "$dest"
mkdir -p -- "$dest/artifacts"
cp -- "$generated"/artifacts/* "$dest/artifacts/"
(
    cd -- "$dest"
    {
        printf '# PurRDF text lexicon artifacts at git revision %s, from crates/text/lexicons/artifacts.\n' "$revision"
        printf '# Written by tools/vendor-text-lexicons.sh; build.rs refuses a file whose digest differs.\n'
        for file in artifacts/*; do
            printf '%s  %s\n' "$(b3sum --no-names -- "$file")" "$file"
        done
    } > BLAKE3SUMS
)
echo "$dest"
