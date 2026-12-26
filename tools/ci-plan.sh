#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Prints `code=true` when the changes from commit BASE to HEAD can alter what the CI lanes build or
# test, and `code=false` when they touch documents alone: Markdown files and images in docs/. No lane
# reads those. A base that is empty or not in the repository, as at a manual start, gives `code=true`.
# Usage: tools/ci-plan.sh BASE
set -euo pipefail

base=${1-}
if [[ -z $base ]] || ! git cat-file -e "$base^{commit}" 2>/dev/null; then
    echo "ci-plan: no base commit to compare with" >&2
    echo code=true
    exit 0
fi
# Without rename detection, a file moved from code to a document is listed under both names.
changed=$(git diff --name-only --no-renames "$base" HEAD)
printf 'ci-plan: changed since %s:\n%s\n' "$base" "${changed:-nothing}" >&2
code=false
while IFS= read -r path; do
    case $path in
        '' | *.md | docs/*.svg | docs/*.png) ;;
        *) code=true ;;
    esac
done <<<"$changed"
echo "code=$code"
