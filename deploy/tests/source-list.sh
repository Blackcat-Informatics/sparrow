#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks that deploy/source-list.py follows a listing through an unfinished build and several pages,
# states a list that the store could not read in full, keeps an existing file, and refuses an unusable
# list or answer and a comparison with the saved store itself. A stub CLI stands in for the daemon; the
# replacement of a real store is tested with the daemon's suite. Prints PASS, or names the failed check
# and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/source-list-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
: > "$work/out"
fail() { printf 'source-list: FAIL: %s\n' "$*" >&2; cat -- "$work/out" >&2; exit 1; }
mkdir -p "$work/prefix/bin"
export SPARROW_PREFIX=$work/prefix

# The socket's name selects the store. `old` answers an unfinished build, then two pages.
cat > "$work/prefix/bin/sparrow" <<'STUB'
#!/usr/bin/env bash
store=$(basename -- "$1" .sock)
[[ $store != dead ]] || { echo 'connection refused' >&2; exit 1; }
if [[ $2 == status ]]; then printf '{"store_id": "store:%s"}\n' "$store"; exit; fi
[[ $2 == sources && $3 == "store:$store" && $4 == --received-from && $6 == --received-before ]] || exit 2
unread=0 rows='' next=null
row() { printf '{"source_id": "%s", "received": {"from": "2026-01-01T00:00:00Z", "before": "2026-01-02T00:00:00Z"}}' "$1"; }
case $store${8:+ $9} in
    old) next='"build"' ;;
    'old build') rows=$(row one) next='"last"' ;;
    'old last') rows=$(row two) ;;
    new) rows="$(row one), $(row two)" ;;
    odd) rows='{"source_id": "one"}' ;;
    gap) rows="$(row one), $(row two)" unread=3 ;;
    *) exit 2 ;;
esac
printf '{"rows": [%s], "next_cursor": %s, "damaged_total": "0", "gaps": {"inaccessible_total": "%s", "unread_before": "0"}}\n' \
    "$rows" "$next" "$unread"
STUB
chmod +x "$work/prefix/bin/sparrow"

# run STATUS COMMAND FILE STORE
run() {
    local got=0
    "$here/../source-list.py" "$2" "$work/$3" --socket "$work/$4.sock" > "$work/out" 2>&1 || got=$?
    [[ $got == "$1" ]] || fail "$2 $3 on $4 ended with $got, not $1"
}

run 2 save list dead
grep -q 'connection refused' "$work/out" || fail 'the reason of the store is not shown'
[[ ! -e $work/list ]] || fail 'a list was written without an answer'
run 0 save list old
grep -q '^saved 2 sources of store:old' "$work/out" || fail 'the pages were not all read'
cp -- "$work/list" "$work/kept"
run 2 save list new
cmp -s "$work/list" "$work/kept" || fail 'an existing list was changed'
run 2 compare list old
run 0 compare list new
run 1 compare list gap
grep -q '^INCOMPLETE: the list of the present store .*inaccessible segments: 3' "$work/out" || fail 'the unread segments are not stated'
run 1 save partial gap
run 1 compare partial new
grep -q '^INCOMPLETE: the list of the saved store' "$work/out" || fail 'the gap of the saved list is not stated'
printf '{}\n' > "$work/other"
run 2 compare other new
printf '{"format": "sparrow-source-list-v1", "store_id": "store:old", "unread": {}}\n' > "$work/short"
run 2 compare short new
grep -q 'refused: .* lacks a part' "$work/out" || fail 'the unusable list is not stated'
run 2 compare list odd
grep -q 'refused: an answer of the store lacks a part' "$work/out" || fail 'the unusable answer is not stated'
echo "source-list: PASS"
