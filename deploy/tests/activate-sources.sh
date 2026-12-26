#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks that deploy/activate-sources.sh starts a unit only after the source before it has a record,
# stops at the first source without one, does not count a record from before the start of its unit,
# and starts nothing when an argument is wrong or the store gives no answer. A stub systemctl and a stub CLI
# stand in for the services. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/activate-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
fail() { printf 'activate-sources: FAIL: %s\n' "$*" >&2; cat -- "$work/out" >&2; exit 1; }
mkdir -p "$work/stub" "$work/prefix/bin"
export WORK_STUB=$work PATH=$work/stub:$PATH SPARROW_PREFIX=$work/prefix SPARROW_POLL_SECONDS=0.1 SPARROW_STATUS_SECONDS=5

# A started unit delivers, except one named silent. One named broken does not start.
cat > "$work/stub/systemctl" <<'STUB'
#!/usr/bin/env bash
[[ $1 != --user ]] || shift
unit=${*: -1}
case $* in
    show*LoadState*) if [[ $unit == absent* ]]; then echo not-found; else echo loaded; fi ;;
    show*ActiveState*) if [[ $unit == broken* ]]; then echo failed; else echo active; fi ;;
    'enable --now '*) printf '%s\n' "$unit" >> "$WORK_STUB/started"
        [[ $unit != one.service || -s $WORK_STUB/one-at ]] || date -u +%Y-%m-%dT%H:%M:%S.%3NZ > "$WORK_STUB/one-at"
        [[ $unit != broken* ]] ;;
    *) printf 'stub systemctl: %s\n' "$*" >&2; exit 2 ;;
esac
STUB
# The source has the name of its unit. `old` has only a record received when `one` started.
cat > "$work/prefix/bin/sparrow" <<'STUB'
#!/usr/bin/env bash
[[ $1 != */dead.sock ]] || { echo 'connection refused' >&2; exit 1; }
[[ $2 == records && $3 == --source && $5 == --received-from && $7 == --received-before && $9 == --scan-budget ]] || exit 2
rows='[]'
if grep -qx "$4.service" "$WORK_STUB/started" 2>/dev/null && [[ $4 != silent && $4 != old ]]; then rows='[{}]'; fi
if [[ $4 == old && -s $WORK_STUB/one-at && ! $(<"$WORK_STUB/one-at") < $6 ]]; then rows='[{}]'; fi
printf '{"rows": %s, "page": {"has_more": false}}\n' "$rows"
STUB
chmod +x "$work/stub/systemctl" "$work/prefix/bin/sparrow"

# run STATUS STARTED ARGS...: the exit status and the units started, in order.
run() {
    local want=$1 started=$2 got=0
    shift 2
    : > "$work/started"; : > "$work/one-at"
    bash "$here/../activate-sources.sh" --socket "$work/rpc.sock" --wait 1 "$@" > "$work/out" 2>&1 || got=$?
    [[ $got == "$want" ]] || fail "$* ended with $got, not $want"
    [[ $(tr '\n' ' ' < "$work/started") == "$started" ]] || fail "$* did not start exactly: $started"
}

run 0 'one.service two.service ' one=one.service two=two.service
run 1 'one.service silent.service ' one=one.service silent=silent.service two=two.service three=three.service
grep -q 'STOPPED at the source silent: no record' "$work/out" || fail 'the silent source is not named'
grep -q 'not activated: two three$' "$work/out" || fail 'the sources left out are not named'
run 1 'one.service old.service ' one=one.service old=old.service two=two.service
run 0 'one.service one.service ' one=one.service old=one.service
run 1 'broken.service ' broken=broken.service one=one.service
grep -q 'STOPPED at the source broken: broken.service could not be' "$work/out" || fail 'the broken unit is not named'
run 2 '' one=one.service absent=absent.service
run 2 '' one=one.service two
run 2 '' --wait
run 2 '' --socket "$work/dead.sock" one=one.service
grep -q 'connection refused' "$work/out" || fail 'the reason of the store is not shown'
echo "activate-sources: PASS"
