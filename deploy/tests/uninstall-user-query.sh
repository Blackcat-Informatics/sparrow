#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Stubbed check of the query deploy/uninstall.sh's guard makes for an account's user units:
# user_unit_answer in deploy/lib.sh, with systemctl replaced by a stub that logs its arguments and
# prints a scripted answer. The guard passes only an explicit inactive or failed answer; an empty
# answer (the manager was not reached) and an active one refuse. Prints PASS, or names the failure
# and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
fail() { printf 'uninstall-user-query: FAIL: %s\n' "$*" >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir -p -- "$work/bin"
cat > "$work/bin/systemctl" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$STUB_LOG"
if [[ -n ${STUB_ANSWER-} ]]; then printf '%s\n' "$STUB_ANSWER"; fi
exit "${STUB_STATUS:-0}"
STUB
chmod +x -- "$work/bin/systemctl"
export STUB_LOG=$work/calls

# down ANSWER STATUS: exit 0 when the guard passes the answer the query returns for the stub.
down() {
    STUB_ANSWER=$1 STUB_STATUS=$2 PATH="$work/bin:$PATH" bash -c '
        source "$1/lib.sh"
        answer=$(user_unit_answer alice sparrow-ship-files.timer)
        unit_answer_is_down "$answer"' _ "$here/.."
}

# INVARIANT: the guard passes only an explicit inactive or failed answer for the account's unit.
down inactive 3 || fail "inactive must pass the guard"
down failed 3 || fail "failed must pass the guard"
if down active 0; then fail "active must refuse"; fi
if down "" 1; then fail "an unreachable manager (empty answer) must refuse"; fi
if down unknown 1; then fail "an unrecognised answer must refuse"; fi

# INVARIANT: the query addresses the account's own user manager, one unit per call.
: > "$STUB_LOG"
down inactive 3 >/dev/null || true
grep -qx -- '--user --machine=alice@.host is-active sparrow-ship-files.timer' "$STUB_LOG" \
    || fail "the query form differs: $(cat -- "$STUB_LOG")"
[[ $(wc -l < "$STUB_LOG") -eq 1 ]] || fail "expected one query, got $(wc -l < "$STUB_LOG")"
printf 'uninstall-user-query: PASS\n'
