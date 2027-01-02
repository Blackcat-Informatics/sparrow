#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks what deploy/check.sh concludes from the kernel log about denials: a log that lost audit lines
# is not one without denials, and a denial it holds counts in either case. It reads text only, and no
# profile. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source-path=SCRIPTDIR source=../lib.sh
source "$here/../lib.sh"

denial='audit: type=1400 audit(1.1:1): apparmor="DENIED" operation="open" class="file" profile="sparrow" name="/x"'
other='audit: type=1400 audit(1.1:2): apparmor="DENIED" operation="open" class="file" profile="other" name="/x"'
dropped='kauditd_printk_skb: 112 callbacks suppressed'
lost='audit: audit_lost=7 audit_rate_limit=0 audit_backlog_limit=64'

# answers WANT LINE...: the conclusion from a log of these lines.
answers() {
    local want=$1 got
    shift
    got=$(printf '%s\n' "$@" | apparmor_log_answer)
    [[ $got == "$want" ]] || { printf 'apparmor-log: FAIL: "%s", not "%s", for: %s\n' "$got" "$want" "$*" >&2; exit 1; }
}
answers none "$other"
answers incomplete "$other" "$dropped"
answers incomplete "$lost"
answers 'denied 1' "$denial" "$other"
answers 'denied 2' "$denial" "$dropped" "$denial"
[[ $(apparmor_log_answer < /dev/null) == none ]] || { echo 'apparmor-log: FAIL: an empty log' >&2; exit 1; }
echo "apparmor-log: PASS"
