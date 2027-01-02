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

# answers WANT [TIME MESSAGE]...: the conclusion from a log of these messages for a start at 100.
answers() {
    local want=$1 got
    shift
    got=$(if (($#)); then printf '%s host kernel: %s\n' "$@"; fi | apparmor_log_answer 100)
    [[ $got == "$want" ]] || { printf 'apparmor-log: FAIL: "%s", not "%s", for: %s\n' "$got" "$want" "$*" >&2; exit 1; }
}
answers none
answers none 101.5 "$other" 130.0 "$other"
answers 'denied 1' 101.5 "$denial" 130.0 "$other"
answers none 99.5 "$denial" 101.5 "$other"

# A reported loss, under the name of any function. One from before the start does not count.
answers incomplete 101.5 "$other" 107.0 'kauditd_printk_skb: 112 callbacks suppressed'
answers incomplete 107.0 'show_signal_msg: 20 callbacks suppressed'
answers incomplete 101.5 'audit: audit_lost=7 audit_rate_limit=0 audit_backlog_limit=64'
answers incomplete 101.5 'audit: backlog limit exceeded'
answers none 95.0 'kauditd_printk_skb: 112 callbacks suppressed' 101.5 "$other"
answers 'denied 2' 101.5 "$denial" 107.0 'kauditd_printk_skb: 112 callbacks suppressed' 108.0 "$denial"

# Ten messages in five seconds can hide a loss until a later audit line, also when they began before the
# start. Messages that are not under the limit do not settle it.
burst=()
for at in 98.0 98.5 99.0 99.5 100.0 100.5 101.0 101.5 102.0 102.5; do burst+=("$at" "$other"); done
answers incomplete "${burst[@]}"
answers incomplete "${burst[@]}" 120.0 'usb 1-1: new device'
answers none "${burst[@]}" 120.0 "$other"
answers none "${burst[@]:2}"
echo "apparmor-log: PASS"
