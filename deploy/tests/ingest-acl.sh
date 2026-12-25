#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# The ingest directory's tmpfiles entry leaves the access of a bound socket in force each time the
# host applies its folder rules again.

set -euo pipefail
export PATH="/usr/bin:/bin"
# shellcheck source-path=SCRIPTDIR source=../lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/../lib.sh"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

account=nobody
ingest="$scratch/ingest"
socket="$ingest/ingest.sock"

bind_socket() {
    python3 -I -c 'import socket, sys; socket.socket(socket.AF_UNIX).bind(sys.argv[1])' "$socket"
    # The daemon sets this mode after its bind.
    chmod 0660 -- "$socket"
}

apply() {
    systemd-tmpfiles --create "$1"
}

a_bound_socket_keeps_the_accounts_access_when_the_rule_is_applied_again() {
    ingest_acl_entry "$account" "$ingest" > "$scratch/ingest.conf"
    apply "$scratch/ingest.conf"
    grep -qxF "user:$account:r-x" <<<"$(getfacl -p -- "$ingest")" ||
        die "$account cannot enter the ingest directory"
    bind_socket
    ingest_socket_grants "$account" "$socket" || die "a new socket does not carry the access of $account"
    apply "$scratch/ingest.conf"
    apply "$scratch/ingest.conf"
    ingest_socket_grants "$account" "$socket" || die "the rule took the access of $account to a bound socket"
}

# The recursive type is the fault the install check must see.
the_check_refuses_a_socket_that_a_recursive_rule_changed() {
    ingest_acl_entry "$account" "$ingest" | sed 's/^a /A /' > "$scratch/recursive.conf"
    apply "$scratch/recursive.conf"
    ! ingest_socket_grants "$account" "$socket" || die "the check accepts a socket without write access"
}

mkdir -m 2750 -- "$ingest"
a_bound_socket_keeps_the_accounts_access_when_the_rule_is_applied_again
the_check_refuses_a_socket_that_a_recursive_rule_changed
printf 'PASS: %s\n' "${BASH_SOURCE[0]##*/}"
