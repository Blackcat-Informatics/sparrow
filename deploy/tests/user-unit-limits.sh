#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Static check of the user unit's descriptor limit. The store refuses to open below a soft
# RLIMIT_NOFILE of RESERVE plus MINIMUM_TABLE_FILES (crates/sparrow-core/src/storage/open_files.rs),
# and a user manager's default soft limit is 1024, so the user-unit drop-in
# deploy/systemd/user/sparrow.service.d/limits.conf must set LimitNOFILE at or above that floor. The
# check reads the floor from the source, the drop-in's value, the value deploy/user-unit-upgrade.sh
# requires after it installs the drop-in, and the system unit's value, and requires the drop-in to
# reach the floor and all three values to agree. It reads files only; tools/user-unit-upgrade-timers-check.sh
# runs the upgrade script that installs the drop-in. Prints PASS, or names the failure and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
deploy=$here/..
source_file=$deploy/../crates/sparrow-core/src/storage/open_files.rs
fail() { printf 'user-unit-limits: FAIL: %s\n' "$*" >&2; exit 1; }

constant() { sed -n "s/^const $1: u64 = \([0-9]*\);$/\1/p" "$source_file"; }
reserve=$(constant RESERVE) tables=$(constant MINIMUM_TABLE_FILES) unit_limit=$(constant UNIT_LIMIT)
[[ $reserve =~ ^[0-9]+$ && $tables =~ ^[0-9]+$ && $unit_limit =~ ^[0-9]+$ ]] \
    || fail "cannot read RESERVE, MINIMUM_TABLE_FILES and UNIT_LIMIT from $source_file"
floor=$((reserve + tables))

limit_of() { sed -n 's/^LimitNOFILE=\([0-9]*\)$/\1/p' "$1"; }
dropin=$(limit_of "$deploy/systemd/user/sparrow.service.d/limits.conf")
system=$(limit_of "$deploy/systemd/sparrow.service")
upgrade=$(sed -n 's/^LIMIT_NOFILE=\([0-9]*\)$/\1/p' "$deploy/user-unit-upgrade.sh")
[[ $dropin =~ ^[0-9]+$ ]] || fail "the user-unit drop-in sets no numeric LimitNOFILE"
((dropin >= floor)) || fail "the user-unit drop-in sets LimitNOFILE=$dropin, under the store's floor of $floor"
[[ $dropin == "$unit_limit" ]] || fail "the user-unit drop-in sets LimitNOFILE=$dropin, not the store's named unit limit $unit_limit"
[[ $dropin == "$system" ]] || fail "the user-unit drop-in sets LimitNOFILE=$dropin, the system unit ${system:-none}"
[[ $dropin == "$upgrade" ]] || fail "deploy/user-unit-upgrade.sh requires LimitNOFILE=${upgrade:-none}, the drop-in sets $dropin"
printf 'PASS (LimitNOFILE=%s, floor %s)\n' "$dropin" "$floor"
