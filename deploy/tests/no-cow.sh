#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

set -euo pipefail
export PATH="/usr/bin:/bin"
# shellcheck source-path=SCRIPTDIR source=../lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/../lib.sh"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
on_btrfs "$scratch" || die "set TMPDIR to a scratch directory on btrfs"

layout_check_accepts_an_empty_no_cow_store() {
    local data="$scratch/accepted"
    mkdir -- "$data"
    chattr +C -- "$data"
    (require_store_layout "$data")
}

layout_check_refuses_a_store_with_copy_on_write_files() {
    local data="$scratch/old-files" status=0 output
    mkdir -- "$data"
    printf '%s\n' record > "$data/record"
    chattr +C -- "$data"
    output=$( (require_store_layout "$data") 2>&1) || status=$?
    [[ $status == 1 ]]
    grep -F 'is in the old layout' <<<"$output"
    # The refusal changes nothing: the file keeps its copy-on-write attribute and the directory stays.
    [[ -d $data && -f $data/record ]]
    ! no_copy_on_write "$data/record"
}

prepare_restart_fixture() {
    local root=$1
    mkdir -p -- "$root/bin" "$root/images" "$root/data"
    chattr -C -- "$root/data"
    cat > "$root/images/sparrowd-schema74-fixture" <<'IMAGE'
#!/usr/bin/env bash
printf '%s\n' 'usage: sparrowd --config FILE'
IMAGE
    cat > "$root/images/sparrow-schema74-fixture" <<'IMAGE'
#!/usr/bin/env bash
if (($# == 0)); then
    printf '%s\n' 'usage: sparrow'
else
    printf '%s\n' '{"store_id":"fixture","schema_version":74,"pressure":{"phase":"normal"},"consume_watches":[],"durability":{"failure":null}}'
fi
IMAGE
    chmod +x -- "$root/images/"*
    printf 'data_dir = "%s/data"\nsocket_path = "%s/data/rpc.sock"\n' "$root" "$root" > "$root/server.toml"
}

run_restart_fixture() {
    local root=$1
    env -i PATH="$root/bin:$PATH" SPARROW_FIXTURE_ROOT="$root" \
        SPARROW_UNIT=sparrow-fixture.service SPARROW_SCOPE=system \
        SPARROW_PREFIX="$root/prefix" SPARROW_CONFIG="$root/server.toml" SPARROW_BIN="$root/images" \
        timeout 30 bash "$DEPLOY_DIR/restart.sh" --rev fixture > "$root/restart.log" 2>&1
}

restart_refuses_the_old_layout_before_stopping_the_daemon() {
    local root="$scratch/preflight" status=0
    prepare_restart_fixture "$root"
    cat > "$root/bin/systemctl" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "$SPARROW_FIXTURE_ROOT/systemctl.log"
case "$*" in
    "show -p ActiveState --value sparrow-fixture.service") printf '%s\n' active ;;
    *) exit 71 ;;
esac
STUB
    chmod +x -- "$root/bin/systemctl"
    run_restart_fixture "$root" || status=$?
    [[ $status == 1 ]]
    grep -F 'is in the old layout' "$root/restart.log"
    [[ $(<"$root/systemctl.log") == 'show -p ActiveState --value sparrow-fixture.service' ]]
    [[ ! -e $root/prefix ]]
}

layout_check_accepts_an_empty_no_cow_store
layout_check_refuses_a_store_with_copy_on_write_files
restart_refuses_the_old_layout_before_stopping_the_daemon
