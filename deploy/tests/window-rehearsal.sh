#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Rehearses deploy/window-start.sh and deploy/window-revert.sh against stub images, a stub
# systemctl and findmnt, and a scratch HOME. Checks the generated configurations, the installed
# files, the order of the systemctl calls, and that the way back restores the previous state.
# Runs in make deploy-test. It proves the scripts' steps and their order; it does not prove the
# real binaries accept the generated configuration, which the window's own --check does.
set -eu

root=$(cd -- "$(dirname -- "$0")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
home=$work/home
store=$work/store
archive=$work/archive
bin=$work/bin
log=$work/systemctl.log
mkdir -p "$home/.config/sparrow" "$home/.local/libexec/sparrow" "$bin" "$archive"
rev=$(git -C "$root" rev-parse --short=7 HEAD)
schema=$(sed -n 's/^pub const SCHEMA_VERSION: u32 = \([0-9]*\);/\1/p' "$root/crates/sparrow-client/src/lib.rs")

fail() { echo "window-rehearsal: FAIL: $*" >&2; exit 1; }

# Live configuration: the development store with one consume watch and an archive table.
cat >"$home/.config/sparrow/server.toml" <<CONF
socket_path = "/SPARROW/store/rpc.sock"
data_dir = "/SPARROW/store"
disk_budget = 53687091200
max_records = 100000
ingest_socket_path = "/run/sparrow-ingest/ingest.sock"

[[consume]]
id = "development-completed"
root = "/dev/null/consume"
producer_contract = "finished_files"
source = "development-consume"
format = "jsonl"
quiet_ms = 30000
max_directories = 16
max_candidates = 64

[archive]
dir = "/net/old/archive"
CONF
printf 'intake_root = "/var/lib/sparrow/intake"\n' >"$home/.config/sparrow/ship.toml"

# Stub images: the daemon accepts --check-config, the CLI answers status, the shipper accepts --check.
for image in "sparrowd-schema$schema-$rev" "sparrow-schema$schema-$rev" "sparrow-ship-files-schema$schema-$rev"; do
	cat >"$bin/$image" <<'STUB'
#!/bin/sh
exit 0
STUB
	chmod 0755 "$bin/$image"
done
# The previous daemon image the live configuration runs, which the way back restores.
printf '#!/bin/sh\nexit 0\n' >"$home/.local/libexec/sparrow/sparrowd"
chmod 0755 "$home/.local/libexec/sparrow/sparrowd"

# Stub systemctl: logs each call; a start of sparrow.service opens the socket, as the daemon would.
cat >"$work/systemctl" <<STUB
#!/bin/sh
echo "\$*" >>"$log"
case "\$*" in
	*"is-active"*) echo inactive ;;
	*"start sparrow.service"*) touch "$store/rpc.sock" 2>/dev/null || { mkdir -p "$store" && touch "$store/rpc.sock"; } ;;
esac
exit 0
STUB
chmod 0755 "$work/systemctl"
printf '#!/bin/sh\necho nfs4\n' >"$work/findmnt"
chmod 0755 "$work/findmnt"

export HOME="$home" SYSTEMCTL="$work/systemctl" FINDMNT="$work/findmnt"
export SPARROW_WINDOW_BIN="$bin" SPARROW_WINDOW_REHEARSAL=1

cd "$root"
sh deploy/window-start.sh --rev "$rev" --store "$store" --archive "$archive" \
	--previous "$home/.local/libexec/sparrow/sparrowd" >"$work/start.out" 2>&1 ||
	{ cat "$work/start.out" >&2; fail "window-start.sh failed"; }

server="$home/.config/sparrow/server.toml"
grep -q "^socket_path = \"$store/rpc.sock\"" "$server" || fail "socket_path not the new store"
grep -q "^data_dir = \"$store\"" "$server" || fail "data_dir not the new store"
grep -q "^segment_store_path = \"$store/segments\"" "$server" || fail "segment_store_path missing"
grep -q "^dir = \"$archive\"" "$server" || fail "archive dir not the new archive"
grep -q "consume" "$server" && fail "a development consume watch was kept"
grep -q "^disk_budget = " "$server" || fail "a live setting was dropped"
grep -q 'reserved_roots = \["/var/lib/sparrow/intake"\]' "$home/.config/sparrow/ship-files.toml" ||
	fail "reserved_roots does not name the Python intake root"
[ -f "$home/.config/systemd/user/sparrow-ship-files.timer" ] || fail "timer unit not installed"
[ -f "$home/.config/systemd/user/sparrow-ship-files.service" ] || fail "service unit not installed"
[ -f "$home/.local/libexec/sparrow/sparrowd.before-$rev" ] || fail "previous daemon not backed up"
[ -f "$server.before-$rev" ] || fail "previous configuration not backed up"
grep -q 'enable --now sparrow-ship-files.timer' "$log" || fail "shipper timer not enabled"
grep -n 'start sparrow.service' "$log" | head -1 | grep -q . || fail "daemon not started"
start_line=$(grep -n 'start sparrow.service' "$log" | head -1 | cut -d: -f1)
timer_line=$(grep -n 'enable --now sparrow-ship-files.timer' "$log" | cut -d: -f1)
[ "$timer_line" -gt "$start_line" ] || fail "shipper timer was enabled before the daemon started"

sh deploy/window-revert.sh --rev "$rev" >"$work/revert.out" 2>&1 || { cat "$work/revert.out" >&2; fail "window-revert.sh failed"; }
grep -q 'consume' "$server" || fail "revert did not restore the previous configuration"
grep -q '^dir = "/net/old/archive"' "$server" || fail "revert did not restore the previous archive"
[ ! -e "$home/.local/libexec/sparrow/sparrowd.before-$rev" ] || fail "revert left the backup in place"
grep -q 'start sparrow.service' "$log" || fail "revert did not start the previous daemon"

# A missing backup stops the way back before anything else changes.
: >"$log"
if sh deploy/window-revert.sh --rev "nobackup" >/dev/null 2>&1; then fail "revert accepted a missing backup"; fi
[ ! -s "$log" ] || fail "revert stopped a unit although its backup was missing"

echo "window-rehearsal: PASS"
