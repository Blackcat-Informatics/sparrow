#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Rehearses deploy/window-start.sh and deploy/window-revert.sh against stub images, a stub
# systemctl and findmnt, and a scratch HOME, for two pre-window states: a daemon image installed
# and running, and none installed (the host today). Checks the generated configurations, the
# installed and removed files, the order of the systemctl calls, and that the way back restores the
# recorded state. Runs in make deploy-test. It proves the scripts' steps and their order; the
# window's own --check and --check-config run the real binaries.
set -eu

root=$(cd -- "$(dirname -- "$0")/../.." && pwd)
rev=$(git -C "$root" rev-parse --short=7 HEAD)
schema=$(sed -n 's/^pub const SCHEMA_VERSION: u32 = \([0-9]*\);/\1/p' "$root/crates/sparrow-client/src/lib.rs")

fail() { echo "window-rehearsal: FAIL ($1): $2" >&2; exit 1; }

# rehearse CASE INSTALLED: INSTALLED is "present" when a previous daemon image is installed.
rehearse() {
	case_name=$1
	installed=$2
	work=$(mktemp -d)
	home=$work/home
	store=$work/store
	archive=$work/archive
	bin=$work/bin
	log=$work/systemctl.log
	mkdir -p "$home/.config/sparrow" "$home/.local/libexec/sparrow" "$bin" "$archive"
	server=$home/.config/sparrow/server.toml
	libexec=$home/.local/libexec/sparrow

	# Live configuration: the development store with one consume watch and an archive table.
	cat >"$server" <<CONF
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

	# Stub candidate images: the daemon accepts --check-config, the CLI answers status, and the
	# shipper accepts --check.
	for image in "sparrowd-schema$schema-$rev" "sparrow-schema$schema-$rev" "sparrow-ship-files-schema$schema-$rev"; do
		printf '#!/bin/sh\nexit 0\n' >"$bin/$image"
		chmod 0755 "$bin/$image"
	done
	if [ "$installed" = present ]; then
		printf '#!/bin/sh\nexit 0\n' >"$libexec/sparrowd"
		chmod 0755 "$libexec/sparrowd"
	fi

	# Stub systemctl: logs each call; a start of sparrow.service opens the socket, as the daemon would.
	cat >"$work/systemctl" <<STUB
#!/bin/sh
echo "\$*" >>"$log"
case "\$*" in
	*"is-active"*) echo inactive ;;
	*"start sparrow.service"*) mkdir -p "$store" && touch "$store/rpc.sock" ;;
esac
exit 0
STUB
	chmod 0755 "$work/systemctl"
	printf '#!/bin/sh\necho nfs4\n' >"$work/findmnt"
	chmod 0755 "$work/findmnt"

	export HOME="$home" SYSTEMCTL="$work/systemctl" FINDMNT="$work/findmnt"
	export SPARROW_WINDOW_BIN="$bin" SPARROW_WINDOW_REHEARSAL=1
	cd "$root"

	sh deploy/window-start.sh --rev "$rev" --store "$store" --archive "$archive" >"$work/start.out" 2>&1 ||
		{ cat "$work/start.out" >&2; fail "$case_name" "window-start.sh failed"; }
	grep -q "^socket_path = \"$store/rpc.sock\"" "$server" || fail "$case_name" "socket_path not the new store"
	grep -q "^data_dir = \"$store\"" "$server" || fail "$case_name" "data_dir not the new store"
	grep -q "^segment_store_path = \"$store/segments\"" "$server" || fail "$case_name" "segment_store_path missing"
	grep -q "^dir = \"$archive\"" "$server" || fail "$case_name" "archive dir not the new archive"
	grep -q "consume" "$server" && fail "$case_name" "a development consume watch was kept"
	grep -q "^disk_budget = " "$server" || fail "$case_name" "a live setting was dropped"
	grep -q 'reserved_roots = \["/var/lib/sparrow/intake"\]' "$home/.config/sparrow/ship-files.toml" ||
		fail "$case_name" "reserved_roots does not name the Python intake root"
	[ -f "$home/.config/systemd/user/sparrow-ship-files.timer" ] || fail "$case_name" "timer unit not installed"
	[ -f "$libexec/window-$rev.state" ] || fail "$case_name" "no pre-window record"
	grep -q "^daemon=$installed\$" "$libexec/window-$rev.state" || fail "$case_name" "the record does not state the daemon as $installed"
	start_line=$(grep -n 'start sparrow.service' "$log" | head -1 | cut -d: -f1)
	timer_line=$(grep -n 'enable --now sparrow-ship-files.timer' "$log" | cut -d: -f1)
	[ -n "$start_line" ] && [ "$timer_line" -gt "$start_line" ] || fail "$case_name" "shipper timer was not enabled after the daemon started"

	: >"$log"
	sh deploy/window-revert.sh --rev "$rev" >"$work/revert.out" 2>&1 ||
		{ cat "$work/revert.out" >&2; fail "$case_name" "window-revert.sh failed"; }
	grep -q 'consume' "$server" || fail "$case_name" "revert did not restore the previous configuration"
	grep -q '^dir = "/net/old/archive"' "$server" || fail "$case_name" "revert did not restore the previous archive"
	[ ! -e "$libexec/window-$rev.state" ] || fail "$case_name" "revert left the record"
	if [ "$installed" = present ]; then
		[ -f "$libexec/sparrowd" ] && [ ! -e "$libexec/sparrowd.before-$rev" ] || fail "$case_name" "previous daemon not restored"
		tail -1 "$log" | grep -q 'start sparrow.service' || fail "$case_name" "revert did not start the previous daemon last"
	else
		[ ! -e "$libexec/sparrowd" ] || fail "$case_name" "candidate daemon name left installed"
		[ ! -e "$home/.config/systemd/user/sparrow-ship-files.timer" ] || fail "$case_name" "timer unit left installed"
		grep -q 'start sparrow.service' "$log" && fail "$case_name" "revert started a daemon when none was installed before"
	fi

	# A missing record stops the way back before anything is stopped.
	: >"$log"
	if sh deploy/window-revert.sh --rev nosuchrev >/dev/null 2>&1; then fail "$case_name" "revert accepted a missing record"; fi
	[ ! -s "$log" ] || fail "$case_name" "revert stopped a unit although its record was missing"
	rm -rf "$work"
	echo "window-rehearsal: $case_name PASS"
}

rehearse present present
rehearse absent absent
