#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Rehearses deploy/window-start.sh and deploy/window-revert.sh against stub images, a stub systemctl
# and findmnt, and a scratch HOME. Four cases: a daemon image installed before the window (present)
# or none (absent, the host today), each with a daemon that opens its socket (ok) or never does
# (nobind, the daemon that exits at start). The nobind cases show the start reverting itself. Checks
# the generated configuration, the installed and removed files, the recorded state, the link, and the
# order of the systemctl calls. Runs in make deploy-test. It proves the scripts' steps and their order;
# the window's own --check-config runs the real binary.
set -eu

root=$(cd -- "$(dirname -- "$0")/../.." && pwd)
rev=$(git -C "$root" rev-parse --short=7 HEAD)
schema=$(sed -n 's/^pub const SCHEMA_VERSION: u32 = \([0-9]*\);/\1/p' "$root/crates/sparrow-client/src/lib.rs")
export SPARROW_WINDOW_SOCKET_WAIT=2

fail() { echo "window-rehearsal: FAIL ($1): $2" >&2; exit 1; }

# rehearse CASE INSTALLED SOCKET: INSTALLED is "present" when a previous daemon image is installed;
# SOCKET is "ok" when the stub daemon opens its socket on start, "nobind" when it does not.
rehearse() {
	case_name=$1
	installed=$2
	socket=$3
	work=$(mktemp -d)
	home=$work/home
	store=$work/store
	archive=$work/archive
	bin=$work/bin
	log=$work/systemctl.log
	mkdir -p "$home/.config/sparrow" "$home/.local/libexec/sparrow" "$home/.local/bin" "$bin" "$archive"
	server=$home/.config/sparrow/server.toml
	libexec=$home/.local/libexec/sparrow
	link=$home/.local/bin/sparrow

	# Live configuration: the development store with one consume watch, the endpoints the window
	# drops, and an archive table.
	cat >"$server" <<CONF
socket_path = "/SPARROW/store/rpc.sock"
data_dir = "/SPARROW/store"
disk_budget = 53687091200
max_records = 100000
rpc_tcp_address = "127.0.0.1:518"
rpc_tcp_secret_file = "/etc/sparrow/tcp.secret"
ingest_socket_path = "/run/sparrow-ingest/ingest.sock"
ingest_socket_gid = 1001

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

	# The sparrow link points at a previous CLI image, as on the host today.
	printf '#!/bin/sh\nexit 0\n' >"$libexec/sparrow-segment-old"
	chmod 0755 "$libexec/sparrow-segment-old"
	ln -s "$libexec/sparrow-segment-old" "$link"

	# Stub candidate images: the daemon accepts --check-config and the CLI answers status.
	for image in "sparrowd-schema$schema-$rev" "sparrow-schema$schema-$rev"; do
		printf '#!/bin/sh\nexit 0\n' >"$bin/$image"
		chmod 0755 "$bin/$image"
	done
	if [ "$installed" = present ]; then
		printf '#!/bin/sh\necho previous\n' >"$libexec/sparrowd"
		chmod 0755 "$libexec/sparrowd"
	fi

	# Stub lexicon bundle in the release images and its installed copy under a scratch share root,
	# which window-start.sh checks for the five CBOR lexicons.
	mkdir -p "$bin/lexicons-stub/artifacts" "$work/share/lexicons-stub/artifacts"
	for name in a b c d e; do
		for dir in "$bin/lexicons-stub/artifacts" "$work/share/lexicons-stub/artifacts"; do
			printf x >"$dir/$name.cbor"
		done
	done

	# Stub systemctl: logs each call. A start of sparrow.service marks it running and, when the stub
	# daemon binds, opens the socket; a stop clears the mark.
	cat >"$work/systemctl" <<STUB
#!/bin/sh
echo "\$*" >>"$log"
case "\$*" in
	*"is-active"*) if [ -f "$work/running" ]; then echo active; else echo inactive; fi ;;
	*"start sparrow.service"*)
		touch "$work/running"
		if [ "$socket" = ok ]; then mkdir -p "$store" && touch "$store/rpc.sock"; fi ;;
	*"stop sparrow.service"*) rm -f "$work/running" ;;
esac
exit 0
STUB
	chmod 0755 "$work/systemctl"
	printf '#!/bin/sh\necho nfs4\n' >"$work/findmnt"
	chmod 0755 "$work/findmnt"

	export HOME="$home" SYSTEMCTL="$work/systemctl" FINDMNT="$work/findmnt"
	export SPARROW_WINDOW_BIN="$bin" SPARROW_WINDOW_REHEARSAL=1 SPARROW_WINDOW_SHARE="$work/share"
	cd "$root"

	if [ "$socket" = ok ]; then
		sh deploy/window-start.sh --rev "$rev" --store "$store" --archive "$archive" >"$work/start.out" 2>&1 ||
			{ cat "$work/start.out" >&2; fail "$case_name" "window-start.sh failed"; }
		grep -q "^socket_path = \"$store/rpc.sock\"" "$server" || fail "$case_name" "socket_path not the new store"
		grep -q "^data_dir = \"$store\"" "$server" || fail "$case_name" "data_dir not the new store"
		grep -q "^segment_store_path = \"$store/segments\"" "$server" || fail "$case_name" "segment_store_path missing"
		grep -q "^dir = \"$archive\"" "$server" || fail "$case_name" "archive dir not the new archive"
		grep -q "consume" "$server" && fail "$case_name" "a development consume watch was kept"
		grep -q "^disk_budget = " "$server" || fail "$case_name" "a live setting was dropped"
		grep -Eq '^(rpc_tcp_address|rpc_tcp_secret_file) = ' "$server" &&
			fail "$case_name" "a TCP endpoint was kept"
		grep -q '^ingest_socket_path = "/run/sparrow-ingest/ingest.sock"' "$server" || fail "$case_name" "ingest socket endpoint missing"
		grep -q "^ingest_socket_gid = $(getent group sparrow-ingest | cut -d: -f3)\$" "$server" || fail "$case_name" "ingest socket group not the sparrow-ingest gid"
		grep -q "^daemon=$installed\$" "$libexec/window-$rev.state" || fail "$case_name" "the record does not state the daemon as $installed"
		grep -q "^link=$libexec/sparrow-segment-old\$" "$libexec/window-$rev.state" || fail "$case_name" "the record does not state the link target"
		[ "$(readlink "$link")" = "$libexec/sparrow-schema$schema-$rev" ] || fail "$case_name" "the link does not name the candidate"
		[ ! -e "$home/.config/sparrow/ship-files.toml" ] || fail "$case_name" "the start wrote a shipper configuration"
		[ ! -e "$home/.config/systemd/user/sparrow-ship-files.timer" ] || fail "$case_name" "the start installed a shipper timer"
		: >"$log"
		sh deploy/window-revert.sh --rev "$rev" >"$work/revert.out" 2>&1 ||
			{ cat "$work/revert.out" >&2; fail "$case_name" "window-revert.sh failed"; }
	else
		: >"$log"
		if sh deploy/window-start.sh --rev "$rev" --store "$store" --archive "$archive" >"$work/start.out" 2>&1; then
			fail "$case_name" "window-start.sh accepted a daemon that never bound"
		fi
		grep -q 'restoring the recorded state' "$work/start.out" || fail "$case_name" "the start did not revert itself"
		grep -q 'stop sparrow.service' "$log" || fail "$case_name" "the start did not stop the daemon it started"
	fi

	grep -q 'consume' "$server" || fail "$case_name" "revert did not restore the previous configuration"
	grep -q '^dir = "/net/old/archive"' "$server" || fail "$case_name" "revert did not restore the previous archive"
	grep -q '^rpc_tcp_address = ' "$server" || fail "$case_name" "revert did not restore the previous endpoints"
	[ ! -e "$libexec/window-$rev.state" ] || fail "$case_name" "revert left the record"
	[ "$(readlink "$link")" = "$libexec/sparrow-segment-old" ] || fail "$case_name" "revert did not restore the sparrow link"
	[ ! -e "$libexec/sparrow-schema$schema-$rev" ] && [ ! -e "$libexec/sparrowd-schema$schema-$rev" ] ||
		fail "$case_name" "revert left a revision-qualified candidate installed"
	grep -q 'reset-failed sparrow.service' "$log" || fail "$case_name" "revert did not clear a failed unit"
	if [ "$installed" = present ]; then
		grep -qx 'echo previous' "$libexec/sparrowd" && [ ! -e "$libexec/sparrowd.before-$rev" ] || fail "$case_name" "previous daemon not restored"
		grep -E 'start sparrow|stop sparrow' "$log" | tail -1 | grep -q 'start sparrow.service' || fail "$case_name" "revert did not start the previous daemon last"
	else
		[ ! -e "$libexec/sparrowd" ] || fail "$case_name" "candidate daemon name left installed"
		grep -E 'start sparrow|stop sparrow' "$log" | tail -1 | grep -q 'stop sparrow.service' ||
			fail "$case_name" "revert ended with a start although no daemon was installed before"
	fi

	# A missing record stops the way back before anything is stopped.
	: >"$log"
	if sh deploy/window-revert.sh --rev nosuchrev >/dev/null 2>&1; then fail "$case_name" "revert accepted a missing record"; fi
	[ ! -s "$log" ] || fail "$case_name" "revert stopped a unit although its record was missing"
	rm -rf "$work"
	echo "window-rehearsal: $case_name PASS"
}

rehearse present-ok present ok
rehearse absent-ok absent ok
rehearse present-nobind present nobind
rehearse absent-nobind absent nobind

# A store whose socket path is over the Unix limit is refused before the first change.
work=$(mktemp -d)
home=$work/home
mkdir -p "$home/.config/sparrow" "$home/.local/libexec/sparrow" "$work/bin" "$work/archive"
printf 'socket_path = "/SPARROW/store/rpc.sock"\ndata_dir = "/SPARROW/store"\n[archive]\ndir = "/net/old/archive"\n' >"$home/.config/sparrow/server.toml"
for image in "sparrowd-schema$schema-$rev" "sparrow-schema$schema-$rev"; do
	printf '#!/bin/sh\nexit 0\n' >"$work/bin/$image"
	chmod 0755 "$work/bin/$image"
done
printf '#!/bin/sh\necho inactive\n' >"$work/systemctl"; chmod 0755 "$work/systemctl"
printf '#!/bin/sh\necho nfs4\n' >"$work/findmnt"; chmod 0755 "$work/findmnt"
long=$work/$(printf 'x%.0s' $(seq 1 90))
(
	export HOME="$home" SYSTEMCTL="$work/systemctl" FINDMNT="$work/findmnt" SPARROW_WINDOW_BIN="$work/bin" SPARROW_WINDOW_REHEARSAL=1
	cd "$root"
	if sh deploy/window-start.sh --rev "$rev" --store "$long" --archive "$work/archive" >"$work/start.out" 2>&1; then
		fail long-socket "a store with a socket path over 107 bytes was accepted"
	fi
)
grep -q 'Linux allows 107' "$work/start.out" || fail long-socket "the refusal does not name the limit"
[ ! -e "$home/.local/libexec/sparrow/window-$rev.state" ] || fail long-socket "a record was written before the refusal"
grep -q '^dir = "/net/old/archive"' "$home/.config/sparrow/server.toml" || fail long-socket "the configuration changed before the refusal"
rm -rf "$work"
echo "window-rehearsal: long-socket PASS"
