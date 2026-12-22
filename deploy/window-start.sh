#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# First start of the installed system daemon on an empty segment store. Runs only when a window is
# ordered. Usage:
#   deploy/window-start.sh --rev REV --store DIR --archive DIR [--rehearse]
# REV is the commit whose ./bin images (make install-bin) are installed; the tree must be clean.
# --rehearse runs every check, prints each as PASS or FAIL, and changes nothing.
# A live start runs the same checks first. Then it stops the development user unit, installs the
# configuration and the store directory, and runs deploy/start.sh, which installs the images and
# starts sparrow.service. Each privileged step runs under sudo in this script. A failure after the
# first change runs deploy/window-revert.sh, which restores the recorded state and restarts the
# development user unit when it was running, so no failed step leaves both daemons down.
set -eu

. "$(dirname -- "$0")/window-common.sh"

rev= store= archive= rehearse=0
usage() { echo "usage: $0 --rev REV --store DIR --archive DIR [--rehearse]" >&2; exit 2; }
while [ $# -gt 0 ]; do
	case $1 in
		--rev) rev=$2; shift 2 ;;
		--store) store=$2; shift 2 ;;
		--archive) archive=$2; shift 2 ;;
		--rehearse) rehearse=1; shift ;;
		*) usage ;;
	esac
done
[ -n "$rev" ] && [ -n "$store" ] && [ -n "$archive" ] || usage

root=$(window_root)
full=$(git -C "$root" rev-parse --short=7 "$rev")
schema=$(window_schema "$root")
bin=${SPARROW_WINDOW_BIN:-$root/bin}
daemon=$bin/sparrowd-schema$schema-$full
cli=$bin/sparrow-schema$schema-$full
libexec=$SPARROW_PREFIX/libexec/sparrow
cli_link=$SPARROW_PREFIX/bin/sparrow
state_dir=$HOME/.local/state/sparrow-window
record=$state_dir/window-$full.state
backup=$state_dir/server.toml.before-$full
socket_path=$store/rpc.sock
work=$(mktemp -d)
started=0
on_exit() {
	status=$?
	rm -rf "$work"
	if [ "$status" -ne 0 ] && [ "$started" = 1 ]; then
		echo "error: the start failed; restoring the recorded state" >&2
		sh "$(dirname -- "$0")/window-revert.sh" --rev "$full" ||
			echo "error: the revert failed; run deploy/window-revert.sh --rev $full by hand" >&2
	fi
	exit "$status"
}
trap on_exit EXIT

# The release lexicon bundle is the one for the PurRDF revision the registry records, which
# tools/install-bin.sh archives into ./bin and deploy/install.sh installs. ./bin keeps older bundles.
purrdf_rev=$(python3 -I -B -c 'import sys, tomllib
with open(sys.argv[1], "rb") as f:
    print(tomllib.load(f)["supplier"]["purrdf"]["git_revision"])' "$root/registry/compatibility.toml" 2>/dev/null || true)
lexicons=
[ -n "$purrdf_rev" ] && lexicons=$SPARROW_PREFIX/share/sparrow/lexicons-$purrdf_rev/artifacts

failed=0
pass() { echo "PASS $1"; }
fail() { echo "FAIL $1: $2"; failed=1; }
# check NAME REASON COMMAND...: PASS when the command succeeds, otherwise FAIL with REASON.
check() {
	name=$1 reason=$2
	shift 2
	if "$@" >/dev/null 2>&1; then pass "$name"; else fail "$name" "$reason"; fi
}
# step NAME COMMAND...: a live step. A failure ends the start, and the exit runs the revert.
step() {
	name=$1
	shift
	if "$@"; then pass "$name"; else fail "$name" "the step failed"; exit 1; fi
}

clean_tree() { [ "${SPARROW_WINDOW_REHEARSAL:-0}" = 1 ] || [ -z "$(git -C "$root" status --porcelain)" ]; }
images_present() { [ -x "$daemon" ] && [ -x "$cli" ]; }
lexicons_installed() { [ -n "$lexicons" ] && [ -d "$bin/lexicons-$purrdf_rev" ] && [ -d "$lexicons" ]; }
# An absent store is proven by ENOENT. A path the operator cannot read is not treated as absent.
store_absent() {
	err=$(stat -- "$store" 2>&1) && return 1
	case $err in *"No such file or directory"*) return 0 ;; *) return 1 ;; esac
}
socket_short() { [ "$(printf '%s' "$socket_path" | wc -c)" -le 107 ]; }
# The archive directory may not exist yet, so the mount is read at its nearest existing ancestor.
archive_on_nfs() {
	probe=$archive
	while [ ! -e "$probe" ] && [ "$probe" != / ]; do probe=$(dirname -- "$probe"); done
	$FINDMNT -T "$probe" -n -o FSTYPE | grep -qE '^nfs4?$'
}
# The store sits on the state volume, which must be mounted; the unit refuses to start without it.
store_on_state_volume() { $FINDMNT -T "$(dirname -- "$store")" -n -o FSTYPE | grep -qx xfs; }
# The installed unit grants the store its write path; a store the unit does not grant is refused.
unit_grants_store() { grep -qF "ReadWritePaths=$store " "$SPARROW_WINDOW_UNIT_FILE"; }
# The archive is created by the sparrow account, so an existing path must be a directory. Its owner is
# not compared: an NFS export may map every client to one uid, and the daemon needs only to write there.
archive_ready() { [ ! -e "$archive" ] || [ -d "$archive" ]; }
links_restorable() {
	for link in "$libexec/sparrowd" "$libexec/sparrowd.previous" "$libexec/sparrow" \
		"$libexec/sparrow.previous" "$cli_link"; do
		[ ! -e "$link" ] || [ -L "$link" ] || return 1
	done
}
candidate_config() {
	window_generate_server "$work/server.toml" "$store" "$archive" "$lexicons" &&
		"$daemon" --check-config "$work/server.toml"
}
system_unit_stopped() { ! $SYSTEMCTL is-active --quiet "$SPARROW_UNIT"; }

check "clean tree" "the working tree is dirty" clean_tree
check "candidate images" "$daemon or $cli is missing; run make install-bin at $rev" images_present
check "lexicon bundle" "lexicons-$purrdf_rev must be in $bin and installed under $SPARROW_PREFIX/share/sparrow (run deploy/install.sh)" lexicons_installed
check "new store" "$store exists or cannot be read; run the rehearsal under sudo if its parent is not readable" store_absent
check "socket path" "$socket_path is over 107 bytes; give --store a shorter path" socket_short
check "archive on NFS" "$archive is not on an NFS mount" archive_on_nfs
check "archive ready" "$archive exists and is not owned by the sparrow account" archive_ready
check "store on the state volume" "$store is not on a mounted xfs state volume" store_on_state_volume
check "unit grants the store" "$SPARROW_WINDOW_UNIT_FILE does not grant ReadWritePaths=$store" unit_grants_store
check "ingest and service groups" "the group sparrow-ingest or sparrow does not exist" sh -c 'getent group sparrow-ingest && getent group sparrow'
check "sparrow account" "the account sparrow does not exist" id -u sparrow
check "configuration" "the configuration does not generate or fail --check-config" candidate_config
check "links restorable" "a link is a plain file; the way back could not restore it" links_restorable
check "sudo available" "$SUDO is not installed" command -v "$SUDO"
check "system unit stopped" "$SPARROW_UNIT is active; stop it first (deploy/stop.sh)" system_unit_stopped

# The development unit is recorded, not checked: the window stops it and the way back restarts it.
dev_state=$($SYSTEMCTL --user is-active "$SPARROW_UNIT" 2>/dev/null || true)
pass "development unit: ${dev_state:-unknown}"

if [ "$failed" = 1 ]; then
	echo "refused: at least one check failed; no change was made" >&2
	exit 1
fi
if [ "$rehearse" = 1 ]; then
	echo "rehearsal: every check passed; no change was made"
	exit 0
fi

# Record the pre-window state before the first change: the development unit, the configuration (kept
# as a root-owned backup), and every link the start may move.
link_target() { if [ -L "$1" ]; then readlink -- "$1"; else echo absent; fi; }
mkdir -p "$state_dir"
user_unit=no
[ "$dev_state" = active ] && user_unit=yes
# The configuration sits in a directory the operator cannot read, so its presence is asked as root.
if $SUDO test -e "$SPARROW_CONFIG"; then
	config_before=present
	$SUDO install -D -m 0600 -- "$SPARROW_CONFIG" "$backup"
else
	config_before=absent
fi
{
	echo "user_unit=$user_unit"
	echo "config=$config_before"
	echo "daemon_link=$(link_target "$libexec/sparrowd")"
	echo "daemon_previous=$(link_target "$libexec/sparrowd.previous")"
	echo "cli_link=$(link_target "$libexec/sparrow")"
	echo "cli_previous=$(link_target "$libexec/sparrow.previous")"
	echo "cli_path=$(link_target "$cli_link")"
	# Images deploy/install.sh placed before the window are kept by the way back.
	if [ -e "$libexec/$(basename -- "$daemon")" ] || [ -e "$libexec/$(basename -- "$cli")" ]; then
		echo "images=present"
	else
		echo "images=absent"
	fi
} >"$record"
started=1
pass "recorded the pre-window state in $record"

# Live steps. Every privileged call goes through sudo here.
if [ "$user_unit" = yes ]; then
	step "development unit stopped" $SYSTEMCTL --user stop "$SPARROW_UNIT"
fi
step "sparrow reaches the store parent" $SUDO -u sparrow test -x "$(dirname -- "$store")"
if [ ! -e "$archive" ]; then
	step "archive created as sparrow" $SUDO -u sparrow mkdir -m 0700 -- "$archive"
fi
# The daemon writes the archive as sparrow: prove that by writing and removing a probe file as it.
step "archive writable by sparrow" $SUDO -u sparrow sh -c 'probe="$1/.window-probe.$$" && : >"$probe" && rm -f -- "$probe"' sh "$archive"
step "configuration directory" $SUDO install -d -m 0755 -- "$(dirname -- "$SPARROW_CONFIG")"
step "configuration installed" $SUDO install -m 0640 -o root -g sparrow -- "$work/server.toml" "$SPARROW_CONFIG"
step "store directory" $SUDO install -d -m 0700 -o sparrow -g sparrow -- "$store" "$store/segments"
# The unit grants the intake directory without an optional prefix, so it must exist before the start.
step "intake directory" $SUDO install -d -m 0770 -o sparrow -g sparrow -- "$(dirname -- "$store")/intake-live"
step "images installed and daemon started" $SUDO "$root/deploy/start.sh" --rev "$full"
step "status over the socket" $SUDO "$libexec/sparrow" "$socket_path" status
step "unit active" $SUDO $SYSTEMCTL is-active --quiet "$SPARROW_UNIT"

echo "started $full on $store; the way back is: deploy/window-revert.sh --rev $full"
