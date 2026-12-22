#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# The way back from deploy/window-start.sh. It stops sparrow.service, restores the system
# configuration and every link the start recorded, and removes the candidate images the window
# installed. The development user unit is restarted on any exit when it was running at the start, so
# a failed revert does not leave both daemons down. The new store is kept, not removed. Every
# privileged step runs under sudo here.
#   deploy/window-revert.sh --rev REV   (REV is the 7-character revision window-start.sh printed)
set -eu

. "$(dirname -- "$0")/window-common.sh"

rev=
while [ $# -gt 0 ]; do
	case $1 in
		--rev) rev=$2; shift 2 ;;
		*) echo "usage: $0 --rev REV" >&2; exit 2 ;;
	esac
done
[ -n "$rev" ] || { echo "usage: $0 --rev REV" >&2; exit 2; }

libexec=$SPARROW_PREFIX/libexec/sparrow
cli_link=$SPARROW_PREFIX/bin/sparrow
state_dir=$HOME/.local/state/sparrow-window
record=$state_dir/window-$rev.state
backup=$state_dir/server.toml.before-$rev
[ -f "$record" ] || { echo "error: $record is missing; nothing was stopped" >&2; exit 1; }

field() { sed -n "s/^$1=//p" "$record"; }
user_unit=$(field user_unit)
config=$(field config)
daemon_link=$(field daemon_link)
daemon_previous=$(field daemon_previous)
cli_link_before=$(field cli_link)
cli_previous=$(field cli_previous)
cli_path=$(field cli_path)
images=$(field images)
case $user_unit in yes | no) ;; *) echo "error: $record lacks user_unit; nothing was stopped" >&2; exit 1 ;; esac
case $config in present | absent) ;; *) echo "error: $record lacks config; nothing was stopped" >&2; exit 1 ;; esac
case $images in present | absent) ;; *) echo "error: $record lacks images; nothing was stopped" >&2; exit 1 ;; esac
for value in "$daemon_link" "$daemon_previous" "$cli_link_before" "$cli_previous" "$cli_path"; do
	[ -n "$value" ] || { echo "error: $record is incomplete; nothing was stopped" >&2; exit 1; }
done
if [ "$config" = present ]; then
	[ -f "$backup" ] || { echo "error: $backup is missing; nothing was stopped" >&2; exit 1; }
fi

# The development unit comes back on any exit, after the system unit has been stopped.
restart_development_unit() {
	[ "$user_unit" = yes ] || return 0
	$SYSTEMCTL --user start "$SPARROW_UNIT" || echo "error: could not start $SPARROW_UNIT; start it by hand" >&2
}
trap restart_development_unit EXIT

echo "PASS record read: $record"
$SUDO $SYSTEMCTL stop "$SPARROW_UNIT"
$SUDO $SYSTEMCTL reset-failed "$SPARROW_UNIT" 2>/dev/null || true
echo "PASS $SPARROW_UNIT stopped"

if [ "$config" = present ]; then
	$SUDO install -m 0640 -o root -g sparrow -- "$backup" "$SPARROW_CONFIG"
else
	$SUDO rm -f -- "$SPARROW_CONFIG"
fi
echo "PASS configuration restored"

# Restore a link to its recorded target, or remove it when it was absent.
restore_link() {
	if [ "$2" = absent ]; then
		$SUDO rm -f -- "$1"
	else
		$SUDO ln -sfn -- "$2" "$1"
	fi
}
restore_link "$libexec/sparrowd" "$daemon_link"
restore_link "$libexec/sparrowd.previous" "$daemon_previous"
restore_link "$libexec/sparrow" "$cli_link_before"
restore_link "$libexec/sparrow.previous" "$cli_previous"
restore_link "$cli_link" "$cli_path"
echo "PASS links restored"

# The candidate images are removed only when the window installed them; images deploy/install.sh
# placed before the window stay, so the restored links keep their targets.
if [ "$images" = absent ]; then
	for image in "$libexec"/sparrowd-schema*-"$rev" "$libexec"/sparrow-schema*-"$rev"; do
		[ -e "$image" ] || continue
		$SUDO rm -f -- "$image"
	done
	echo "PASS candidate images removed"
else
	echo "PASS candidate images kept: installed before the window"
fi

if [ "$config" = present ]; then
	$SUDO rm -f -- "$backup"
fi
rm -f -- "$record"
echo "reverted: $SPARROW_UNIT is stopped, the recorded configuration and links are restored, and the new store is kept; development unit: $user_unit"
