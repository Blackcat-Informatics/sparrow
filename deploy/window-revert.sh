#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# The way back from deploy/window-start.sh. The backups are checked before anything stops. After
# the daemon stops, an EXIT trap starts the previous daemon whatever happens next, so the producer
# socket is down only until the previous configuration runs. The new store is kept, not removed.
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

libexec=$HOME/.local/libexec/sparrow
units=$HOME/.config/systemd/user
config=$HOME/.config/sparrow/server.toml
record=$libexec/window-$rev.state
[ -f "$record" ] || { echo "error: $record is missing; nothing was stopped" >&2; exit 1; }
daemon_before=$(sed -n 's/^daemon=//p' "$record")
units_before=$(sed -n 's/^units=//p' "$record")
[ -f "$config.before-$rev" ] || { echo "error: $config.before-$rev is missing; nothing was stopped" >&2; exit 1; }
if [ "$daemon_before" = present ]; then
	[ -f "$libexec/sparrowd.before-$rev" ] || { echo "error: $libexec/sparrowd.before-$rev is missing; nothing was stopped" >&2; exit 1; }
fi

start_previous() {
	state=$($SYSTEMCTL --user is-active sparrow.service 2>/dev/null || true)
	[ "$state" = active ] || $SYSTEMCTL --user start sparrow.service || echo "error: could not start sparrow.service; start it by hand" >&2
}
# A previous daemon is started on any later exit; a host with none stays inactive.
if [ "$daemon_before" = present ]; then
	trap start_previous EXIT
fi

$SYSTEMCTL --user stop sparrow-ship-files.timer sparrow-ship-files.service 2>/dev/null || true
$SYSTEMCTL --user stop sparrow.service
mv -f "$config.before-$rev" "$config"
if [ "$daemon_before" = present ]; then
	mv -f "$libexec/sparrowd.before-$rev" "$libexec/sparrowd"
	start_previous
	echo "reverted: the previous configuration and daemon image are running; the new store is kept"
else
	# Nothing was installed before the window: remove what the window installed, leave the unit inactive.
	rm -f "$libexec/sparrowd" "$libexec/sparrow-ship-files" "$libexec"/sparrowd-schema*-"$rev" \
		"$libexec"/sparrow-schema*-"$rev" "$libexec"/sparrow-ship-files-schema*-"$rev"
	[ -L "$HOME/.local/bin/sparrow" ] && rm -f "$HOME/.local/bin/sparrow"
	if [ "$units_before" = absent ]; then
		$SYSTEMCTL --user disable --now sparrow-ship-files.timer 2>/dev/null || true
		rm -f "$units/sparrow-ship-files.timer" "$units/sparrow-ship-files.service"
		$SYSTEMCTL --user daemon-reload
	fi
	echo "reverted: no daemon image was installed before the window; the unit is inactive and the new store is kept"
fi
rm -f "$record"
