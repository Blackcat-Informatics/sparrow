#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# The way back from deploy/window-start.sh. It restores the state the start recorded: the
# configuration, the daemon image (when one was installed) and the target of the sparrow link. The
# backups and the record are checked before anything stops. A previous daemon is started on any later
# exit. The new store is kept, not removed.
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
config=$HOME/.config/sparrow/server.toml
link=$HOME/.local/bin/sparrow
record=$libexec/window-$rev.state
[ -f "$record" ] || { echo "error: $record is missing; nothing was stopped" >&2; exit 1; }
daemon_before=$(sed -n 's/^daemon=//p' "$record")
link_before=$(sed -n 's/^link=//p' "$record")
[ -n "$daemon_before" ] && [ -n "$link_before" ] || { echo "error: $record is incomplete; nothing was stopped" >&2; exit 1; }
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

$SYSTEMCTL --user stop sparrow.service
# A daemon that failed to start leaves its unit failed; clear that so the recorded state is the
# only state the unit is left in.
$SYSTEMCTL --user reset-failed sparrow.service 2>/dev/null || true
mv -f "$config.before-$rev" "$config"

# The candidate names are the window's own installs, so they are removed whatever was recorded.
rm -f "$libexec"/sparrowd-schema*-"$rev" "$libexec"/sparrow-schema*-"$rev"
if [ "$daemon_before" = present ]; then
	mv -f "$libexec/sparrowd.before-$rev" "$libexec/sparrowd"
else
	rm -f "$libexec/sparrowd"
fi
if [ "$link_before" = absent ]; then
	[ -L "$link" ] && rm -f "$link"
else
	ln -sfn "$link_before" "$link"
fi
rm -f "$record"

if [ "$daemon_before" = present ]; then
	start_previous
	echo "reverted: the previous configuration and daemon image are running; the new store is kept"
else
	echo "reverted: no daemon image was installed before the window; the unit is inactive and the new store is kept"
fi
