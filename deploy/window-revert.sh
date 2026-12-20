#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# The way back from deploy/window-start.sh. The daemon and its producer socket are one unit, so the
# producer socket is unavailable from the stop until the previous configuration is running again.
# The new store is kept, not removed. Usage:
#   deploy/window-revert.sh --rev REV     (REV names the backup window-start.sh wrote)
set -eu

rev=
while [ $# -gt 0 ]; do
	case $1 in
		--rev) rev=$2; shift 2 ;;
		*) echo "usage: $0 --rev REV" >&2; exit 2 ;;
	esac
done
[ -n "$rev" ] || { echo "usage: $0 --rev REV" >&2; exit 2; }

cfg="$HOME/.config/sparrow/server.toml"
backup="$cfg.before-$rev"
[ -f "$backup" ] || { echo "error: $backup is missing; the previous configuration cannot be restored" >&2; exit 1; }

systemctl --user stop sparrow-ship-files.timer sparrow-ship-files.service 2>/dev/null || true
systemctl --user stop sparrow.service
mv -f "$backup" "$cfg"
libexec="$HOME/.local/libexec/sparrow"
[ -f "$libexec/sparrowd.before-$rev" ] || { echo "error: $libexec/sparrowd.before-$rev is missing" >&2; exit 1; }
mv -f "$libexec/sparrowd.before-$rev" "$libexec/sparrowd"
systemctl --user start sparrow.service
echo "reverted: the previous configuration is running again; the new store is kept"
