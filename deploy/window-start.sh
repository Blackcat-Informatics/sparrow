#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# First start of the daemon on an empty segment store, and of the file shipper beside it. Runs only
# when a window is ordered. Usage:
#   deploy/window-start.sh --rev REV --store DIR --archive DIR [--previous IMAGE]
# REV is the commit whose ./bin images (make install-bin) are installed; the tree must be clean.
# The start records the pre-window state, which the way back restores: a daemon image that was
# installed, or none. --previous optionally names the image to keep as that state.
# Every check runs before the first change; a failure after that leaves the previous daemon
# restorable by deploy/window-revert.sh --rev REV.
set -eu

. "$(dirname -- "$0")/window-common.sh"

rev= store= archive= previous=
while [ $# -gt 0 ]; do
	case $1 in
		--rev) rev=$2; shift 2 ;;
		--store) store=$2; shift 2 ;;
		--archive) archive=$2; shift 2 ;;
		--previous) previous=$2; shift 2 ;;
		*) echo "usage: $0 --rev REV --store DIR --archive DIR [--previous IMAGE]" >&2; exit 2 ;;
	esac
done
[ -n "$rev" ] && [ -n "$store" ] && [ -n "$archive" ] ||
	{ echo "usage: $0 --rev REV --store DIR --archive DIR [--previous IMAGE]" >&2; exit 2; }

root=$(window_root)
window_require_clean "$root"
full=$(git -C "$root" rev-parse --short=7 "$rev")
schema=$(window_schema "$root")
bin=${SPARROW_WINDOW_BIN:-$root/bin}
daemon=$bin/sparrowd-schema$schema-$full
cli=$bin/sparrow-schema$schema-$full
shipper=$bin/sparrow-ship-files-schema$schema-$full
libexec=$HOME/.local/libexec/sparrow
units=$HOME/.config/systemd/user
for image in "$daemon" "$cli" "$shipper"; do
	[ -x "$image" ] || { echo "error: $image is missing; run make install-bin at $rev" >&2; exit 1; }
done
[ -z "$previous" ] || [ -x "$previous" ] || { echo "error: --previous $previous is not an executable image" >&2; exit 1; }
[ -f "$HOME/.config/sparrow/server.toml" ] || { echo "error: the live configuration is missing" >&2; exit 1; }

# Preconditions: nothing running, the store is new, and the archive is on NFS.
for unit in sparrow.service sparrow-ship-files.timer; do
	state=$($SYSTEMCTL --user is-active "$unit" 2>/dev/null || true)
	[ "$state" = inactive ] || [ "$state" = failed ] || { echo "error: $unit is $state; stop it first" >&2; exit 1; }
done
[ ! -e "$store" ] || { echo "error: $store exists; a new store needs an absent directory" >&2; exit 1; }
$FINDMNT -T "$archive" -n -o FSTYPE | grep -qE '^nfs4?$' || { echo "error: $archive is not on an NFS mount" >&2; exit 1; }

# Generate both configurations in scratch files and check them with the candidates, before anything
# is installed or replaced.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
window_generate_server "$work/server.toml" "$store" "$archive"
window_generate_ship "$work/ship-files.toml" "$store" "$root/deploy/config/ship-files.toml.example"
"$daemon" --check-config "$work/server.toml"
"$shipper" --check "$work/ship-files.toml"

# Install: the stable names the units run, and the revision-qualified copies beside them.
mkdir -p "$libexec" "$HOME/.local/bin" "$HOME/.config/sparrow" "$units" "$HOME/.local/state/sparrow/ship-files"
# The pre-window state: a daemon image is kept for the way back when one is installed or named;
# otherwise the way back leaves the unit inactive with no image installed, as the host is today.
if [ -n "$previous" ]; then
	cp -p "$previous" "$libexec/sparrowd.before-$full"
	daemon_before=present
elif [ -f "$libexec/sparrowd" ]; then
	cp -p "$libexec/sparrowd" "$libexec/sparrowd.before-$full"
	daemon_before=present
else
	daemon_before=absent
fi
units_before=absent
[ -f "$units/sparrow-ship-files.timer" ] && units_before=present
printf 'daemon=%s\nunits=%s\n' "$daemon_before" "$units_before" >"$libexec/window-$full.state"
cp -p "$HOME/.config/sparrow/server.toml" "$HOME/.config/sparrow/server.toml.before-$full"
install -m 0755 "$daemon" "$libexec/$(basename "$daemon")"
install -m 0755 "$daemon" "$libexec/sparrowd"
install -m 0755 "$cli" "$libexec/$(basename "$cli")"
install -m 0755 "$shipper" "$libexec/$(basename "$shipper")"
install -m 0755 "$shipper" "$libexec/sparrow-ship-files"
ln -sfn "$libexec/$(basename "$cli")" "$HOME/.local/bin/sparrow"
install -m 0600 "$work/server.toml" "$HOME/.config/sparrow/server.toml"
[ -f "$HOME/.config/sparrow/ship-files.toml" ] || install -m 0600 "$work/ship-files.toml" "$HOME/.config/sparrow/ship-files.toml"
install -m 0644 "$root/deploy/systemd/user/sparrow-ship-files.service" "$units/"
install -m 0644 "$root/deploy/systemd/user/sparrow-ship-files.timer" "$units/"
$SYSTEMCTL --user daemon-reload

# The store directory and the daemon: start it alone, then wait for its socket and check it answers.
install -d -m 0700 "$store" "$store/segments"
$SYSTEMCTL --user start sparrow.service
tries=0
until [ -e "$store/rpc.sock" ]; do
	tries=$((tries + 1))
	[ "$tries" -le 60 ] || { echo "error: the daemon did not open $store/rpc.sock; see journalctl --user -u sparrow.service" >&2; exit 1; }
	sleep 1
done
"$HOME/.local/bin/sparrow" "$store/rpc.sock" status
# The shipper's timer comes last, after the daemon answers.
$SYSTEMCTL --user enable --now sparrow-ship-files.timer
echo "daemon and file shipper started at $full on $store; the way back is: deploy/window-revert.sh --rev $full"
