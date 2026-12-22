#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# First start of the daemon on an empty segment store. Runs only when a window is ordered. Usage:
#   deploy/window-start.sh --rev REV --store DIR --archive DIR [--previous IMAGE]
# REV is the commit whose ./bin images (make install-bin) are installed; the tree must be clean.
# The start records the pre-window state, which the way back restores: the daemon image that was
# installed or none, and the target of the sparrow link or none. --previous optionally names the
# image to keep as the previous daemon. Every check runs before the first change. Any failure after
# the first change runs deploy/window-revert.sh, so the recorded state is restored without a second
# command. SPARROW_WINDOW_SOCKET_WAIT (seconds, default 60) bounds the wait for the daemon's socket.
# The file shipper is not installed by this script.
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
libexec=$HOME/.local/libexec/sparrow
link=$HOME/.local/bin/sparrow
socket_wait=${SPARROW_WINDOW_SOCKET_WAIT:-60}
for image in "$daemon" "$cli"; do
	[ -x "$image" ] || { echo "error: $image is missing; run make install-bin at $rev" >&2; exit 1; }
done
[ -z "$previous" ] || [ -x "$previous" ] || { echo "error: --previous $previous is not an executable image" >&2; exit 1; }
[ -f "$HOME/.config/sparrow/server.toml" ] || { echo "error: the live configuration is missing" >&2; exit 1; }
case $socket_wait in ''|*[!0-9]*) echo "error: SPARROW_WINDOW_SOCKET_WAIT must be a whole number of seconds" >&2; exit 2 ;; esac

# Preconditions: sparrow.service is not running, the store is new, the archive is on NFS, and the
# link can be restored, which needs it to be a symbolic link or absent.
state=$($SYSTEMCTL --user is-active sparrow.service 2>/dev/null || true)
[ "$state" = inactive ] || [ "$state" = failed ] || { echo "error: sparrow.service is $state; stop it first" >&2; exit 1; }
[ ! -e "$store" ] || { echo "error: $store exists; a new store needs an absent directory" >&2; exit 1; }
# The daemon's socket sits directly in the store. Linux refuses a Unix socket path of 108 bytes or
# more, the terminating NUL included, so the path is checked before anything changes.
socket_path=$store/rpc.sock
socket_bytes=$(printf '%s' "$socket_path" | wc -c)
[ "$socket_bytes" -le 107 ] || {
	echo "error: the socket $socket_path is $socket_bytes bytes; Linux allows 107, so give --store a shorter path" >&2
	exit 1
}
$FINDMNT -T "$archive" -n -o FSTYPE | grep -qE '^nfs4?$' || { echo "error: $archive is not on an NFS mount" >&2; exit 1; }
if [ -L "$link" ]; then
	link_before=$(readlink "$link")
elif [ -e "$link" ]; then
	echo "error: $link is not a symbolic link; the way back could not restore it" >&2; exit 1
else
	link_before=absent
fi

# Generate the daemon configuration in a scratch file and check it with the candidate, before any
# change.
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
# The lexicons the release names: exactly one bundle in the release images, read from its installed
# location under /usr/local/share/sparrow, which deploy/install.sh populates.
bundles=$(find "$bin" -mindepth 1 -maxdepth 1 -type d -name 'lexicons-*')
[ "$(printf '%s\n' "$bundles" | grep -c .)" = 1 ] || { echo "error: $bin must hold exactly one lexicons-* bundle" >&2; exit 1; }
lexicons=$SPARROW_WINDOW_SHARE/$(basename -- "$bundles")/artifacts
[ -d "$lexicons" ] || { echo "error: $lexicons is not installed; run deploy/install.sh for $full first" >&2; exit 1; }
window_generate_server "$work/server.toml" "$store" "$archive" "$lexicons"
"$daemon" --check-config "$work/server.toml"

# Record the pre-window state and keep the backups before the first change.
mkdir -p "$libexec" "$HOME/.local/bin" "$HOME/.config/sparrow"
if [ -n "$previous" ]; then
	cp -p "$previous" "$libexec/sparrowd.before-$full"
	daemon_before=present
elif [ -f "$libexec/sparrowd" ]; then
	cp -p "$libexec/sparrowd" "$libexec/sparrowd.before-$full"
	daemon_before=present
else
	daemon_before=absent
fi
cp -p "$HOME/.config/sparrow/server.toml" "$HOME/.config/sparrow/server.toml.before-$full"
printf 'daemon=%s\nlink=%s\n' "$daemon_before" "$link_before" >"$libexec/window-$full.state"
started=1

# Install: the stable name the unit runs, the revision-qualified copies beside it, and the link.
install -m 0755 "$daemon" "$libexec/$(basename "$daemon")"
install -m 0755 "$daemon" "$libexec/sparrowd"
install -m 0755 "$cli" "$libexec/$(basename "$cli")"
ln -sfn "$libexec/$(basename "$cli")" "$link"
install -m 0600 "$work/server.toml" "$HOME/.config/sparrow/server.toml"

# The store directory and the daemon: start it, wait for its socket, and check that it answers.
install -d -m 0700 "$store" "$store/segments"
$SYSTEMCTL --user start sparrow.service
tries=0
until [ -e "$store/rpc.sock" ]; do
	tries=$((tries + 1))
	[ "$tries" -le "$socket_wait" ] || { echo "error: the daemon did not open $store/rpc.sock; see journalctl --user -u sparrow.service" >&2; exit 1; }
	sleep 1
done
state=$($SYSTEMCTL --user is-active sparrow.service 2>/dev/null || true)
[ "$state" = active ] || { echo "error: sparrow.service is $state after its socket opened" >&2; exit 1; }
"$link" "$store/rpc.sock" status
echo "daemon started at $full on $store; the way back is: deploy/window-revert.sh --rev $full"
