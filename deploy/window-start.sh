#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# First start of the daemon on an empty segment store, run by the account that owns the user units.
# Only runs when a window is ordered. Usage:
#   deploy/window-start.sh --rev REV --store DIR --archive DIR
# REV is the commit whose ./bin images (make install-bin) are installed; the tree must be clean.
# Steps stop on the first failure, so the previous configuration is never left half-replaced.
set -eu

rev= store= archive=
while [ $# -gt 0 ]; do
	case $1 in
		--rev) rev=$2; shift 2 ;;
		--store) store=$2; shift 2 ;;
		--archive) archive=$2; shift 2 ;;
		*) echo "usage: $0 --rev REV --store DIR --archive DIR" >&2; exit 2 ;;
	esac
done
[ -n "$rev" ] && [ -n "$store" ] && [ -n "$archive" ] || { echo "usage: $0 --rev REV --store DIR --archive DIR" >&2; exit 2; }

root=$(git rev-parse --show-toplevel)
[ -z "$(git -C "$root" status --porcelain)" ] || { echo "error: the working tree is dirty" >&2; exit 1; }
full=$(git -C "$root" rev-parse --short=7 "$rev")
schema=$(sed -n 's/^pub const SCHEMA_VERSION: u32 = \([0-9]*\);/\1/p' "$root/crates/sparrow-client/src/lib.rs")
bin="$root/bin"
daemon="$bin/sparrowd-schema$schema-$full"
cli="$bin/sparrow-schema$schema-$full"
shipper="$bin/sparrow-ship-files-schema$schema-$full"
for image in "$daemon" "$cli" "$shipper"; do
	[ -x "$image" ] || { echo "error: $image is missing; run make install-bin at $rev" >&2; exit 1; }
done

# Preconditions: the daemon and shipper are not running, the store is new, and the archive is NFS.
for unit in sparrow.service sparrow-ship-files.service sparrow-ship-files.timer; do
	state=$(systemctl --user is-active "$unit" 2>/dev/null || true)
	[ "$state" = inactive ] || [ "$state" = failed ] || { echo "error: $unit is $state; stop it first" >&2; exit 1; }
done
[ ! -e "$store" ] || { echo "error: $store exists; a new store needs an absent directory" >&2; exit 1; }
findmnt -T "$archive" -n -o FSTYPE | grep -qE '^nfs4?$' || { echo "error: $archive is not on an NFS mount" >&2; exit 1; }

# Install the candidates under their own names, then point the stable link at the CLI.
libexec="$HOME/.local/libexec/sparrow"
mkdir -p "$libexec" "$HOME/.local/bin" "$HOME/.config/sparrow"
# The user units run the stable names: sparrowd for the daemon, sparrow-ship-files for the shipper.
# The revision-qualified copies stay beside them for the way back.
[ ! -f "$libexec/sparrowd" ] || cp -p "$libexec/sparrowd" "$libexec/sparrowd.before-$full"
install -m 0755 "$daemon" "$libexec/$(basename "$daemon")"
install -m 0755 "$daemon" "$libexec/sparrowd"
install -m 0755 "$cli" "$libexec/$(basename "$cli")"
install -m 0755 "$shipper" "$libexec/$(basename "$shipper")"
install -m 0755 "$shipper" "$libexec/sparrow-ship-files"
ln -sfn "$libexec/$(basename "$cli")" "$HOME/.local/bin/sparrow"

# The configuration: a new store and its segment route. The previous file is kept for the way back.
cfg="$HOME/.config/sparrow/server.toml"
[ ! -f "$cfg" ] || cp -p "$cfg" "$cfg.before-$full"
install -d -m 0700 "$store" "$store/segments"
cat >"$cfg.candidate" <<CONF
socket_path = "$store/rpc.sock"
data_dir = "$store"
segment_store_path = "$store/segments"
instance_role = "production"
archive_dir = "$archive"
CONF
mv -f "$cfg.candidate" "$cfg"

# Start the daemon alone, then check the identity it reports.
systemctl --user start sparrow.service
"$HOME/.local/bin/sparrow" "$store/rpc.sock" status
# The shipper's own check comes before its timer is enabled: it refuses a configuration that loads
# under the Python shipper's roots or names a missing directory.
"$libexec/sparrow-ship-files" --check "$HOME/.config/sparrow/ship-files.toml"
systemctl --user enable --now sparrow-ship-files.timer
echo "daemon started at $full on $store; the file and journal shipper timer is enabled"
