#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Installs the Rust log shipper for the account that runs it. The candidate is the image that
# `make install-bin` keeps in ./bin for HEAD, so the installed bytes are the ones the revision names.
# Refuses a dirty tree and a missing candidate, then dry-reads the installed configuration with the
# candidate's own `--check` before any file is replaced. The revision-qualified copy is kept beside
# the stable name, and a previous stable image is kept as sparrow-ship-files.before-REV.
set -eu

root=$(git rev-parse --show-toplevel)
if [ -n "$(git -C "$root" status --porcelain)" ]; then
	echo "error: the working tree is dirty; commit first, so the installed revision is the one named" >&2
	exit 1
fi

rev=$(git -C "$root" rev-parse --short=7 HEAD)
schema=$(sed -n 's/^pub const SCHEMA_VERSION: u32 = \([0-9]*\);/\1/p' "$root/crates/sparrow-client/src/lib.rs")
src="$root/bin/sparrow-ship-files-schema$schema-$rev"
dest="$HOME/.local/libexec/sparrow"
cfg="$HOME/.config/sparrow/ship-files.toml"

if [ ! -x "$src" ]; then
	echo "error: $src is missing; run make install-bin for HEAD first" >&2
	exit 1
fi
if [ ! -f "$cfg" ]; then
	echo "error: $cfg is missing; create it from deploy/config/ship-files.toml.example" >&2
	exit 1
fi

# The candidate checks the configuration itself and exits non-zero when it does not load.
if ! "$src" --check "$cfg"; then
	echo "error: $cfg does not load under the candidate at $rev; nothing was installed" >&2
	exit 1
fi

mkdir -p "$dest"
if [ -f "$dest/sparrow-ship-files" ]; then
	cp -p "$dest/sparrow-ship-files" "$dest/sparrow-ship-files.before-$rev"
	back="mv -f $dest/sparrow-ship-files.before-$rev $dest/sparrow-ship-files"
else
	back="rm -f $dest/sparrow-ship-files"
fi
install -m 0755 "$src" "$dest/$(basename "$src")"
install -m 0755 "$src" "$dest/sparrow-ship-files"
echo "installed $dest/sparrow-ship-files at $rev (schema $schema); the way back is: $back"
