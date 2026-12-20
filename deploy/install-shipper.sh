#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Installs deploy/libexec/sparrow-ship for the account that runs the user timer
# sparrow-ship.timer. Refuses a dirty tree, then dry-reads the installed
# configuration with the tracked loader before any file is replaced.
set -eu

root=$(git rev-parse --show-toplevel)
if [ -n "$(git -C "$root" status --porcelain)" ]; then
	echo "error: the working tree is dirty; commit first, so the installed revision is the one named" >&2
	exit 1
fi

rev=$(git -C "$root" rev-parse --short=12 HEAD)
dest="$HOME/.local/libexec/sparrow"
cfg="$HOME/.config/sparrow/ship.toml"
src="$root/deploy/libexec/sparrow-ship"

if [ ! -f "$cfg" ]; then
	echo "error: $cfg is missing; create it from deploy/config/ship.toml.example" >&2
	exit 1
fi

# Dry read: the tracked loader must accept the installed configuration. Nothing
# below runs unless it does.
if ! python3 -I -B -c '
import importlib.machinery, importlib.util, sys
loader = importlib.machinery.SourceFileLoader("sparrow_ship", sys.argv[1])
spec = importlib.util.spec_from_loader("sparrow_ship", loader)
module = importlib.util.module_from_spec(spec)
loader.exec_module(module)
module.load_config(sys.argv[2])
print("configuration loads:", sys.argv[2])
' "$src" "$cfg"; then
	echo "error: $cfg does not load under the tracked sparrow-ship at $rev; nothing was installed" >&2
	exit 1
fi

mkdir -p "$dest"
if [ -f "$dest/sparrow-ship" ] && [ ! -e "$dest/sparrow-ship.pre-$rev" ]; then
	cp -p "$dest/sparrow-ship" "$dest/sparrow-ship.pre-$rev"
fi
install -m 0755 "$src" "$dest/sparrow-ship"
echo "installed $dest/sparrow-ship at $rev"
