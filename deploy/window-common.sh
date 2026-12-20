# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Shared by deploy/window-start.sh and deploy/window-revert.sh. Sourced, not run.
# SYSTEMCTL, FINDMNT and SPARROW_WINDOW_BIN are overridable so deploy/tests/window-rehearsal.sh can
# run every step against stubs and a scratch HOME. SPARROW_WINDOW_REHEARSAL=1 skips the git checks.

SYSTEMCTL=${SYSTEMCTL:-systemctl}
FINDMNT=${FINDMNT:-findmnt}

window_root() {
	git rev-parse --show-toplevel
}

# window_schema ROOT prints the schema number the candidates are named with.
window_schema() {
	sed -n 's/^pub const SCHEMA_VERSION: u32 = \([0-9]*\);/\1/p' "$1/crates/sparrow-client/src/lib.rs"
}

# window_require_clean ROOT refuses a tree with uncommitted changes, unless rehearsing.
window_require_clean() {
	[ "${SPARROW_WINDOW_REHEARSAL:-0}" = 1 ] && return 0
	[ -z "$(git -C "$1" status --porcelain)" ] || { echo "error: the working tree is dirty" >&2; exit 1; }
}

# window_generate_server OUT STORE ARCHIVE: the live configuration with the new store and archive,
# and without its development consume watches. Everything else is kept as the live file has it.
window_generate_server() {
	python3 -I -B - "$HOME/.config/sparrow/server.toml" "$1" "$2" "$3" <<'PY'
import re, sys
src, out, store, archive = sys.argv[1:5]
text = open(src, encoding="utf-8").read()
# Split the top-level keys from the tables that follow them.
first_table = re.search(r'(?m)^\[', text)
head, tables = (text[:first_table.start()], text[first_table.start():]) if first_table else (text, "")
# Drop every [[consume]] table: the new store starts with no watches.
tables = re.sub(r'(?ms)^\[\[consume\]\].*?(?=^\[|\Z)', '', tables)
def set_key(block, key, value):
    line = f'{key} = "{value}"'
    if re.search(rf'(?m)^{key} = ', block):
        return re.sub(rf'(?m)^{key} = .*$', line, block, count=1)
    return block.rstrip("\n") + "\n" + line + "\n"
head = set_key(head, "socket_path", f"{store}/rpc.sock")
head = set_key(head, "data_dir", store)
head = set_key(head, "segment_store_path", f"{store}/segments")
if re.search(r'(?m)^\[archive\]', tables):
    sections = re.split(r'(?m)^(?=\[)', tables)
    sections = [set_key(sec, "dir", archive) if sec.startswith("[archive]") else sec for sec in sections]
    tables = "".join(sections)
else:
    tables = tables.rstrip("\n") + f'\n\n[archive]\ndir = "{archive}"\n'
open(out, "w", encoding="utf-8").write(head + tables)
PY
}

# window_generate_ship OUT STORE EXAMPLE: the file shipper's configuration from the shipped example,
# with the new store's socket and the Python shipper's intake roots as reserved_roots.
window_generate_ship() {
	python3 -I -B - "$HOME/.config/sparrow/ship.toml" "$3" "$1" "$2" "$HOME" <<'PY'
import re, sys, tomllib, os
py_cfg, example, out, store, home = sys.argv[1:6]
reserved = []
if os.path.exists(py_cfg):
    with open(py_cfg, 'rb') as handle:
        root = tomllib.load(handle).get('intake_root')
    if root:
        reserved.append(root)
text = open(example, encoding='utf-8').read()
text = re.sub(r'(?m)^socket = .*$', f'socket = "{store}/rpc.sock"', text)
text = re.sub(r'(?m)^state_dir = .*$', f'state_dir = "{home}/.local/state/sparrow/ship-files"', text)
text = re.sub(r'(?m)^reserved_roots = .*$', 'reserved_roots = [' + ', '.join(f'"{r}"' for r in reserved) + ']', text)
open(out, 'w', encoding='utf-8').write(text)
PY
}
