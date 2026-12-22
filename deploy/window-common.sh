# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Shared by deploy/window-start.sh and deploy/window-revert.sh. Sourced, not run.
# SYSTEMCTL, FINDMNT and SPARROW_WINDOW_BIN are overridable so deploy/tests/window-rehearsal.sh can
# run every step against stubs and a scratch HOME. SPARROW_WINDOW_REHEARSAL=1 skips the git checks.

# The same names deploy/lib.sh reads, so the window and the system start agree on every location.
SYSTEMCTL=${SYSTEMCTL:-systemctl}
FINDMNT=${FINDMNT:-findmnt}
SUDO=${SPARROW_WINDOW_SUDO:-sudo}
SPARROW_PREFIX=${SPARROW_PREFIX:-/usr/local}
SPARROW_CONFIG=${SPARROW_CONFIG:-/etc/sparrow/server.toml}
SPARROW_UNIT=${SPARROW_UNIT:-sparrow.service}
# The unit file the window checks for its store grant; the rehearsal points it at a scratch unit.
SPARROW_WINDOW_UNIT_FILE=${SPARROW_WINDOW_UNIT_FILE:-$(git rev-parse --show-toplevel 2>/dev/null)/deploy/systemd/sparrow.service}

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

# window_generate_server OUT STORE ARCHIVE LEXICONS: the installed system-unit configuration. It starts
# from the shipped template deploy/config/server.toml.example, binds the new store and archive, and
# names the installed lexicon artifacts. It adds the ingest-socket endpoint in the group sparrow-ingest,
# which the system unit's account can bind. It carries no development consume watches and no TCP endpoint.
window_generate_server() {
	python3 -I -B - "$(window_root)/deploy/config/server.toml.example" "$1" "$2" "$3" "$4" <<'PY'
import grp, os, sys
template, out, store, archive, lexicons = sys.argv[1:6]

def fail(message):
    sys.exit(f"error: {message}")

try:
    gid = grp.getgrnam("sparrow-ingest").gr_gid
except KeyError:
    fail("group sparrow-ingest does not exist; create it before the window")
cbor = [name for name in os.listdir(lexicons) if name.endswith(".cbor")] if os.path.isdir(lexicons) else []
if len(cbor) != 5:
    fail(f"{lexicons} must hold the five native CBOR lexicons")

text = open(template, encoding="utf-8").read()
# Each placeholder must occur exactly once in the template, or the generated file is wrong.
for old, new, expected in (
    ('"/mnt/xfs-2/sparrow/store-live', f'"{store}', 3),
    ('"/mnt/archive/sparrow-archive"', f'"{archive}"', 1),
    ('"/usr/local/share/sparrow/lexicons-REV/artifacts"', f'"{lexicons}"', 1),
):
    if text.count(old) != expected:
        fail(f"the template no longer carries {expected} of {old}; update window_generate_server")
    text = text.replace(old, new)
# Top-level keys must precede the first table, or TOML would put them under [archive].
ingest = (
    'ingest_socket_path = "/run/sparrow-ingest/ingest.sock"\n'
    f'ingest_socket_gid = {gid}\n'
    'max_ingest_connections = 16\n'
)
open(out, "w", encoding="utf-8").write(ingest + text)
PY
}
