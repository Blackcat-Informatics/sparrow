#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Checks deploy/libexec/katamari-journal-spool and its user unit against a fixture journal. journalctl
# is replaced by a test double that records its arguments and prints the fixture, so the checks cover
# the program's records, ten-minute files and cursor file, not journalctl's selection.
#
# The two katamari-stored-*.jsonl files in katamari-journal-spool/ are the recorded output for the
# fixture; the program must still produce them byte for byte, with the event, vault and vault_name
# fields the shipper's consumers read. Prints PASS, or names the failed check and exits 1.
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
script=$here/../libexec/katamari-journal-spool
unit_file=$here/../systemd/user/katamari-journal-spool.service
fixtures=$here/katamari-journal-spool
work=$(mktemp -d "${TMPDIR:-/tmp}/katamari-journal-spool-test.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/bin"
cat > "$work/bin/journalctl" <<'DOUBLE'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$JOURNAL_ARGS_LOG"
cat -- "$JOURNAL_FIXTURE"
DOUBLE
chmod +x "$work/bin/journalctl"
export PATH=$work/bin:$PATH JOURNAL_FIXTURE=$fixtures/journal.jsonl JOURNAL_ARGS_LOG=$work/journalctl.args

fail() { printf 'katamari-journal-spool: FAIL: %s\n' "$*" >&2; exit 1; }

# The unit runs the installed program on katamari-stored.service and spools under the state
# directory, which its ExecStartPre creates. It removes no file.
exec_line=$(sed -n 's/^ExecStart=//p' "$unit_file")
read -r -a argv <<< "$exec_line"
[[ ${#argv[@]} -eq 4 ]] || fail "the unit's ExecStart does not have the program and three arguments"
[[ ${argv[0]} == %h/.local/libexec/sparrow/katamari-journal-spool ]] || fail "the unit does not run the installed katamari-journal-spool"
[[ ${argv[1]} == katamari-stored.service ]] || fail "the unit does not spool katamari-stored.service"
pre=$(sed -n 's/^ExecStartPre=//p' "$unit_file")
[[ $pre == "/usr/bin/mkdir -p -m 0700 ${argv[2]}" ]] \
    || fail "the unit's ExecStartPre does not create the spool directory the program writes"
grep -Eq '(^|[[:space:]])(find|-delete|-mtime)([[:space:]]|$)' "$unit_file" \
    && fail "the unit removes files; no prune is carried by this change"

# The spool and the cursor are in the account's state root, outside its home directory.
[[ ${argv[2]} == /var/lib/sparrow-user/%u/* && ${argv[3]} == /var/lib/sparrow-user/%u/* ]] || fail "the unit keeps state outside /var/lib/sparrow-user"

# Render ExecStart as systemd does, with the state root in the scratch directory, and run the program.
home=$work/home state=$work/state
rendered=${exec_line//%h/$home}; rendered=${rendered//'/var/lib/sparrow-user/%u'/$state}
read -r -a argv <<< "$rendered"
bash "$script" "${argv[1]}" "${argv[2]}" "${argv[3]}"
spool=$state/katamari-journal
[[ $(stat -c %a -- "$spool") == 700 ]] || fail "the spool directory is not private (0700)"
for expected in "$fixtures"/katamari-stored-*.jsonl; do
    cmp -s -- "$expected" "$spool/${expected##*/}" || fail "${expected##*/} differs from the recorded output"
done
[[ $(find "$spool" -type f | wc -l) -eq 2 ]] || fail "the program wrote files other than the two recorded buckets"

# journalctl reads the katamari namespace for the unit, with its own cursor file beside the given one.
call=$(cat -- "$JOURNAL_ARGS_LOG")
[[ $call == *"--namespace=katamari "* ]] || fail "journalctl did not read the katamari namespace: $call"
[[ $call == *"--unit=katamari-stored.service "* ]] || fail "journalctl did not select the unit: $call"
[[ $call == *"--cursor-file=$state/katamari-journal-ns.cursor "* ]] \
    || fail "journalctl did not use the namespace cursor file katamari-journal-ns.cursor: $call"

printf 'PASS\n'
