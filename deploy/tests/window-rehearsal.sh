#!/bin/sh
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Rehearses deploy/window-start.sh and deploy/window-revert.sh in a scratch prefix, configuration
# directory and HOME, against stub images, a stub systemctl, a stub findmnt and a stub sudo. Cases:
#   rehearse     --rehearse runs every check, prints PASS, and changes nothing.
#   refused      a store that exists, and a socket path over the Unix limit, each fail a check
#                before any change; the stub sudo is never called.
#   way-back     a recorded window is reverted: the system unit is stopped, the configuration and
#                links are restored, the candidate images are removed, and the development unit
#                is restarted last.
# The live start needs root and runs deploy/start.sh; it is not exercised here. The window run
# exercises it. The stub sudo drops the -o and -g ownership options, which need root.
set -eu

root=$(cd -- "$(dirname -- "$0")/../.." && pwd)
# The window's entry scripts run by path, so they must be executable in the tree. A mode-644 script
# exits 126 when run by path, and only sh can run it; this check catches that before a window.
for entry in deploy/window-start.sh deploy/window-revert.sh; do
	[ -x "$root/$entry" ] || { echo "window-rehearsal: FAIL (mode): $entry is not executable" >&2; exit 1; }
done
rev=$(git -C "$root" rev-parse --short=7 HEAD)
purrdf=$(python3 -I -B -c 'import sys, tomllib
with open(sys.argv[1], "rb") as f:
    print(tomllib.load(f)["supplier"]["purrdf"]["git_revision"])' "$root/registry/compatibility.toml")
schema=$(sed -n 's/^pub const SCHEMA_VERSION: u32 = \([0-9]*\);/\1/p' "$root/crates/sparrow-client/src/lib.rs")

fail() { echo "window-rehearsal: FAIL ($1): $2" >&2; exit 1; }

# scaffold DIR: a scratch prefix, configuration directory, HOME, images, stubs and the lexicons.
scaffold() {
	dir=$1
	mkdir -p "$dir/home" "$dir/prefix/libexec/sparrow" "$dir/prefix/bin" "$dir/etc/sparrow" \
		"$dir/bin/lexicons-$purrdf/artifacts" "$dir/prefix/share/sparrow/lexicons-$purrdf/artifacts" \
		"$dir/home/.local/state/sparrow-window" "$dir/nfs"
	for name in a b c d e; do
		printf x >"$dir/prefix/share/sparrow/lexicons-$purrdf/artifacts/$name.cbor"
		printf x >"$dir/bin/lexicons-$purrdf/artifacts/$name.cbor"
	done
	# An older bundle beside the current one, as ./bin keeps them: the window must pick by revision.
	mkdir -p "$dir/bin/lexicons-older/artifacts"
	for name in a b; do
		printf x >"$dir/bin/lexicons-older/artifacts/$name.cbor"
	done
	for image in "sparrowd-schema$schema-$rev" "sparrow-schema$schema-$rev"; do
		printf '#!/bin/sh\nexit 0\n' >"$dir/bin/$image"
		chmod 0755 "$dir/bin/$image"
	done
	printf '#!/bin/sh\necho "$*" >>"%s/systemctl.log"\ncase "$*" in *is-active*) echo inactive; exit 3 ;; esac\nexit 0\n' "$dir" >"$dir/systemctl"
	# The archive is on NFS; every other path, including the store's parent, is on the state volume.
	printf '#!/bin/sh\ncase "$2" in *nfs*) echo nfs4 ;; *) echo xfs ;; esac\n' >"$dir/findmnt"
	printf 'ReadWritePaths=%s/store %s/intake\n' "$dir" "$dir" >"$dir/sparrow.service"
	# The refusing sudo records the call and fails; it must never run in the refusal and rehearsal cases.
	printf '#!/bin/sh\necho "sudo $*" >>"%s/sudo.log"\nexit 1\n' "$dir" >"$dir/sudo-refuse"
	chmod 0755 "$dir/systemctl" "$dir/findmnt" "$dir/sudo-refuse"
	: >"$dir/systemctl.log"
	: >"$dir/sudo.log"
}

# window_env DIR: the environment the window scripts read.
window_env() {
	export HOME="$1/home" SPARROW_PREFIX="$1/prefix" SPARROW_CONFIG="$1/etc/sparrow/server.toml"
	export SYSTEMCTL="$1/systemctl" FINDMNT="$1/findmnt" SPARROW_WINDOW_BIN="$1/bin"
	export SPARROW_WINDOW_REHEARSAL=1 SPARROW_WINDOW_SUDO="$1/sudo-refuse" SPARROW_WINDOW_UNIT_FILE="$1/sparrow.service"
}

snapshot() { find "$1" -path "$1/sudo*" -prune -o -path "$1/systemctl*" -prune -o -print | sort; }

# Case: rehearsal passes every check and changes nothing.
work=$(mktemp -d)
outputs=$(mktemp -d)
scaffold "$work"
window_env "$work"
cd "$root"
snapshot "$work" >"$outputs/before.txt"
sh deploy/window-start.sh --rev "$rev" --store "$work/store" --archive "$work/nfs/archive" --rehearse >"$outputs/out" 2>&1 ||
	{ cat "$outputs/out" >&2; fail rehearse "the rehearsal did not pass"; }
grep -q '^PASS candidate images' "$outputs/out" || fail rehearse "candidate images check did not pass"
grep -q '^rehearsal: every check passed; no change was made' "$outputs/out" || fail rehearse "no completion line"
if grep -q '^FAIL' "$outputs/out"; then fail rehearse "a check failed on the prepared scratch host"; fi
snapshot "$work" >"$outputs/after.txt"
cmp -s "$outputs/before.txt" "$outputs/after.txt" || fail rehearse "the rehearsal changed the scratch host"
[ ! -s "$work/sudo.log" ] || fail rehearse "the rehearsal ran a privileged step"
if [ -s "$work/systemctl.log" ] && grep -q 'start\|stop\|reset-failed' "$work/systemctl.log"; then
	fail rehearse "the rehearsal changed a unit"
fi
rm -rf "$work" "$outputs"
echo "window-rehearsal: rehearse PASS"

# Case: a store that exists is refused before any change.
work=$(mktemp -d)
scaffold "$work"
window_env "$work"
mkdir -p "$work/store"
cd "$root"
if sh deploy/window-start.sh --rev "$rev" --store "$work/store" --archive "$work/nfs/archive" --rehearse >"$work/out" 2>&1; then
	fail refused "a store that exists was accepted"
fi
grep -q '^FAIL new store' "$work/out" || fail refused "the refusal does not name the store check"
[ ! -s "$work/sudo.log" ] || fail refused "a privileged step ran before the refusal"
rm -rf "$work"
echo "window-rehearsal: refused-store PASS"

# Case: a socket path over the Unix limit is refused before any change.
work=$(mktemp -d)
scaffold "$work"
window_env "$work"
long=$work/$(printf 'x%.0s' $(seq 1 90))
cd "$root"
if sh deploy/window-start.sh --rev "$rev" --store "$long" --archive "$work/nfs/archive" --rehearse >"$work/out" 2>&1; then
	fail refused-socket "a socket path over 107 bytes was accepted"
fi
grep -q '^FAIL socket path' "$work/out" || fail refused-socket "the refusal does not name the socket check"
[ ! -s "$work/sudo.log" ] || fail refused-socket "a privileged step ran before the refusal"
rm -rf "$work"
echo "window-rehearsal: refused-socket PASS"

# Case: a recorded window is reverted to its previous state.
work=$(mktemp -d)
scaffold "$work"
# Stub sudo: runs the command as the operator, dropping the ownership options that need root.
cat >"$work/sudo-run" <<'STUB'
#!/bin/sh
echo "sudo $*" >>"$SUDO_LOG"
filtered=
while [ $# -gt 0 ]; do
	case $1 in
		-o | -g) shift 2 ;;
		*) filtered="$filtered \"$1\""; shift ;;
	esac
done
eval "exec $filtered"
STUB
chmod 0755 "$work/sudo-run"
window_env "$work"
export SPARROW_WINDOW_SUDO="$work/sudo-run" SUDO_LOG="$work/sudo.log"
libexec="$work/prefix/libexec/sparrow"
state="$work/home/.local/state/sparrow-window"
printf 'previous configuration\n' >"$state/server.toml.before-$rev"
printf 'live configuration\n' >"$work/etc/sparrow/server.toml"
printf '#!/bin/sh\necho previous\n' >"$libexec/sparrowd-schema$schema-old"
chmod 0755 "$libexec/sparrowd-schema$schema-old"
ln -s "sparrowd-schema$schema-old" "$libexec/sparrowd"
ln -s "sparrow-schema$schema-old" "$libexec/sparrow"
ln -s "$libexec/sparrow" "$work/prefix/bin/sparrow"
printf 'x' >"$libexec/sparrowd-schema$schema-$rev"
printf 'x' >"$libexec/sparrow-schema$schema-$rev"
cat >"$state/window-$rev.state" <<RECORD
user_unit=yes
config=present
daemon_link=sparrowd-schema$schema-old
daemon_previous=absent
cli_link=sparrow-schema$schema-old
cli_previous=absent
cli_path=$libexec/sparrow
images=absent
RECORD
cd "$root"
sh deploy/window-revert.sh --rev "$rev" >"$work/revert.out" 2>&1 || { cat "$work/revert.out" >&2; fail way-back "the revert failed"; }
grep -q '^live configuration$' "$work/etc/sparrow/server.toml" && fail way-back "the live configuration was not replaced"
[ ! -e "$state/server.toml.before-$rev" ] || fail way-back "the configuration backup was left"
grep -q '^previous configuration$' "$work/etc/sparrow/server.toml" || fail way-back "the previous configuration was not restored"
[ "$(readlink "$libexec/sparrowd")" = "sparrowd-schema$schema-old" ] || fail way-back "the daemon link was not restored"
[ ! -e "$libexec/sparrowd-schema$schema-$rev" ] || fail way-back "the candidate daemon image was left installed"
[ ! -e "$libexec/sparrow-schema$schema-$rev" ] || fail way-back "the candidate CLI image was left installed"
[ ! -e "$state/window-$rev.state" ] || fail way-back "the record was left"
grep -q 'stop sparrow.service' "$work/systemctl.log" || fail way-back "the system unit was not stopped"
tail -1 "$work/systemctl.log" | grep -q -- '--user start sparrow.service' || fail way-back "the development unit was not restarted last"
rm -rf "$work"
echo "window-rehearsal: way-back PASS"
