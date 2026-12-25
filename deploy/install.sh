#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Install everything Sparrow's units need onto this host, idempotently, and print what changed:
# the user and group, the store and intake layout and its ACLs, /etc/sparrow (templates only where a file
# is absent; never a secret), the units, the AppArmor profile (loaded), the helper scripts, the
# kept images from ./bin, the lexicon bundle and these documents. Then daemon-reload and enable.
# It never starts, stops or restarts a unit: start.sh and restart.sh do that.
#
# Run as root. With SPARROW_DESTDIR=DIR it stages every file under DIR instead and skips each
# step that changes the running host (users, ownership, ACLs, AppArmor, systemd), printing it.
set -euo pipefail
umask 022

if (($# == 1)) && [[ $1 == -h || $1 == --help ]]; then
    cat <<'USAGE'
Usage: deploy/install.sh [--rev REV] [--no-enable] [--archive DIR] --producer-account NAME|none

Install units, the AppArmor profile, configuration templates, helpers and the image pair for REV
(default: the newest in ./bin). --no-enable leaves unit enablement as it is. --archive DIR names the
archive directory: it is written into a new configuration, and the unit drop-in and the AppArmor
local rules grant it. The archive directory must be absolute and inside the mounted share.
--producer-account NAME gives that account read and write access to the ingest socket (the consoles it
runs deliver through it); `none` grants no account access.
Set SPARROW_DESTDIR=DIR to stage the files under DIR without touching the host.
USAGE
    exit 0
fi

DEST=${SPARROW_DESTDIR:-}
PREFIX=${SPARROW_PREFIX:-/usr/local}
if [[ -n $DEST ]]; then
    [[ $DEST == /* ]] || { printf 'install.sh: SPARROW_DESTDIR must be absolute\n' >&2; exit 2; }
    [[ $PREFIX != "$DEST"* ]] || { printf 'install.sh: SPARROW_PREFIX is the installed prefix (default /usr/local); it must not include SPARROW_DESTDIR\n' >&2; exit 2; }
    export SPARROW_PREFIX=$DEST$PREFIX
fi
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"

REV='' ENABLE=1 ARCHIVE='' PRODUCER=''
while (($#)); do
    case $1 in
        --rev) REV=${2:?--rev needs a revision}; shift 2 ;;
        --no-enable) ENABLE=0; shift ;;
        --archive) ARCHIVE=${2:?--archive needs a directory}; shift 2 ;;
        --producer-account) PRODUCER=${2:?--producer-account needs an account name or none}; shift 2 ;;
        *) die "unknown argument $1 (see --help)" ;;
    esac
done
if [[ -z $DEST && $EUID -ne 0 ]]; then
    die "run as root (sudo deploy/install.sh), or set SPARROW_DESTDIR to stage into a directory"
fi

# Preconditions, all read-only, before anything changes. A refusal here leaves the host as it was. The
# checks of the ingest directory and its running socket (2b) refuse later, after their rule is applied. A
# substitution is captured before use, because a die inside <(...) or inside a command's arguments
# would end only a subshell.
problems=()
if [[ -z $PRODUCER ]]; then
    die "--producer-account is required: name the account whose consoles deliver through the ingest socket, or pass none"
fi
if [[ $PRODUCER != none ]]; then
    [[ $PRODUCER =~ ^[a-z_][a-z0-9_-]{0,31}$ ]] ||
        problems+=("--producer-account $PRODUCER is not a valid account name")
    if [[ -z $DEST ]] && ! getent passwd -- "$PRODUCER" >/dev/null; then
        problems+=("--producer-account $PRODUCER is not an account on this host")
    fi
fi
if [[ -n $ARCHIVE ]]; then
    [[ $ARCHIVE == /* && $ARCHIVE != *..* && $ARCHIVE != */ && ${#ARCHIVE} -le 2048 ]] ||
        problems+=("--archive $ARCHIVE must be an absolute path without '..' or a trailing slash")
    if [[ -z $DEST && -f /etc/sparrow/server.toml ]] &&
        ! grep -qxF -- "dir = \"$ARCHIVE\"" /etc/sparrow/server.toml; then
        problems+=("/etc/sparrow/server.toml does not name [archive] dir = \"$ARCHIVE\"; edit it or pass its directory")
    fi
fi
if [[ -n ${SPARROW_LAYOUT_EXPECT:-} && -z $DEST ]]; then
    die "SPARROW_LAYOUT_EXPECT names a test instance's layout and needs SPARROW_DESTDIR; it never applies to a host install"
fi
if ! layout_check=$(SPARROW_LAYOUT_EXPECT=${SPARROW_LAYOUT_EXPECT:-} python3 -I - "$DEST/etc/sparrow" "$DEPLOY_DIR/config" <<'PY'
from pathlib import Path
import os
import sys
import tomllib

installed, examples = map(Path, sys.argv[1:])
# A staged test instance names its own expected server.toml (data_dir, socket_path) under its
# isolated root. Without it, the stock example is the expected layout, as for a host install.
expect = os.environ.get("SPARROW_LAYOUT_EXPECT", "")
layouts = {
    "server.toml": ("data_dir", "socket_path"),
}
problems = []
try:
    for name, keys in layouts.items():
        path = installed / name
        if not path.exists():
            continue
        config = tomllib.loads(path.read_text())
        if expect and name == "server.toml":
            example = tomllib.loads(Path(expect).read_text())
        else:
            example = tomllib.loads((examples / (name + ".example")).read_text())
        expected = {key: example[key] for key in keys}
        # The unit and the profile grant the store directory, so only the example's segment store.
        if name == "server.toml" and "segment_store_path" in config and "segment_store_path" in example:
            expected["segment_store_path"] = example["segment_store_path"]
        for key, value in expected.items():
            actual = config.get(key)
            if not isinstance(actual, str) or Path(actual) != Path(value):
                problems.append(f"{path} sets a different layout for {key}")
except (OSError, ValueError, KeyError) as error:
    problems.append(f"cannot verify the installed layout: {error}")
if problems:
    print("\n  ".join(problems))
    print('  Follow deploy/README.md, "Moving a store", before installing the stock units and profile.')
    sys.exit(1)
PY
); then
    problems+=("${layout_check:-could not verify the installed layout with Python 3.11 or newer}")
fi
if [[ -z $DEST && -e /etc/apparmor.d/sparrow ]] &&
    ! cmp -s -- "$DEPLOY_DIR/apparmor/sparrow" /etc/apparmor.d/sparrow; then
    if ! state=$(systemctl show -p ActiveState --value sparrow.service) ||
        [[ $state != inactive && $state != failed ]]; then
        problems+=("stop sparrow.service through its drain before replacing its AppArmor profile")
    fi
fi
# systemd-tmpfiles refuses a path whose parent belongs to an unprivileged account other than the
# child's owner ("unsafe path transition"), so the parent of the store and intake must be root's.
if [[ -z $DEST && -d $(dirname -- "$STORE_DIR") ]]; then
    parent=$(dirname -- "$STORE_DIR")
    parent_owner=$(stat -c '%u' -- "$parent")
    [[ $parent_owner == 0 ]] ||
        problems+=("$parent is owned by uid $parent_owner; systemd-tmpfiles refuses the store and intake beneath it as an unsafe path transition. Make it root:sparrow 0750 and give another account its access by ACL (deploy/README.md, \"Layout\")")
fi
images=$(select_images "$REV") || exit 1
read -r daemon cli <<<"$images"
verify_image "$daemon" 'usage: sparrowd --config'
verify_image "$cli" 'usage: sparrow'
for image in "$daemon" "$cli"; do
    target=$LIBEXEC/${image##*/}
    [[ ! -e $target ]] || cmp -s -- "$image" "$target" \
        || problems+=("$target exists and differs from $image; an installed image is never overwritten")
done
bundles=()
for bundle in "$SPARROW_BIN"/lexicons-*; do
    if [[ -d $bundle ]]; then bundles+=("$bundle"); fi
done
((${#bundles[@]})) || problems+=("no lexicon bundle in $SPARROW_BIN; run make install-bin")
for bundle in "${bundles[@]}"; do
    target=$DEST$PREFIX/share/sparrow/${bundle##*/}
    [[ ! -d $target ]] || diff -r -q -- "$bundle" "$target" >/dev/null \
        || problems+=("$target differs from $bundle; an installed lexicon bundle is never replaced")
done
secret=$DEST/etc/sparrow/tcp.secret
if [[ -z $DEST && -f $secret ]]; then
    mode=$(stat -c '%U:%a' -- "$secret")
    [[ $mode == root:600 ]] || problems+=("$secret must be root-owned mode 0600, not $mode")
fi
if [[ -n $DEST ]]; then
    note "staging: the host preconditions are not checked"
fi
if ((${#problems[@]})); then
    printf 'install.sh: refused; nothing was changed:\n' >&2
    printf '  %s\n' "${problems[@]}" >&2
    exit 1
fi

UNITS_CHANGED=0
PROFILE_CHANGED=0
trap report_partial EXIT

# Install SOURCE as TARGET with MODE and OWNER unless it is already identical.
put() {
    local source=$1 target=$DEST$2 mode=$3 owner=${4:-root:root}
    if [[ -f $target ]] && cmp -s -- "$source" "$target"; then
        return 1
    fi
    if [[ -n $DEST ]]; then
        install -D -m "$mode" -- "$source" "$target"
    else
        install -D -m "$mode" -o "${owner%:*}" -g "${owner#*:}" -- "$source" "$target"
    fi
    CHANGED+=("$2")
}

# Install a template as TARGET only when TARGET is absent: an operator's file is never replaced.
template() {
    local source=$1 target=$DEST$2
    if [[ -e $target ]]; then
        note "kept existing $2"
        return
    fi
    put "$source" "$2" 0640 root:sparrow || true
    note "created $2 from ${source#"$REPO_DIR"/}; edit it before the first start"
}

# 1. The sparrow user and group, and the group's members.
if put "$DEPLOY_DIR/config/sysusers-sparrow.conf" /etc/sysusers.d/sparrow.conf 0644; then :; fi
host systemd-sysusers sparrow.conf

# 2. The store and intake, their modes and ACLs (re-asserted at every boot by systemd-tmpfiles).
if put "$DEPLOY_DIR/config/tmpfiles-sparrow.conf" /etc/tmpfiles.d/sparrow.conf 0644; then :; fi
host systemd-tmpfiles --create sparrow.conf
# Copy-on-write off for the store (lib.sh, switch_off_copy_on_write).
switch_off_copy_on_write "$STORE_DIR"

# 2b. The ingest socket directory. The shipped entry is the template; for an account it also grants the
# account read and write access to every socket the daemon binds (lib.sh, ingest_acl_entry).
ingest_entry=$(mktemp)
cp -- "$REPO_DIR/packaging/tmpfiles/sparrow-ingest.conf" "$ingest_entry"
if [[ $PRODUCER != none ]]; then
    ingest_acl_entry "$PRODUCER" /run/sparrow-ingest >>"$ingest_entry"
fi
if put "$ingest_entry" /etc/tmpfiles.d/sparrow-ingest.conf 0644; then :; fi
rm -f -- "$ingest_entry"
host systemd-tmpfiles --create sparrow-ingest.conf
if [[ -z $DEST && $PRODUCER != none ]]; then
    grep -qxF "default:user:$PRODUCER:rw-" <<<"$(getfacl -p /run/sparrow-ingest 2>/dev/null)" ||
        die "the ingest socket directory lacks the default ACL for $PRODUCER after systemd-tmpfiles; check /etc/tmpfiles.d/sparrow-ingest.conf"
    # The default ACL reaches a socket only when the daemon binds it, so a running socket is read itself.
    ingest_socket=/run/sparrow-ingest/ingest.sock
    if [[ -S $ingest_socket ]] && ! ingest_socket_grants "$PRODUCER" "$ingest_socket"; then
        die "the running socket $ingest_socket has no write entry in force for $PRODUCER; run: setfacl -m u:$PRODUCER:rw-,m::rw- $ingest_socket, then run install.sh again"
    fi
fi

# 3. /etc/sparrow: configuration templates, watch definitions, and the secret's location.
if [[ -n $DEST ]]; then
    install -d -m 0750 -- "$DEST/etc/sparrow" "$DEST/etc/sparrow/watches"
else
    install -d -m 0750 -o root -g sparrow -- /etc/sparrow /etc/sparrow/watches
fi
server_template=$DEPLOY_DIR/config/server.toml.example
if [[ -n $ARCHIVE ]]; then
    server_template=$(mktemp)
    sed "s|^dir = \"/mnt/archive/sparrow-archive\"\$|dir = \"$ARCHIVE\"|" "$DEPLOY_DIR/config/server.toml.example" >"$server_template"
fi
template "$server_template" /etc/sparrow/server.toml
[[ $server_template == "$DEPLOY_DIR"/* ]] || rm -f -- "$server_template"
if ! grep -q '^segment_store_path' "$DEST/etc/sparrow/server.toml"; then
    note "/etc/sparrow/server.toml sets no segment_store_path, so intake goes to the database; add segment_store_path = \"$STORE_DIR/segments\" to take intake on the segment route"
fi
if grep -q '^rpc_tcp_address' "$DEST/etc/sparrow/server.toml" && [[ ! -f $secret ]]; then
    note "MISSING $secret: the public listener needs it (README.md, step 4); the unit will not start without it"
fi

# 4. Units.
for unit in "$DEPLOY_DIR"/systemd/*.service; do
    if put "$unit" "/etc/systemd/system/${unit##*/}" 0644; then UNITS_CHANGED=1; fi
done
# The host's archive directory: a unit drop-in that mounts it writable and waits for its mount.
if [[ -n $ARCHIVE ]]; then
    dropin=$(mktemp)
    printf '[Unit]\nRequiresMountsFor=%s\n\n[Service]\nReadWritePaths=-%s\n' "$ARCHIVE" "$ARCHIVE" >"$dropin"
    if put "$dropin" /etc/systemd/system/sparrow.service.d/archive.conf 0644; then UNITS_CHANGED=1; fi
    rm -f -- "$dropin"
fi

# 5. The AppArmor profile, in enforce mode, loaded now and at boot by apparmor.service. Its host-local
# include carries the archive directory and each of its parents for a stat; it is written only with --archive.
if [[ -n $ARCHIVE ]]; then
    rules=$(mktemp)
    prefix=''
    IFS=/ read -ra parts <<<"${ARCHIVE#/}"
    for part in "${parts[@]}"; do
        prefix+="/$part"
        [[ $prefix == "$ARCHIVE" ]] || printf '  %s/ r,\n' "$prefix" >>"$rules"
    done
    printf '  %s/ rw,\n  %s/** rwk,\n' "$ARCHIVE" "$ARCHIVE" >>"$rules"
    if put "$rules" /etc/apparmor.d/local/sparrow 0644; then PROFILE_CHANGED=1; fi
    rm -f -- "$rules"
fi
if put "$DEPLOY_DIR/apparmor/sparrow" /etc/apparmor.d/sparrow 0644; then PROFILE_CHANGED=1; fi
if [[ -z $DEST ]] && ! grep -qx 'sparrow (enforce)' /sys/kernel/security/apparmor/profiles; then
    PROFILE_CHANGED=1
fi
if ((PROFILE_CHANGED)); then
    host apparmor_parser -r -W /etc/apparmor.d/sparrow
fi

# 6. The image pair, under its own names; the stable links only when none exist yet.
for image in "$daemon" "$cli"; do
    [[ -e $LIBEXEC/${image##*/} ]] || CHANGED+=("$PREFIX/libexec/sparrow/${image##*/}")
done
daemon=$(install_image "$daemon")
cli=$(install_image "$cli")
verify_image "$daemon" 'usage: sparrowd --config'
verify_image "$cli" 'usage: sparrow'
if [[ -L $LIBEXEC/sparrowd ]]; then
    note "kept image links (sparrowd -> $(readlink -- "$LIBEXEC/sparrowd")); start.sh or restart.sh switches images"
else
    select_current "$daemon" "$cli"
    CHANGED+=("image links -> ${daemon##*/}")
fi

# 7. The lexicon bundle for the PurRDF revision the images were built against.
for bundle in "${bundles[@]}"; do
    target=$DEST$PREFIX/share/sparrow/${bundle##*/}
    [[ ! -d $target ]] || continue
    install -d -m 0755 -- "$(dirname -- "$target")"
    staging=$(mktemp -d "$(dirname -- "$target")/.lexicons.XXXXXX")
    cp -a --reflink=auto -- "$bundle/." "$staging/"
    # cp -a keeps the builder's ownership; installed files are root's (README.md, "Layout").
    [[ -n $DEST ]] || chown -R root:root -- "$staging"
    diff -r -q -- "$bundle" "$staging" >/dev/null || die "copy of $bundle does not match"
    chmod -R a+rX,go-w -- "$staging"
    mv -T -n -- "$staging" "$target"
    CHANGED+=("$PREFIX/share/sparrow/${bundle##*/}")
done

# 8. These documents, for a host without the repository.
for document in "$DEPLOY_DIR"/*.md; do
    if put "$document" "$PREFIX/share/doc/sparrow/deploy/${document#"$DEPLOY_DIR"/}" 0644; then :; fi
done

# 9. systemd.
if ((UNITS_CHANGED)); then
    host systemctl daemon-reload
fi
if ((ENABLE)); then
    host systemctl enable sparrow.service
fi

# The commands under "ran" re-assert state on every run, and their effects are not itemized: on a
# first run sysusers creates the user and group and tmpfiles sets the owners, modes and ACLs that
# README.md, "Layout", lists, re-owning the store and the intake parent. deploy/uninstall.sh undoes them.
report_changes
