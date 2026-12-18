#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Undo what deploy/install.sh changed on the host, so an account's user unit can serve the store
# again (deploy/README.md, "User-unit hosts"): disable the system units and remove them, unload and
# remove the AppArmor profile, remove the tmpfiles entry that re-owns /var/lib/sparrow at every boot
# and the CLI link, run daemon-reload, and give /var/lib/sparrow, /var/lib/sparrow/store and
# /var/lib/sparrow/intake to the account named by --account, mode 0700 and without ACLs.
#
# It leaves in place, and says so: /etc/sparrow (configuration and the secret's copy), the sparrow
# and sparrow-ship users, the sparrow group and their sysusers entry, the installed images, helpers,
# lexicons and documents, /var/lib/sparrow/ship. It never starts or stops a unit: stop them first.
#
# Run as root. With SPARROW_DESTDIR=DIR it removes the staged files under DIR instead and prints
# each step that would change the running host (systemd, AppArmor, ownership, ACLs).
set -euo pipefail
umask 022

if (($# == 1)) && [[ $1 == -h || $1 == --help ]]; then
    cat <<'USAGE'
Usage: deploy/uninstall.sh --account ACCOUNT

Remove the system units, the AppArmor profile, the tmpfiles entry and the CLI link that
install.sh installed, and give /var/lib/sparrow, its store and its intake tree to ACCOUNT, the
account that runs the user unit. Stop the units first.
Set SPARROW_DESTDIR=DIR to remove the files staged under DIR without touching the host.
USAGE
    exit 0
fi
account=''
if (($# == 2)) && [[ $1 == --account && -n $2 ]]; then
    account=$2
else
    printf 'uninstall.sh: takes --account ACCOUNT and nothing else (see --help)\n' >&2
    exit 2
fi

DEST=${SPARROW_DESTDIR:-}
PREFIX=${SPARROW_PREFIX:-/usr/local}
if [[ -n $DEST ]]; then
    [[ $DEST == /* ]] || { printf 'uninstall.sh: SPARROW_DESTDIR must be absolute\n' >&2; exit 2; }
    [[ $PREFIX != "$DEST"* ]] || { printf 'uninstall.sh: SPARROW_PREFIX is the installed prefix (default /usr/local); it must not include SPARROW_DESTDIR\n' >&2; exit 2; }
    export SPARROW_PREFIX=$DEST$PREFIX
fi
# shellcheck source-path=SCRIPTDIR source=lib.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/lib.sh"
if [[ -z $DEST && $EUID -ne 0 ]]; then
    die "run as root (sudo deploy/uninstall.sh), or set SPARROW_DESTDIR to remove a staged install"
fi

# Preconditions, all read-only, before anything changes.
problems=()
getent passwd "$account" >/dev/null || problems+=("no account $account to give /var/lib/sparrow to")
if [[ $account == root ]] || [[ $(id -u -- "$account" 2>/dev/null || echo none) == 0 ]]; then
    problems+=("account $account is root; give /var/lib/sparrow to the account that runs the user unit")
fi
units=()
for unit in "$DEPLOY_DIR"/systemd/*.service "$DEPLOY_DIR"/systemd/*.timer; do
    units+=("${unit##*/}")
done
profile_loaded=0
if [[ -n $DEST ]]; then
    note "staging: the units' states and the loaded profile are not checked"
else
    for unit in "${units[@]}"; do
        state=$(systemctl is-active "$unit" || true)
        case $state in
            active | activating | deactivating | reloading | refreshing)
                problems+=("$unit is $state; stop it first (deploy/stop.sh for sparrow.service, systemctl stop for the timers and their services)") ;;
        esac
    done
    # The account's own user units hold the store and intake as well; a unit that is up would
    # keep using them after the hand-back.
    # Only an explicit inactive or failed answer passes; an empty answer means the manager was not
    # reached, and that refuses too.
    for unit in katamari-journal-spool.service sparrow-ship.timer sparrow.service; do
        answer=$(user_unit_answer "$account" "$unit")
        unit_answer_is_down "$answer" \
            || problems+=("cannot confirm that $account's user unit $unit is stopped (answer: '${answer:-none}'); stop it and make the account's user manager reachable")
    done
    profiles=$(cat /sys/kernel/security/apparmor/profiles) || exit 1
    if grep -q '^sparrow (' <<<"$profiles"; then profile_loaded=1; fi
    if ((profile_loaded)) && [[ ! -f /etc/apparmor.d/sparrow ]]; then
        problems+=("the sparrow AppArmor profile is loaded but /etc/apparmor.d/sparrow is gone; unload it by hand")
    fi
fi
if ((${#problems[@]})); then
    printf 'uninstall.sh: refused; nothing was changed:\n' >&2
    printf '  %s\n' "${problems[@]}" >&2
    exit 1
fi
trap report_partial EXIT

# Remove a file install.sh installed, if present.
remove() {
    [[ -e $DEST$1 || -L $DEST$1 ]] || return 0
    rm -f -- "$DEST$1"
    CHANGED+=("removed $1")
}

# 1. Disable the units that are installed, then remove every unit file.
enabled=()
for unit in sparrow.service sparrow-ship.timer; do
    if [[ -e $DEST/etc/systemd/system/$unit ]]; then enabled+=("$unit"); fi
done
((${#enabled[@]} == 0)) || host systemctl disable "${enabled[@]}"
units_removed=0
for unit in "${units[@]}"; do
    if [[ -e $DEST/etc/systemd/system/$unit ]]; then units_removed=1; fi
    remove "/etc/systemd/system/$unit"
done

# 2. The AppArmor profile: unloaded from the kernel, then removed (apparmor.service would load it
# again at boot).
if ((profile_loaded)); then
    host apparmor_parser -R /etc/apparmor.d/sparrow
fi
remove /etc/apparmor.d/sparrow

# 3. The tmpfiles entry, which would re-own /var/lib/sparrow to sparrow at the next boot.
remove /etc/tmpfiles.d/sparrow.conf
# The ingest socket directory's entry, which would recreate the producer grant at the next boot.
remove /etc/tmpfiles.d/sparrow-ingest.conf

# 4. The CLI link, which would shadow the account's own CLI on PATH. The images it names stay.
# A staged install writes the link relative to the prefix (lib.sh, select_current).
if [[ -L $CLI_LINK ]] && cli_target=$(readlink -- "$CLI_LINK") &&
    [[ $cli_target == "$LIBEXEC/sparrow" || $cli_target == ../libexec/sparrow/sparrow ]]; then
    remove "$PREFIX/bin/sparrow"
fi

# 5. systemd forgets the removed units.
if ((units_removed)); then
    host systemctl daemon-reload
fi

# 6. /var/lib/sparrow to the account: owner ACCOUNT, group root, mode 0700, no ACL; the store and
# the intake tree the account's, directories 0700, without ACLs.
if [[ -n $DEST || -d /var/lib/sparrow ]]; then
    host chown "$account:root" /var/lib/sparrow
    host chmod 0700 /var/lib/sparrow
    host setfacl -b /var/lib/sparrow
    for tree in /var/lib/sparrow/store /var/lib/sparrow/intake; do
        if [[ -n $DEST || -d $tree ]]; then
            host chown -R "$account:$account" "$tree"
            host setfacl -R -b "$tree"
            host find "$tree" -type d -exec chmod 0700 '{}' +
        fi
    done
else
    note "no /var/lib/sparrow; nothing to give back"
fi

report_changes
note "kept: /etc/sparrow, the sparrow and sparrow-ship users and the sparrow group \
(/etc/sysusers.d/sparrow.conf), the images, helpers, lexicons and documents under $PREFIX, \
/var/lib/sparrow/ship"
