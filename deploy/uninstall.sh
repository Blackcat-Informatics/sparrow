#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0
#
# Undo what deploy/install.sh changed on the host, so an account's user unit can serve the store
# again (deploy/README.md, "User-unit hosts"): disable the system units and remove them, unload and
# remove the AppArmor profile, remove the tmpfiles entry that re-owns the store and intake at every
# boot and the CLI link, run daemon-reload, and give the store and the intake tree (deploy/lib.sh,
# STORE_DIR and INTAKE_DIR) to the account named by --account, mode 0700 and without ACLs.
#
# It leaves in place, and says so: /etc/sparrow (configuration and the secret's copy), the sparrow
# user, the sparrow and sparrow-query groups and their sysusers entry, the installed images, lexicons
# and documents. It never starts or stops a unit: stop them first.
#
# Run as root. With SPARROW_DESTDIR=DIR it removes the staged files under DIR instead and prints
# each step that would change the running host (systemd, AppArmor, ownership, ACLs).
set -euo pipefail
umask 022

if (($# == 1)) && [[ $1 == -h || $1 == --help ]]; then
    cat <<'USAGE'
Usage: deploy/uninstall.sh --account ACCOUNT

Remove the system units, the AppArmor profile, the tmpfiles entry and the CLI link that
install.sh installed, and give the store /mnt/xfs-2/sparrow/store-live and the intake tree
/mnt/xfs-2/sparrow/intake-live to ACCOUNT, the account that runs the user unit. Stop the units first.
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
getent passwd "$account" >/dev/null || problems+=("no account $account to give the store and intake to")
if [[ $account == root ]] || [[ $(id -u -- "$account" 2>/dev/null || echo none) == 0 ]]; then
    problems+=("account $account is root; give the store and intake to the account that runs the user unit")
fi
units=()
for unit in "$DEPLOY_DIR"/systemd/*.service; do
    units+=("${unit##*/}")
done
profile_loaded=0
if [[ -n $DEST ]]; then
    note "staging: the units' states and the loaded profile are not checked"
else
    for unit in "${units[@]}"; do
        # A template has no state of its own; the system instance is the one this host runs.
        unit=${unit/@.service/@system.service}
        state=$(systemctl is-active "$unit" || true)
        case $state in
            active | activating | deactivating | reloading | refreshing)
                problems+=("$unit is $state; stop it first (deploy/stop.sh for sparrow.service, systemctl disable --now for the others)") ;;
        esac
    done
    # The account's own user units hold the store and intake as well; a unit that is up would
    # keep using them after the hand-back.
    # Only an explicit inactive or failed answer passes; an empty answer means the manager was not
    # reached, and that refuses too.
    for unit in katamari-journal-spool.service sparrow-ship-files.timer sparrow.service; do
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
for unit in sparrow.service; do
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

# 3. The tmpfiles entry, which would re-own the store and intake to sparrow at the next boot.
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

# 6. The store and the intake tree to the account: owner ACCOUNT, directories 0700, without ACLs.
# Their parent belongs to the volume operator and is left as it is.
for tree in "$STORE_DIR" "$INTAKE_DIR"; do
    if [[ -n $DEST || -d $tree ]]; then
        host chown -R "$account:$account" "$tree"
        host setfacl -R -b "$tree"
        host find "$tree" -type d -exec chmod 0700 '{}' +
    else
        note "no $tree; nothing to give back"
    fi
done

report_changes
note "kept: /etc/sparrow, the sparrow user, the sparrow and sparrow-query groups \
(/etc/sysusers.d/sparrow.conf), the images, lexicons and documents under $PREFIX"
