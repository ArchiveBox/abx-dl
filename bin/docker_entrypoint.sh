#!/bin/bash

set -Eeuo pipefail
umask 0002

ARCHIVEBOX_USER="${ARCHIVEBOX_USER:-archivebox}"
DEFAULT_ARCHIVEBOX_GID="${DEFAULT_ARCHIVEBOX_GID:-911}"
DATA_DIR="${DATA_DIR:-/out}"
PERSONAS_DIR="${PERSONAS_DIR:-/data/personas}"
CONFIG_DIR="${CONFIG_DIR:-/opt/archivebox}"

if (( EUID == 0 )); then
    target_gid="$(stat -c '%g' "$DATA_DIR" 2>/dev/null || echo "$DEFAULT_ARCHIVEBOX_GID")"
    [[ "$target_gid" != "0" ]] || target_gid="$DEFAULT_ARCHIVEBOX_GID"

    # setpriv can use the mount's numeric group without rewriting /etc/group.
    mkdir -p "$DATA_DIR"
    chmod a+rwx "$DATA_DIR"
    if mkdir -p "$PERSONAS_DIR" 2>/dev/null; then
        chmod a+rwx "$PERSONAS_DIR" 2>/dev/null || true
    fi
    for path in "$HOME" "$CONFIG_DIR" "$CONFIG_DIR/google-chrome-for-testing" "${XDG_CONFIG_HOME:-$HOME/.config}/chromium/Crash Reports"; do
        mkdir -p "$path" 2>/dev/null || continue
        chown -h "$ARCHIVEBOX_USER:$target_gid" "$path" 2>/dev/null || continue
        chmod u+rwx,g+rwx "$path" 2>/dev/null || true
    done
    # --init-groups discards Docker's group_add, including the host's render
    # group. Keep explicitly supplied groups without inheriting root's GID.
    runtime_groups="$(id -G "$ARCHIVEBOX_USER")"
    for gid in "${GROUPS[@]}"; do
        if [[ "$gid" != 0 ]]; then runtime_groups+=" $gid"; fi
    done
    exec setpriv --reuid="$ARCHIVEBOX_USER" --regid="$target_gid" --groups="${runtime_groups// /,}" "$0" "$@"
fi

# /out may be a remote archive. Docker provides local shared memory even
# with a read-only root, so never spill browser profiles onto the output mount.
scratch="$(mktemp -d "${TMPDIR:-/tmp}/abx-dl.XXXXXXXX" 2>/dev/null || mktemp -d /dev/shm/abx-dl.XXXXXXXX)"
trap 'rm -rf -- "$scratch"' EXIT
export TMPDIR="$scratch" TMP_DIR="${TMP_DIR:-$scratch}"
if ! mkdir -p "$PERSONAS_DIR" 2>/dev/null; then
    export PERSONAS_DIR="$scratch/personas"
fi
if ! mkdir -p "${XDG_CONFIG_HOME:-$HOME/.config}/chromium/Crash Reports" 2>/dev/null; then
    export HOME="$scratch/home" XDG_CONFIG_HOME="$scratch/config" XDG_CACHE_HOME="$scratch/cache"
    export ABXPKG_ENV_ROOT="${ABXPKG_ENV_ROOT:-$TMP_DIR/env}"
    mkdir -p "$HOME" "$XDG_CONFIG_HOME"
fi
abx-dl "$@"
