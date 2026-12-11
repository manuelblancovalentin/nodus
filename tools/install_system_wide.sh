#!/bin/bash
# Install a published nodus release for every user of a Linux machine (administrator only).
#
# Layout (docs/install.md, "For every user of a machine"):
#   /opt/nodus/<version>/               a venv of its own: root-owned, never modified once installed
#   /opt/nodus/dist/                    the verified wheel of each version
#   /usr/local/bin/nodus-<version>      always that version
#   /usr/local/bin/nodus                the default version (switched atomically by `activate`)
#   /usr/local/share/man/man1/nodus.1   the default version's man page
#
# The software is shared; all state stays per user (~/.local/state/nodus, mode 0700). This script
# installs no service, daemon or timer, and changes no shell startup file, login policy, linger
# setting or other package. It never modifies or removes an installed version.
#
# Usage, as root:
#   install_system_wide.sh install  VERSION PYTHON WHEEL_SHA256 [--dry-run]
#   install_system_wide.sh activate VERSION [--dry-run]        # make VERSION the default `nodus`
#   install_system_wide.sh status
#
#   VERSION       an exact published version, e.g. 0.2.0a2
#   PYTHON        an explicit interpreter, 3.10 or newer, e.g. /usr/bin/python3.12 (not "python3":
#                 an OS update that changes the default must not move nodus)
#   WHEEL_SHA256  the wheel's SHA-256 from the GitHub release's SHA256SUMS

set -euo pipefail
umask 022

PREFIX=${NODUS_PREFIX:-/opt/nodus}
BINDIR=${NODUS_BINDIR:-/usr/local/bin}
MANDIR=${NODUS_MANDIR:-/usr/local/share/man/man1}
INDEX=https://pypi.org/simple/
# NODUS_INSTALL_TEST=1: run unprivileged against a scratch NODUS_PREFIX/BINDIR/MANDIR (tests only)
TEST=${NODUS_INSTALL_TEST:-0}
need_root() { [ "$DRY" = 1 ] || [ "$TEST" = 1 ] || [ "$(id -u)" = 0 ] || die "run as root (or add --dry-run)"; }

die() { echo "install_system_wide: $*" >&2; exit 1; }
say() { echo "install_system_wide: $*"; }
run() { if [ "$DRY" = 1 ]; then echo "  would run: $*"; else "$@"; fi; }

# a symlink of ours (into $PREFIX), or nothing: never replace an unrelated file
ours_or_absent() {
    [ ! -e "$1" ] && [ ! -L "$1" ] && return 0
    [ -L "$1" ] && case "$(readlink "$1")" in "$PREFIX"/*) return 0 ;; esac
    return 1
}

# point LINK at TARGET atomically (a new symlink renamed over the old one)
switch_link() {
    local target=$1 link=$2
    ours_or_absent "$link" || die "$link exists and is not a nodus symlink into $PREFIX: refusing to replace it"
    run ln -sfn "$target" "$link.nodus-new"
    run mv -Tf "$link.nodus-new" "$link"
}

cmd=${1:-}; shift || true
DRY=0
for a in "$@"; do [ "$a" = --dry-run ] && DRY=1; done
set -- $(printf '%s\n' "$@" | grep -vx -- --dry-run || true)

case "$cmd" in
install)
    [ $# -eq 3 ] || die "usage: install VERSION PYTHON WHEEL_SHA256 [--dry-run]"
    V=$1 PY=$2 SHA=$3
    [[ "$V" =~ ^[0-9]+\.[0-9]+\.[0-9]+((a|b|rc)[0-9]+)?$ ]] || die "not an exact version: $V"
    [[ "$SHA" =~ ^[0-9a-f]{64}$ ]] || die "not a SHA-256: $SHA"
    need_root
    [ -x "$PY" ] || die "no interpreter at $PY"
    "$PY" -c 'import sys; sys.exit(sys.version_info < (3, 10))' || die "$PY is older than Python 3.10"
    [ ! -e "$PREFIX/$V" ] || die "$PREFIX/$V already exists: an installed version is never modified (remove an incomplete one, without PROVENANCE.txt, by hand)"
    WHEEL="nodus-$V-py3-none-any.whl"
    STAGE=$(mktemp -d "${TMPDIR:-/tmp}/nodus-install.XXXXXX")
    trap 'rm -rf -- "$STAGE"' EXIT
    say "1/5 download $WHEEL from PyPI (no dependencies, wheel only)"
    "$PY" -m pip download --quiet --no-deps --no-cache-dir --only-binary :all: --index-url "$INDEX" \
        -d "$STAGE" "nodus==$V"
    [ -f "$STAGE/$WHEEL" ] || die "PyPI did not return $WHEEL"
    say "2/5 verify its SHA-256"
    echo "$SHA  $STAGE/$WHEEL" | sha256sum --check --strict --quiet || die "SHA-256 mismatch: not installing"
    say "3/5 create $PREFIX/$V (a venv is not relocatable, so it is built in place; nothing points at it"
    say "    until it is verified, and a failed attempt is removed)"
    run install -d -m 0755 "$PREFIX" "$PREFIX/dist"
    if [ "$DRY" = 0 ]; then
        trap 'rm -rf -- "$STAGE"; [ -f "$PREFIX/$V/PROVENANCE.txt" ] || rm -rf -- "$PREFIX/$V"' EXIT
    fi
    run "$PY" -m venv "$PREFIX/$V"
    run "$PREFIX/$V/bin/pip" install --quiet --no-cache-dir --index-url "$INDEX" "$STAGE/$WHEEL"
    if [ "$DRY" = 0 ]; then
        got=$("$PREFIX/$V/bin/nodus" --version)
        [ "$got" = "nodus $V" ] || die "installed version is '$got', not 'nodus $V'"
        "$PREFIX/$V/bin/pip" freeze --all > "$PREFIX/$V/INSTALLED.txt"
        install -m 0644 "$STAGE/$WHEEL" "$PREFIX/dist/$WHEEL"
        [ "$TEST" = 1 ] || chown -R root:root "$PREFIX/$V"
        chmod -R go-w "$PREFIX/$V"
        {   # written last: its presence marks a complete installation
            echo "nodus $V installed $(date -u +%FT%TZ) by $(basename "$0")"
            echo "wheel $WHEEL sha256 $SHA (verified), from $INDEX"
            echo "python $("$PREFIX/$V/bin/python" -c 'import sys; print(sys.version.split()[0])') via $PY"
        } > "$PREFIX/$V/PROVENANCE.txt"
    fi
    say "4/5 expose only the command, as $BINDIR/nodus-$V (never the venv's bin/, which holds python and pip)"
    switch_link "$PREFIX/$V/bin/nodus" "$BINDIR/nodus-$V"
    say "5/5 done. Users get it as nodus-$V now; make it the default \`nodus\` with: $0 activate $V"
    ;;
activate)
    [ $# -eq 1 ] || die "usage: activate VERSION [--dry-run]"
    V=$1
    need_root
    [ -x "$PREFIX/$V/bin/nodus" ] || die "$PREFIX/$V is not an installed version"
    switch_link "$PREFIX/$V/bin/nodus" "$BINDIR/nodus"
    run install -d -m 0755 "$MANDIR"
    switch_link "$PREFIX/$V/share/man/man1/nodus.1" "$MANDIR/nodus.1"
    say "the default nodus is now $V. Earlier versions stay installed; to remove one, first check that"
    say "nothing runs it: pgrep -af '$PREFIX/<version>/bin/python'"
    ;;
status)
    echo "default: $(readlink "$BINDIR/nodus" 2>/dev/null || echo none)"
    for d in "$PREFIX"/*/; do
        v=$(basename "$d"); [ "$v" = dist ] && continue
        n=$(pgrep -fc "$PREFIX/$v/bin/python" || true)
        echo "installed: $v   processes using it: $n   $(head -1 "$d/PROVENANCE.txt" 2>/dev/null)"
    done
    ;;
*)
    sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
