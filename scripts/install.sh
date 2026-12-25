#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
"$root/scripts/build.sh"
destination=${BETTOR_IPFS_INSTALL_DIR:-"$HOME/.local/bin"}
mkdir -p "$destination"
install -m 0755 "$root/bin/bettor-ipfs" "$destination/bettor-ipfs"
printf 'Installed %s/bettor-ipfs\n' "$destination"
