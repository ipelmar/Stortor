#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
"$root/scripts/build.sh"
destination=${STORTOR_INSTALL_DIR:-"$HOME/.local/bin"}
mkdir -p "$destination"
install -m 0755 "$root/bin/stortor" "$destination/stortor"
printf 'Installed %s/stortor\n' "$destination"
