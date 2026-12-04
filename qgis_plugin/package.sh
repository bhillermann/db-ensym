#!/usr/bin/env bash
# Build the installable QGIS plugin zip.
#
#   ./package.sh            # writes dist/NVOR-Mate-<version>.zip
#
# The top level folder stays db_nvrmap_qgis, because QGIS uses the folder name
# as the plugin id (and changing it would lose the saved settings). The name
# users see comes from metadata.txt.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NAME="db_nvrmap_qgis"
DIST="$HERE/dist"
VERSION="$(sed -n 's/^version=//p' "$HERE/$NAME/metadata.txt")"
ZIP="$DIST/NVOR-Mate-$VERSION.zip"

mkdir -p "$DIST"
rm -f "$ZIP"

# Copy the package without caches, then zip it.
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
cp -r "$HERE/$NAME" "$STAGE/$NAME"
find "$STAGE" -name '__pycache__' -type d -prune -exec rm -rf {} +
find "$STAGE" -name '*.pyc' -delete

(cd "$STAGE" && zip -qr "$ZIP" "$NAME")

echo "Built $ZIP"
unzip -l "$ZIP" | sed -n '1,40p'
