#!/bin/sh
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    printf 'Usage: sh tools/package-web-edge.sh OUTPUT_DIRECTORY [--connection-check|--owner-workspaces]\n' >&2
    exit 2
fi

source=$(CDPATH='' cd -- "$(dirname -- "$0")/../web/sync" && pwd)
destination=$1
mkdir -p "$destination"

grep -Fq '<html lang="en">' "$source/index.html"
case "${2:-}" in
    '') mode='' ;;
    --connection-check) mode=' data-connection-check="true"' ;;
    --owner-workspaces) mode=' data-owner-workspaces="true"' ;;
    *) printf 'Unknown Kraken edge mode\n' >&2; exit 2 ;;
esac
sed "s/<html lang=\"en\">/<html lang=\"en\" data-auth=\"ntka\"$mode>/" "$source/index.html" > "$destination/index.html"
for file in app.js protobuf.mjs automations.mjs markdown-it.mjs style.css manifest.webmanifest service-worker.js icon-256.png icon-512.png; do
    install -m 0644 "$source/$file" "$destination/$file"
done
