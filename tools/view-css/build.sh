#!/usr/bin/env bash
# Regenerates the inline stylesheet of the userspace.dataflow.session.views:tailwindcss
# resource from the utility classes used by the session view templates.
set -euo pipefail
cd "$(dirname "$0")"
index=../../src/session/views/_index.yaml
css=$(npx --yes tailwindcss@3.4.17 -c tailwind.config.js -i input.css --minify 2>/dev/null)
tmp=$(mktemp -p .)
CSS="$css" awk '
  /# begin generated tailwind css/ { print; print "      inline: >-"; print "        " ENVIRON["CSS"]; skip=1; next }
  /# end generated tailwind css/ { skip=0 }
  !skip { print }
' "$index" > "$tmp"
mv "$tmp" "$index"
