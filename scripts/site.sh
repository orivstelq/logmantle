#!/bin/sh
# Build a static allowlist into a new directory. Never copy a workspace.
set -eu
out=${1:?supply a new output directory}
mkdir "$out"
mkdir "$out/demo"
web=cmd/logmantle/web
cp site/offline.js site/index.html docs/screenshots/cluster.png "$web/style.css" "$web/replay.js" "$out/"
cp "$web/demo/index.html" "$web/demo/demo.js" "$out/demo/"
for scenario in healthy leader-before-quorum lost-reply snapshot-catchup compaction-under-load; do
  cp "$web/demo/$scenario.json" "$out/demo/"
done
touch "$out/.nojekyll"
