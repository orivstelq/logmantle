#!/bin/sh
# Called in a guarded hosted step. Keep the build and all captures on this VM.
set -eu
test "$GITHUB_ACTIONS" = true
test "$RUNNER_ENVIRONMENT" = github-hosted
test "$GITHUB_REPOSITORY" = orivstelq/logmantle
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
test "$(go env GOOS)/$(go env GOARCH)" = "$1"
test "$(go env GOVERSION)" = go1.27.5
git diff --exit-code
git rev-parse HEAD 'HEAD^{tree}'
git ls-tree -r HEAD | shasum -a 256
root=$(mktemp -d "$RUNNER_TEMP/archive.XXXXXXXX")
mkdir "$root/install"
GOBIN="$root/install" go install -mod=readonly ./cmd/logmantle
test "$("$root/install/logmantle" version)" = 'logmantle v2.0.0'
for attempt in a b; do
  dir="$root/$attempt"
  mkdir "$dir"
  git archive --format=tar HEAD > "$dir/source.tar"
  tar -xf "$dir/source.tar" -C "$dir"
  (cd "$dir" && make release-build release-verify TARGET="$1")
done
cmp "$root"/a/dist/*.tar.gz "$root"/b/dist/*.tar.gz
(cd "$root/a/dist" && shasum -a 256 -c ./*.tar.gz.sha256 && cat ./*.tar.gz.sha256)
mkdir "$root/clean" "$root/screens"
tar -xzf "$root"/a/dist/*.tar.gz -C "$root/clean"
python3 -B - "$root" <<'PY'
import hashlib, json, os, subprocess, sys
from pathlib import Path
root = Path(sys.argv[1])
archive, = (root/"a"/"dist").glob("*.tar.gz")
tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
digest = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
print(json.dumps(dict(subject=archive.name, archive_sha256=digest(archive),
                      source=os.environ["GITHUB_SHA"], tree=tree, attempt=os.environ["GITHUB_RUN_ATTEMPT"],
                      run=os.environ["GITHUB_RUN_ID"], image=os.environ["ImageVersion"],
                      recipe_sha256=digest(Path("tools/release/main.go")),
                      members={p.name: digest(p) for p in (root/"clean").glob("*/*") if p.is_file()},
                      release_credit=False), sort_keys=True))
PY
export LOGMANTLE_BINARY=$(echo "$root"/clean/*/logmantle)
(
  cd "$(dirname "$LOGMANTLE_BINARY")"
  shasum -a 256 ./*
  test "$(./logmantle version)" = 'logmantle v2.0.0'
  ./logmantle version
  grep -F '# Logmantle v2.0.0' USAGE.md
  if grep -E 'v2\.0\.0-dev|development archive' USAGE.md; then exit 1; fi
  for cfg in node1.toml node2.toml node3.toml; do
    if grep -E '^(tick_ms|packed_snapshots|append_batch_size)[[:space:]]*=' "$cfg"; then exit 1; fi
  done
  ./logmantle lab --help
  ./logmantle demo --once --discard >/dev/null
  mkdir "$root/reinstall"
  tar -xzf "$root"/a/dist/*.tar.gz -C "$root/reinstall"
  cmp ./logmantle "$root"/reinstall/*/logmantle
  test "$("$root"/reinstall/*/logmantle version)" = 'logmantle v2.0.0'
  for cfg in ./*.toml; do ./logmantle config validate --file "$cfg"; done
  ./logmantle sim --scenario all --seed 42
)
go build -trimpath -buildvcs=false -o "$root/driver" ./tools/benchmark
shasum -a 256 "$root/driver" "$LOGMANTLE_BINARY"
"$root/driver" -binary "$LOGMANTLE_BINARY" -trial short -size 1024 -producers 1 > "$root/extracted.json"
python3 -B - "$root/extracted.json" <<'PY'
import json, sys
from pathlib import Path
sys.path.insert(0, "scripts")
from trial_evidence import emit
t = json.loads(Path(sys.argv[1]).read_bytes())
if (t["Success"] != 128 or t["Failed"] or t["InvalidOffsets"] or t["Batch"] != 8 or not t["DefaultBatch"]
        or len(t["After"]["Status"]) != 3 or any(
            v["Diagnostics"]["AppendLimit"] != 8 or v["Diagnostics"]["TickMS"] != 60 or not v["Diagnostics"]["Packed"]
            or v["Diagnostics"]["Extended"] for v in t["After"]["Status"])):
    raise ValueError("extracted production defaults")
if not emit("extracted", sys.argv[1]):
    raise ValueError("unexpected public fixture")
PY
test -x "$CHROMIUM"
export CAPTURE="$root/screens"
node scripts/browser.cjs
LOGMANTLE_LAB=1 node scripts/browser.cjs
mkdir "$root/public"
sh scripts/site.sh "$root/public/logmantle"
sh scripts/site.sh "$root/second-site"
diff -r "$root/public/logmantle" "$root/second-site"
(
  cd "$root/public/logmantle"
  shasum -a 256 .nojekyll ./*.html ./*.css ./*.js ./*.png demo/*
)
python3 -m http.server 19741 --bind 127.0.0.1 --directory "$root/public" &
web=$!
trap 'kill "$web"' EXIT
curl -fsS --retry 5 --retry-connrefused http://127.0.0.1:19741/logmantle/ >/dev/null
LOGMANTLE_SITE=http://127.0.0.1:19741/logmantle/ node scripts/browser.cjs
(cd "$CAPTURE" && shasum -a 256 cluster.png stream.png failures.png lab.json lab.png mobile.png offline.png)
