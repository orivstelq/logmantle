#!/bin/sh
# Run on a clean, disposable native checkout with the pinned toolchain.
set -eu
test "$(go env GOOS)/$(go env GOARCH)" = "$1"
case "$(uname -s)/$(uname -m)/$1" in
 Linux/x86_64/linux/amd64|Darwin/arm64/darwin/arm64) ;;
 *) echo 'Native target required' >&2; exit 2 ;;
esac
test "$(go env GOVERSION)" = go1.27.5
test -z "$(git status --porcelain)"
git rev-parse HEAD 'HEAD^{tree}'
export GOMAXPROCS=3
make verify smoke simulation integration protocol-check coverage fuzz security release-audit
LOGMANTLE_EXTENDED_SIM=1 go test -count=1 -run '^TestGeneratedSeeds$' ./internal/sim
LOGMANTLE_CAMPAIGN_SEEDS=4096 go test -count=1 -run '^TestTurnoverCampaign$' ./internal/consensus
LOGMANTLE_CAMPAIGN_SEEDS=50 LOGMANTLE_LONG_CAMPAIGN=1 go test -count=1 -run '^TestTurnoverCampaign$' ./internal/consensus
out=$(mktemp -d)
for d in a b; do
 make release-build release-verify DIST="$out/$d" TARGET="$1"
done
cmp "$out"/a/*.tar.gz "$out"/b/*.tar.gz
mkdir "$out/extracted"
tar -xzf "$out"/a/*.tar.gz -C "$out/extracted"
export LOGMANTLE_BINARY=$(echo "$out"/extracted/*/logmantle)
"$LOGMANTLE_BINARY" lab --help
"$LOGMANTLE_BINARY" sim --scenario all --seed 42
node scripts/browser.cjs
LOGMANTLE_LAB=1 node scripts/browser.cjs
git diff --exit-code
printf 'Local archives in %s\n' "$out"
