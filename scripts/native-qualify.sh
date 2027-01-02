#!/bin/sh
# Run on a clean, disposable native checkout with the pinned toolchain.
set -eu
case "${2-}" in
 ""|--preflight) ;;
 *) echo "Usage: $0 OS/ARCH [--preflight]" >&2; exit 2 ;;
esac
test "$#" -le 2
test "$(go env GOOS)/$(go env GOARCH)" = "${1-}" || { echo "Go target mismatch" >&2; exit 2; }
case "$(uname -s)/$(uname -m)/$1" in
 Linux/x86_64/linux/amd64|Darwin/arm64/darwin/arm64) ;;
 *) echo 'Native target required' >&2; exit 2 ;;
esac
test "$(go env GOVERSION)" = go1.27.5
git rev-parse HEAD 'HEAD^{tree}'
printf 'Host %s, target %s, Go %s\n' "$(uname -sm)" "$1" "$(go env GOVERSION)"
ready=yes
if test -n "$(git status --porcelain)"; then
 echo 'Qualification requires a clean checkout' >&2
 ready=no
fi
# The owner's Mac uses decimal bytes. Do not double-count a shared APFS
# volume. Linux runners have their own volumes and no Mac reservation.
check_job() {
 peak=$1
 shift
 if test "$(uname -s)" = Darwin; then
  uv run --offline --no-project python -B scripts/qualification_guard.py \
    --peak "$peak" --shutdown 350000000 --volume . -- "$@"
 else
  "$@"
 fi
}
if test "$(uname -s)" = Darwin; then
 # Preflight the first job. Each following job gets a fresh reservation.
 check_job 700000000 || ready=no
fi
test "$ready" = yes || exit 77
if test "${2-}" = --preflight; then exit 0; fi
export GOMAXPROCS=3
export GOFLAGS=-p=1
for target in verify smoke simulation integration protocol-check coverage fuzz security release-audit; do
 check_job 700000000 make "$target"
done
check_job 250000000 env LOGMANTLE_EXTENDED_SIM=1 go test -count=1 -run '^TestGeneratedSeeds$' ./internal/sim
check_job 250000000 env LOGMANTLE_CAMPAIGN_SEEDS=4096 go test -count=1 -run '^TestTurnoverCampaign$' ./internal/consensus
check_job 250000000 env LOGMANTLE_CAMPAIGN_SEEDS=50 LOGMANTLE_LONG_CAMPAIGN=1 go test -count=1 -run '^TestTurnoverCampaign$' ./internal/consensus
out=$(check_job 1000000 mktemp -d)
for d in a b; do
 check_job 700000000 make release-build release-verify DIST="$out/$d" TARGET="$1"
done
cmp "$out"/a/*.tar.gz "$out"/b/*.tar.gz
check_job 1000000 mkdir "$out/extracted"
check_job 160000000 tar -xzf "$out"/a/*.tar.gz -C "$out/extracted"
export LOGMANTLE_BINARY=$(echo "$out"/extracted/*/logmantle)
check_job 40000000 "$LOGMANTLE_BINARY" version
check_job 40000000 "$LOGMANTLE_BINARY" config validate
check_job 40000000 "$LOGMANTLE_BINARY" lab --help
check_job 40000000 "$LOGMANTLE_BINARY" sim --scenario all --seed 42
check_job 300000000 node scripts/browser.cjs
check_job 300000000 env LOGMANTLE_LAB=1 node scripts/browser.cjs
git diff --exit-code
printf 'Local archives in %s\n' "$out"
