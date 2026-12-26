#!/bin/sh
set -eu
old=${1:?provide the verified v0.1.0 executable}
test "$("$old" version)" = 'logmantle v0.1.0'
mkdir "${2:?provide a fresh output directory}"
out=$(cd "$2" && pwd)
mkdir "$out/before" "$out/after"
git archive 01606c3 > "$out/before.tar"
git archive c002987 > "$out/after.tar"
tar -xf "$out/before.tar" -C "$out/before"
tar -xf "$out/after.tar" -C "$out/after"
(cd "$out/before" && go build -o ../main ./cmd/logmantle && go build -o ../bench ./tools/benchmark)
(cd "$out/after" && go build -o ../candidate ./cmd/logmantle && go build -o ../newbench ./tools/benchmark)
# The original server does not recognize the optional batch setting.
src="$out/before/tools/benchmark/cluster.go"
sed '/AppendBatchSize: *\&batchSize,/d' "$src" > "$out/compat.go"
cp "$out/compat.go" "$src"
(cd "$out/before" && go build -o ../compat ./tools/benchmark)
measure() {
  name=$1
  binary=$2
  harness=$3
  shift 3
  "$out/$harness" -binary "$binary" "$@" > "$out/$name.json"
}
measure released-burst "$old" compat -workload burst
for trial in 1 2 3; do
  order="1 8"
  if [ "$trial" = 2 ]; then order="8 1"; fi
  for mode in burst append; do
    for size in $order; do
      measure "main-$mode-$size-$trial" "$out/main" bench -workload "$mode" -append-batch-size "$size"
    done
  done
done
measure released-full-1 "$old" compat
for trial in 1 2 3; do
  order="main candidate"
  if [ "$trial" = 2 ]; then order="candidate main"; fi
  for mode in burst append; do
    for build in $order; do
      measure "compare-$build-$mode-$trial" "$out/$build" bench -workload "$mode" -append-batch-size 8
    done
  done
done
measure candidate-full-1 "$out/candidate" newbench
measure candidate-full-2 "$out/candidate" newbench
measure released-full-2 "$old" compat
