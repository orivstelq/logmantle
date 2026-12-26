"""Print medians of the retained loopback trial summaries."""
import json
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parents[1] / "docs/benchmarks/v1"


def read(name):
    data = json.loads((root / (name + ".json")).read_text())
    assert not data.get("failed_trials")
    for trial in data["cluster_trials"]:
        for sample in trial["results"]:
            assert sample["successes"] == 128 and sample["error_count"] == sample["ambiguous_count"] == 0
    return data


def summary(row):
    return [row["successful_ops_per_second"], *row["latency_ms"].values()]


def report(title, rows):
    print(title, *(round(median(col), 3) for col in zip(*rows, strict=True)))


for label in ("main-{}-1", "main-{}-8", "compare-main-{}", "compare-candidate-{}"):
    for workload in ("burst", "append"):
        for workers in ([8] if workload == "burst" else [1, 8]):
            runs = [read(label.format(workload) + "-" + str(i)) for i in (1, 2, 3)]
            trials = [t for r in runs for t in r["cluster_trials"] if t["concurrency"] == workers]
            report((label.format(workload), workers), [
                summary(t["results"][0]) + [t["syncs_per_successful_append"]] for t in trials])


for build in ("released", "candidate"):
    runs = [read(build + "-full-" + str(i)) for i in (1, 2)]
    for i in range(0, 6, 2):
        report((build, runs[0]["results"][i]["payload_bytes"]), [
            [r["results"][i]["write_amplification"], r["results"][i+1]["latency_ms"]["median"]]
            for r in runs])
    trials = [t for r in runs for t in r["cluster_trials"]]
    print(build, "failover ms", median(t["sigkill_to_readiness_ms"] for t in trials),
          "peak KiB", max(t["peak_aggregate_rss_kib"] for t in trials))
    for op in ["append", "fetch-page-8", "checkpoint-commit", "checkpoint-read"]:
        report((build, op), [summary(s) for t in trials if t["concurrency"] == 4 and
            t["payload_bytes"] == 1024 for s in t["results"] if s["operation"] == op])
