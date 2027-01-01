"""Check one diagnostic soak. Allocated unlink counts cannot certify device reuse."""
import json
import runpy
import sys

check = runpy.run_path("scripts/audit-trials.py")


def main():
    from trial_evidence import emit
    preserved = emit("soak", sys.argv[1])
    t = check["load"](sys.argv[1])
    if t["Mode"] != "soak" or t["PackedSnapshots"] is not True:
        raise ValueError("wrong experiment")
    check["rss"](t)
    metrics = check["audit"](t, strict=False)
    rows = list(check["timeline"](t))
    previous = [0, 0, 0]
    for group in rows:
        for i, v in enumerate(group):
            d = v["Diagnostics"]
            n = check["number"](d["UnlinkedAllocatedBytes"])
            if d["UnmeasuredUnlinks"] != 0 or n < previous[i]:
                raise ValueError("incomplete allocation measurements")
            previous[i] = n
    elapsed = t["DurationNS"] / check["SECOND"]
    results = dict(public_raw=preserved, seconds=elapsed, observed=metrics, elapsed=t["DurationNS"],
                   id="soak", warm=t["Warm"], attempts=t["Attempts"], syncs=t["Syncs"],
                   samples=t["Samples"], cpu=t["CPUSeconds"], missed=t["Missed"],
                   writes=[{k: end["Written"][k]-v for k, v in start["Written"].items()}
                           for start, end in zip(rows[0], rows[-1])],
                   logical_unlinks=[end["Diagnostics"]["ReclaimedBytes"]-start["Diagnostics"]["ReclaimedBytes"]
                                    for start, end in zip(rows[0], rows[-1])],
                   allocated_unlinks=[row["Diagnostics"]["UnlinkedAllocatedBytes"]
                                      - start["Diagnostics"]["UnlinkedAllocatedBytes"]
                                      for row, start in zip(rows[-1], rows[0])],
                   device_reclaim_verified=False, release_credit=False,
                   failures=check["gates"](metrics))
    print(json.dumps(results, sort_keys=True, allow_nan=False))
    return int(bool(results["failures"]) or not preserved)


if __name__ == "__main__":
    sys.exit(main())
