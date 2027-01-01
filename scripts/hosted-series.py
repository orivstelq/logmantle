"""Native diagnostics. No hosted run can certify the reference machine."""
import hashlib
import json
import math
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

audit = runpy.run_path("scripts/audit-trials.py")


def plan():
    for mode in ("steady-kill", "turnover-kill"):
        for phase in range(20):
            yield mode, 16, phase, 0
    for rate in (10, 50, 100, 400, 1000):
        yield "scheduled", 16, rate, 0
    for index in range(5):
        for workers in ((1, 16) if index % 2 else (16, 1)):
            yield "sustained", workers, 0, index


def sha(path):
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def collect(folder, cell, identity):
    mode, workers, phase, index = cell
    name = f"{mode}-{workers}-{phase}-{index}"
    path = folder / (name + ".json")
    cmd = [str(folder/"driver"), "-binary", str(folder/"voter"),
           "-trial", mode, "-producers", str(workers), "-size", "1024",
           "-phase", str(phase), "-append-batch-size", "8", "-packed-snapshots"]
    row = dict(id=name, state="running", release_credit=False, **identity)
    print(json.dumps(row), flush=True)
    with path.open("xb") as output:
        code = subprocess.run(cmd, stdout=output).returncode
    row.update(state="invalidated", exit=code, raw=sha(path))
    try:
        t = audit["load"](path)
        row.update(success=t["Success"], attempts=t["Attempts"], missed=t["Missed"],
                   warm=t["Warm"], elapsed=t["DurationNS"], samples=t["Samples"],
                   syncs=t["Syncs"], cpu=t["CPUSeconds"])
        if (t["Mode"], t["Producers"], t["Phase"], t["PackedSnapshots"]) != (mode, workers, phase, True):
            raise ValueError("wrong trial")
        result = audit["audit"](t)
        ordered = sorted(t["LatencyNS"])
        row.update(metrics=result, failures=audit["gates"](result),
                   latency_ms=[ordered[math.ceil(p*len(ordered))-1]/1e6
                               for p in (.5, .95, .99, 1)])
        if mode.endswith("kill"):
            row.update(election_ms=t["ElectionNS"]/1e6, commit_ms=t["NewCommitNS"]/1e6,
                       read_ms=t["ReadNS"]/1e6, next_ms=t["NextAppendNS"]/1e6,
                       probe=t["ProbeOutcome"], delay_ms=t["ProbeDelayNS"]/1e6)
        if code == 0:
            row["state"] = "completed"
    except (KeyError, TypeError, ValueError, IndexError) as exc:
        row["error"] = type(exc).__name__
    print(json.dumps(row, allow_nan=False, sort_keys=True), flush=True)
    return row


def main():
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        for binary, source in [("driver", "./tools/benchmark"), ("voter", "./cmd/logmantle")]:
            subprocess.run(["go", "build", "-o", str(root/binary), source], check=True)
        identity = dict(source=os.environ["GITHUB_SHA"], binary=sha(root/"voter"),
                        driver=sha(root/"driver"), machine=os.environ["GITHUB_RUN_ID"],
                        durability="synchronous")
        planned = list(plan())
        if len(set(planned)) != 55:
            raise ValueError("invalid schedule")
        rows = [collect(root, cell, identity) for cell in planned]
        invalid = [r["id"] for r in rows if r["state"] != "completed"]
        print(json.dumps(dict(invalid=invalid, release_credit=False)), flush=True)
        if invalid or len({r["raw"] for r in rows}) != len(planned):
            return 1
        trials = [(dict(id=r["id"], states=["planned", "running", "completed"], **identity),
                   audit["load"](root/(r["id"]+".json"))) for r in rows]
        result = audit["series"](trials)
        print(json.dumps(result, allow_nan=False, sort_keys=True), flush=True)
        return int(bool(result["failures"]))


if __name__ == "__main__":
    sys.exit(main())
