"""Run isolated inline/packed pairs. Hosted timings are diagnostic only."""
import hashlib
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

checker = runpy.run_path("scripts/audit-trials.py")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def measure(root, window, packed, repeat, tick=0, variant="voter"):
    driver = root / "driver"
    voter = root / variant
    label = f"window-{window}-{'packed' if packed else 'inline'}-{repeat}"
    if variant != "voter":
        label += "-reread"
    path = root / (label + ".json")
    command = [str(driver), "-binary", str(voter), "-trial", "window",
               "-producers", "64", "-size", "16384", "-append-batch-size", "64",
               "-window-mib", str(window)]
    if tick:
        command.extend(["-trial-tick-ms", str(tick)])
        label += f"-tick{tick}"
        path = root / (label + ".json")
    if window in (64, 128):
        command.append("-extended-window")
    if not packed:
        command.append("-inline-snapshots")
    elif window >= 64:
        command.append("-packed-snapshots")
    row = dict(id=label, sha=os.environ["GITHUB_SHA"], driver=digest(driver),
               binary=digest(voter), release_credit=False, state="running")
    print(json.dumps(row), flush=True)
    with path.open("xb") as output:
        result = subprocess.run(command, stdout=output)
    row.update(exit=result.returncode, evidence=digest(path), state="invalidated")
    try:
        from trial_evidence import emit
        row["public_raw"] = emit(label, path)
        t = checker["load"](path)
        row.update(success=t["Success"], samples=t["Samples"], elapsed=t["DurationNS"],
                   attempts=t["Attempts"], warm=t["Warm"], syncs=t["Syncs"], cpu=t["CPUSeconds"],
                   missing=len(t["SampleFailures"] or []), peak_kib=t["RSSKiB"])
        row.update(rpc_outcomes=t["Accounting"],
                   unresolved=sum(not x["ResolvedOffset"] for x in (t["Failed"] or [])),
                   errors=[dict(code=x["Code"], lookups=x["LookupCode"], offsets=x["Receipts"])
                           for x in (t["Failed"] or [])],
                   progress=[[dict(id=v.get("ID"), term=v.get("Term"), leader=v.get("Leader"),
                                   commit=v.get("Commit"), applied=v.get("Applied"),
                                   tick_delay=v.get("Diagnostics", {}).get("TickDelayNS"))
                              for v in p["Status"]] for p in (t["Before"], t["Foreground"], t["After"])])
        if any(v["Diagnostics"]["TickMS"] != (tick or 60) or v["Diagnostics"]["Packed"] is not packed or
               v["Diagnostics"]["Extended"] is not (window >= 64)
               for v in t["After"]["Status"]):
            raise ValueError("unexpected persisted format")
        if (t["WindowMiB"] != window or t["PackedSnapshots"] != packed
                or t["Mode"] != "window"):
            raise ValueError("wrong cell")
        if window >= 64:
            x = t["ExtendedCheck"]
            row["extended"] = {k: x[k] for k in (
                "Stage", "High", "Lagged", "Staged", "Installs", "Online",
                "Offline", "Restored", "PeakKiB", "Samples", "Misses")}
            row["extended"]["max_gap_ns"] = max(x["GapsNS"] or [0])
        # Keep observable failures even if the driver rejected reclamation.
        rows = []
        for a, b in zip(t["Before"]["Status"], t["After"]["Status"]):
            rows.append(dict(voter=b["ID"], build_ns=b["Diagnostics"]["SnapshotBuildNS"]-a["Diagnostics"]["SnapshotBuildNS"],
                             publication=b.get("Publication"),
                             foreground={k: t["Foreground"]["Status"][b["ID"]-1]["Written"][k]-v
                                         for k, v in a["Written"].items()},
                             allocated=b["Diagnostics"]["UnlinkedAllocatedBytes"]-a["Diagnostics"]["UnlinkedAllocatedBytes"],
                             logical=b["Diagnostics"]["ReclaimedBytes"]-a["Diagnostics"]["ReclaimedBytes"],
                             unmeasured=b["Diagnostics"]["UnmeasuredUnlinks"]-a["Diagnostics"]["UnmeasuredUnlinks"],
                             delta={k: b["Written"][k]-v for k, v in a["Written"].items()},
                             waits=b["Diagnostics"]["LagWaits"]-a["Diagnostics"]["LagWaits"],
                             expiry=[b["Diagnostics"][key] for key in ("ExpiredFrom", "ExpiredAt", "ExpiredOverrunNS")],
                             expired=b["Diagnostics"]["LagExpirations"]-a["Diagnostics"]["LagExpirations"],
                             staged=b["Diagnostics"].get("StagingBytes", 0)-a["Diagnostics"].get("StagingBytes", 0),
                             local=b["Diagnostics"]["Compactions"]-a["Diagnostics"]["Compactions"],
                             installs=b["Diagnostics"]["Installs"]-a["Diagnostics"]["Installs"]))
        row.update(voters=rows)
        checker["rss"](t)
        metrics = checker["audit"](t, strict=False)
        row.update(metrics=metrics, failures=checker["gates"](metrics))
        if any(r["unmeasured"] for r in rows):
            row["failures"].append("incomplete unlink observations")
        if window >= 64:
            if (x["Stage"] != "complete" or x["High"] != t["Warm"]+t["Success"]+1056
                    or x["Installs"] < 1 or x["Staged"] < window*1048576
                    or x["Online"] != x["Offline"] or len(x["Online"]) != 64
                    or len(x["Restored"]) != 64 or x["Restored"] == x["Online"]
                    or x["Misses"] or x["Samples"] < 4):
                row["failures"].append("rejoin or backup")
            if x["Stage"] == "complete":
                costs = checker["restart_cost"](t)
                row["extended"]["costs"] = costs
                if max(costs["ratios"]) > checker["GATES"]["writes"]:
                    row["failures"].append("combined write amplification")
            if x["PeakKiB"] > 256*1024:
                row["failures"].append("restart RSS")
        if result.returncode == 0:
            row["state"] = "completed"
    except (KeyError, ValueError, TypeError, IndexError) as exc:
        row["observation_error"] = type(exc).__name__
    print(json.dumps(row, sort_keys=True, allow_nan=False), flush=True)
    return row["state"] == "completed" and not row["failures"]


def main():
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        for output, pkg in [("driver", "./tools/benchmark"), ("voter", "./cmd/logmantle")]:
            subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-o", str(root/output), pkg], check=True)
        cells = [(w, p, 0) for w in (8, 16, 32)
                 for p in ((True, False) if w == 16 else (False, True))]
        cells.extend((32, p, r) for r in (1, 2) for p in ((True, False) if r == 1 else (False, True)))
        if sys.argv[1:] == ["--extended"]:
            cells = [(w, True, i) for i in range(2) for w in ((64, 128) if i == 0 else (128, 64))]
        elif sys.argv[1:] == ["--reuse"]:
            rev = "41620952656aed77888a0ae22bf2aa4fbe69b745"
            path = "internal/storage/packed.go"
            baseline = root/"previous.go"
            baseline.write_bytes(subprocess.check_output(["git", "show", rev+":"+path]))
            spec = root/"study.json"
            spec.write_text(json.dumps({"Replace": {str(Path(path).resolve()): str(baseline)}}))
            subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-overlay", spec,
                            "-o", root/"previous", "./cmd/logmantle"], check=True)
            print(json.dumps(dict(control=rev, old=digest(baseline), new=digest(Path(path)),
                                  control_binary=digest(root/"previous"), candidate=digest(root/"voter"))))
            pairs = [(rep, arm) for rep in range(4)
                     for arm in (("previous", "voter") if rep % 2 else ("voter", "previous"))]
            results = [measure(root, 128, True, rep, variant=arm) for rep, arm in pairs]
            return int(not all(results))
        elif sys.argv[1:] == ["--stall"]:
            pairs = [(rep, ms) for rep in range(6)
                     for ms in ((0, 50, 100), (50, 100, 0), (100, 0, 50),
                                (100, 50, 0), (50, 0, 100), (0, 100, 50))[rep]]
            results = [measure(root, 32, True, rep, ms) for rep, ms in pairs]
            return int(not all(results))
        elif sys.argv[1:]:
            raise ValueError("unsupported schedule")
        passed = [measure(root, w, p, r) for w, p, r in cells]
        print(json.dumps(dict(control_failures=[c for c, ok in zip(cells, passed) if not c[1] and not ok],
                              candidate_failures=[c for c, ok in zip(cells, passed) if c[1] and not ok],
                              release_credit=False)))
        return int(not all(passed))


if __name__ == "__main__":
    sys.exit(main())
