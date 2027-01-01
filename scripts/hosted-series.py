"""Native diagnostics. No hosted run can certify the reference machine."""
import hashlib
import json
import math
import os
from pathlib import Path
import runpy
import statistics
import subprocess
import sys
import tempfile

audit = runpy.run_path("scripts/audit-trials.py")

def intervals(phase):
    return ((0, 50, 100), (100, 50, 0), (50, 0, 100),
            (100, 0, 50), (0, 100, 50), (50, 100, 0))[phase % 6]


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

def collect(folder, cell, identity, tick=0):
    mode, workers, phase, index = cell
    name = f"{mode}-{workers}-{phase}-{index}"
    if tick:
        name += f"-tick{tick}"
    path = folder / (name + ".json")
    cmd = [str(folder/"driver"), "-binary", str(folder/"voter"),
           "-trial", mode, "-producers", str(workers), "-size", "1024",
           "-phase", str(phase), "-append-batch-size", "8"]
    if tick:
        cmd.extend(["-trial-tick-ms", str(tick)])
    row = dict(id=name, state="running", release_credit=False, **identity)
    print(json.dumps(row), flush=True)
    with path.open("xb") as output:
        code = subprocess.run(cmd, stdout=output).returncode
    row.update(state="invalidated", exit=code, raw=sha(path))
    try:
        from trial_evidence import emit
        row["public_raw"] = emit(name, path)
        t = audit["load"](path)
        row.update(success=t["Success"], attempts=t["Attempts"], missed=t["Missed"],
                   warm=t["Warm"], elapsed=t["DurationNS"], samples=t["Samples"],
                   syncs=t["Syncs"], cpu=t["CPUSeconds"],
                   unresolved=sum(not x["ResolvedOffset"] for x in (t["Failed"] or [])))
        if (t["Mode"], t["Producers"], t["Phase"], t["PackedSnapshots"]) != (mode, workers, phase, True):
            raise ValueError("wrong trial")
        def observation(a, b):
            d = b["Diagnostics"]
            if not d["Packed"] or d["Extended"] or d["TickMS"] != (tick or 60) or b["ID"] != a["ID"]:
                raise ValueError("runtime mismatch")
            return dict(tick=d["TickMS"], id=b["ID"], sync=d["SyncBuckets"],
                        rtt=d["PeerRTT"], queue_peak=d["QueuePeak"], wait_ns=d["QueueWaitNS"],
                        grouped=d["GroupAppends"], groups=d["Groups"], tick_late_ms=d["TickDelayNS"]/1e6,
                        scheduler_ms=d["SchedulerP99NS"]/1e6,
                        writes={k: b["Written"][k]-v for k, v in a["Written"].items()})
        row["observations"] = [observation(a, b) for a, b in zip(
            t["Before"]["Status"], t["After"]["Status"])]
        result = audit["audit"](t)
        ordered = sorted(t["LatencyNS"])
        row.update(metrics=result, failures=audit["gates"](result),
                   latency_ms=[ordered[math.ceil(p*len(ordered))-1]/1e6
                               for p in (.5, .95, .99, 1)])
        if mode == "scheduled":
            lag = sorted(audit["arrivals"](t))
            period = 10**9//phase
            skipped = t["SlotMisses"] or []
            blocked = sum(m["AvailableNS"] > (m["Slot"]+1)*period for m in skipped)
            account = t["Accounting"]
            row.update(issued=account["Issued"], confirmed=account["Receipts"],
                       rejected=account["Rejected"], ambiguous=account["Unknown"],
                       pending=account["Pending"], late=sum(v > 3*10**9 for v in t["LatencyNS"]),
                       start_after_slot=sum(v > period for v in lag),
                       worker_busy=blocked, wake_late=sum(m["AvailableNS"] <= (m["Slot"]+1)*period < m["WakeNS"] for m in skipped),
                       preparation_late=sum(m["PreparedNS"] > 0 for m in skipped),
                       service_p95_ms=sorted(t["ServiceNS"])[math.ceil(.95*t["Success"])-1]/1e6,
                       offered=phase*10, enqueue_ms=[lag[math.ceil(p*len(lag))-1]/1e6
                       for p in (.5, .95, .99, 1)], drain_ns=t["DurationNS"]-10**10)
        if mode.endswith("kill"):
            row.update(recovered_high=t["RecoveredHigh"], first_append=t["FirstAppend"],
                       probe_receipt=t["RecoveredProbe"], retry_offset=t["RetryOffset"],
                       retry_duplicate=t["RetryDuplicate"])
            successor = next(v for v in t["PostKill"][-1]["Status"] if v["IsLeader"])
            phases = successor["Diagnostics"]["Phases"]
            row["phases_ms"] = {k: (v-t["KillUnixNS"])/1e6 if v else None
                                for k, v in phases.items() if k != "LeaderTerm"}
            row.update(election_ms=t["ElectionNS"]/1e6, commit_ms=t["NewCommitNS"]/1e6,
                       read_ms=t["ReadNS"]/1e6, next_ms=t["NextAppendNS"]/1e6,
                       probe=t["ProbeOutcome"].split(":", 1)[0], delay_ms=t["ProbeDelayNS"]/1e6)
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
            subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-o", str(root/binary), source], check=True)
        identity = dict(source=os.environ["GITHUB_SHA"], binary=sha(root/"voter"),
                        driver=sha(root/"driver"), machine=os.environ["GITHUB_RUN_ID"],
                        durability="synchronous")
        if sys.argv[1:] == ["--focus"]:
            cells = [(mode, 16, p, 0) for mode in ("steady-kill", "turnover-kill")
                     for p in (0, 6, 11, 19)]
            rows = [collect(root, c, identity, tick) for c in cells
                    for tick in intervals(c[2])]
            rows += [collect(root, ("scheduled", 16, rate, 0), identity)
                     for rate in (10, 50, 100, 400, 1000)]
            return int(any(r["state"] != "completed" or r["failures"]
                           or r.get("read_ms", 0) > 900 or r["missed"] for r in rows))
        if sys.argv[1:] == ["--baseline"]:
            planned = [(mode, 16, phase, 0)
                       for mode in ("steady-kill", "turnover-kill")
                       for phase in (0, 6, 11, 19)]
            planned.append(("sustained", 1, 0, 0))
            rows = [collect(root, cell, identity) for cell in planned]
            failed = [r["id"] for r in rows if r["state"] != "completed"
                      or r["failures"] or r.get("read_ms", 0) > 900]
            print(json.dumps(dict(diagnostic=True, failures=failed, release_credit=False)))
            return int(bool(failed))
        if sys.argv[1:]:
            raise ValueError("unknown schedule")
        planned = list(plan())
        if len(set(planned)) != 55:
            raise ValueError("invalid schedule")
        rows, controls = [], []
        for cell in planned:
            ticks = intervals(cell[2])
            for tick in (ticks if cell[0].endswith("kill") else (0,)):
                row = collect(root, cell, identity, tick)
                (controls if tick else rows).append(row)
        all_rows = rows + controls
        if len(all_rows) != 135 or len({r["id"] for r in all_rows}) != 135:
            raise ValueError("incomplete tick groups")
        invalid = [r["id"] for r in all_rows if r["state"] != "completed"]
        print(json.dumps(dict(invalid=invalid, release_credit=False)), flush=True)
        if invalid or len({r["raw"] for r in all_rows}) != 135:
            return 1
        controls_failed = False
        for mode in ("steady-kill", "turnover-kill"):
            for tick in (50, 100):
                control = [r["read_ms"] for r in controls if r["id"].startswith(mode)
                           and r["id"].endswith(f"-tick{tick}")]
                if len(control) != 20:
                    raise ValueError("missing control")
                median = statistics.median(control)
                print(json.dumps(dict(control_tick_ms=tick, mode=mode, read_ms=control,
                                      median=median, release_credit=False)))
                controls_failed |= median > 900
        trials = [(dict(id=r["id"], states=["planned", "running", "completed"], **identity),
                   audit["load"](root/(r["id"]+".json"))) for r in rows]
        result = audit["series"](trials)
        if any(not r.get("public_raw") for r in all_rows):
            result["failures"].append(["evidence", "public raw withheld"])
        print(json.dumps(result, allow_nan=False, sort_keys=True), flush=True)
        print(json.dumps(dict(measured_performance=result["metrics"],
                              candidate_failures=result["failures"], control_failed=controls_failed,
                              release_credit=False)))
        return int(bool(result["failures"]) or controls_failed)

if __name__ == "__main__":
    sys.exit(main())
