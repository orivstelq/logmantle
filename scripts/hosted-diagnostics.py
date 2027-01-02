"""Runner-local controls. Keep the production source and artifacts unchanged."""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tempfile

audit = runpy.run_path("scripts/audit-trials.py")
require = audit["require"]


def sha(p):
    with p.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def overlay(root, name, package, template, file, pairs):
    # Go sees an isolated overlay, with exactly one replacement at each
    # reviewed anchor. No checked-out source is changed by the experiment.
    original = Path(package, file).resolve()
    text = original.read_text()
    for anchor, replacement in pairs:
        require(text.count(anchor) == 1, "ambiguous experiment")
        text = text.replace(anchor, replacement)
    altered = root/(name+".go")
    altered.write_text(text)
    mapping = {str(original): str(altered)}
    if template:
        fragment = Path("tools/experiments", template+".go.txt").resolve()
        mapping[str(original.parent/("experiment_"+template+".go"))] = str(fragment)
    spec = root/(name+".json")
    spec.write_text(json.dumps(dict(Replace=mapping)))
    return spec


def build(root, name, spec=None):
    cmd = ["go", "build", "-trimpath", "-buildvcs=false", "-o", root/name]
    if spec:
        cmd.extend(["-overlay", spec])
    cmd.append("./tools/benchmark" if name == "driver" else "./cmd/logmantle")
    subprocess.run(cmd, check=True)
    print(json.dumps(dict(build=name, source=os.environ["GITHUB_SHA"], digest=sha(root/name))))


def trial(root, label, name, mode, size, workers, args=(), capture=None):
    dest = root/(label+".result")
    cmd = [root/"driver", "-binary", root/name, "-trial", mode,
           "-size", str(size), "-producers", str(workers),
           "-append-batch-size", "64" if mode in ("large", "window") else "8", *args]
    env = os.environ.copy()
    if capture:
        env.update(LOGMANTLE_SCRATCH=str(root/label), LOGMANTLE_CAPTURE=capture)
        (root/label).mkdir()
    row = dict(id=label, variant=name, state="running", release_credit=False)
    print(json.dumps(row), flush=True)
    with dest.open("xb") as output:
        code = subprocess.run(cmd, env=env, stdout=output, stderr=subprocess.DEVNULL).returncode
    row.update(exit=code, state="invalidated", raw=sha(dest))
    try:
        from trial_evidence import emit
        row["public_raw"] = emit(label, dest)
        t = audit["load"](dest)
        row.update(attempts=t["Attempts"], success=t["Success"], missed=t["Missed"],
                   elapsed=t["DurationNS"], syncs=t["Syncs"], samples=t["Samples"],
                   cpu=t["CPUSeconds"], startup=t["Startup"]["Stage"])
        row.update(warm=t["Warm"], warm_ns=t["WarmNS"], capacity=t["CapacityLimited"],
                   unresolved=sum(not x["ResolvedOffset"] for x in (t["Failed"] or [])),
                   failed=len(t["Failed"] or []))
        row["reconciliation"] = [dict(code=x["Code"], lookups=x["LookupCode"], offsets=x["Receipts"])
                                 for x in (t["Failed"] or [])]
        if not t["After"]["Errors"]:
            row["pressure"] = [dict(voter=s["ID"], term=s["Term"], leader=s.get("Leader"),
                                     applied=s["Applied"], commit=s["Commit"], pause_ns=s.get("GCPauseNS", 0),
                                     **{k: s["Diagnostics"][k] for k in (
                                        "HeapLive", "HeapInUse", "AssistNS", "SchedulerP99NS",
                                        "QueuePeak", "TickDelayNS", "SyncBuckets", "Compactions")})
                               for s in t["After"]["Status"]]
        require((t["Mode"], t["Producers"], t["Size"], t["PackedSnapshots"],
                 t["VariedPayload"]) == (mode, workers, size, True, "-varied-payload" in args),
                "wrong experiment")
        audit["rss"](t)
        result = audit["audit"](t, strict=False)
        ordered = sorted(t["LatencyNS"])
        row.update(metrics=result, failures=audit["gates"](result),
                   ms=[ordered[math.ceil(p*len(ordered))-1]/1e6 for p in (.5, .95, .99, 1)],
                   groups=[s["Diagnostics"]["Groups"] for s in t["After"]["Status"]],
                   peak_queue=[s["Diagnostics"]["QueuePeak"] for s in t["After"]["Status"]])
        if mode == "scheduled":
            period = 10**9//t["Phase"]
            blocked = sum(m["AvailableNS"] > (m["Slot"]+1)*period for m in (t["SlotMisses"] or []))
            skipped = t["SlotMisses"] or []
            row.update(worker_busy=blocked,
                       wake_late=sum(m["AvailableNS"] <= (m["Slot"]+1)*period < m["WakeNS"] for m in skipped),
                       preparation_late=sum(m["PreparedNS"] > 0 for m in skipped))
        if mode == "paired":
            if (row["capacity"] or t["WarmNS"] < 2_000_000_000 or
                    (t["Success"] != 2048 and t["DurationNS"] < 30_000_000_000)):
                row["failures"].append("incomplete pair")
        if code == 0:
            row["state"] = "completed"
    except (ValueError, IndexError, KeyError, TypeError) as exc:
        row["error"] = type(exc).__name__
    print(json.dumps(row, allow_nan=False), flush=True)
    return row["state"] == "completed" and not row["failures"]


def profiles(root):
    build(root, "instrumented", overlay(root, "profiles", "cmd/logmantle",
          "capture", "main.go", [("func main() {", "func main() {\n\tdefer capture()()")]))
    passed = []
    for kind in ("control", "cpu", "heap", "allocs", "mutex", "block", "goroutine", "trace"):
        baseline = kind == "control"
        passed.append(trial(root, kind, "voter" if baseline else "instrumented",
                            "large", 16384, 64, capture=None if baseline else kind))
        if baseline:
            continue
        paths = sorted((root/kind).glob("voter-*"))
        if len(paths) != 3 or any(not p.stat().st_size for p in paths):
            passed.append(False)
            continue
        print(json.dumps(dict(profile=kind, hashes=list(map(sha, paths)))), flush=True)
        if kind == "trace":
            for i, path in enumerate(paths):
                target = root/f"scheduler-{i}"
                with target.open("xb") as output:
                    subprocess.run(["go", "tool", "trace", "-pprof=sched", path],
                                   stdout=output, check=True)
            paths = sorted(root.glob("scheduler-*"))
        cmd = ["go", "tool", "pprof", "-top", "-nodecount=12"]
        if kind in ("allocs", "heap"):
            cmd.append("-alloc_space" if kind == "allocs" else "-inuse_space")
        output = subprocess.check_output([*cmd, root/"instrumented", *paths], text=True)
        # Keep aggregate function costs only. Never upload traces or stacks.
        for line in output.splitlines():
            if re.fullmatch(r"\s*[\d.]+[a-zA-Z]*\s+[\d.]+%\s+[\d.]+%\s+"
                            r"[\d.]+[a-zA-Z]*\s+[\d.]+%\s+[\w./()*-]+", line):
                print(line[:180])
    for varied in (False, True):
        passed.append(trial(root, "entropy-"+str(varied), "voter", "window", 16384, 64,
                            ["-varied-payload"] if varied else []))
    return passed


def screen(root, long=False):
    build(root, "sequence", overlay(root, "peer", "internal/peer", "route", "transport.go", [
        ("wire.RegisterPeerServer(t.server, t)", "wire.RegisterPeerServer(t.server, t)\n\tregisterSequence(t)"),
        ("client := wire.NewPeerClient(r.conn)", "client := &linkSequence{ctx: ctx, conn: r.conn}")]))
    passed = []
    for rep in range(5):
        for size in (128, 1024, 16384):
            for workers in (1, 4, 16, 64):
                for name in (("sequence", "voter") if rep % 2 else ("voter", "sequence")):
                    study = "paired" if long else "screen"
                    label = f"{study}-{name}-{size}-{workers}-{rep}"
                    passed.append(trial(root, label, name, "paired" if long else "short", size, workers))
    if long:
        require(len(passed) == 120, "incomplete transport schedule")
        return passed
    for name in ("sequence", "voter"):
        for mode in ("steady-kill", "turnover-kill"):
            passed.append(trial(root, f"{name}-{mode}", name, mode, 1024, 16))
        passed.append(trial(root, name+"-turns", name, "window", 16384, 64))
    return passed


def scheduling(root):
    build(root, "lottery", overlay(root, "lottery", "internal/nodehost", None, "host.go",
          [("if !preferred && h.appendBatchSize", "if false && !preferred && h.appendBatchSize")]))
    passed = []
    for rep in range(4):
        for rate in (400, 1000):
            order = ["voter", "lottery"]
            for name in (order if rep % 2 == 0 else reversed(order)):
                passed.append(trial(root, f"arrival-{name}-{rate}-{rep}",
                                    name, "scheduled", 1024, 16, ["-phase", str(rate)]))
    return passed


def batching(root):
    # A potential group may wait only behind existing unresolved work.
    # Use a separate binary per bound so there is no hidden runtime flag.
    for delay in (50, 200):
        anchor = "remaining := min(len(h.inbox), h.appendBatchSize-1)"
        body = ("if req.kind == appendRequest && len(h.inbox) == 0 && n.Status().Pending > 0 {"
                " time.Sleep("+str(delay)+" * time.Microsecond) }\n\t"+anchor)
        build(root, f"wait{delay}", overlay(root, f"group{delay}", "internal/nodehost",
                                           None, "host.go", [(anchor, body)]))
    passed = []
    names = ["voter", "wait50", "wait200"]
    for rep in range(3):
        for workers in (1, 16, 64):
            for name in names[rep:]+names[:rep]:
                passed.append(trial(root, f"group-{name}-{workers}-{rep}",
                                    name, "paired", 1024, workers))
    return passed


def pressure(root):
    # Change only the child voter's soft runtime target. The driver keeps
    # the same settings. exec preserves the PID used for RSS and ownership.
    names = ["voter"]
    for mib in (128, 64, 32):
        path = root/f"soft{mib}"
        path.write_text(f'#!/bin/sh\nexport GOMEMLIMIT={mib}MiB\nexec "$(dirname "$0")/voter" "$@"\n')
        path.chmod(0o700)
        print(json.dumps(dict(wrapper=path.name, sha=sha(path), binary=sha(root/"voter"))))
        names.append(path.name)
    passed = []
    for rep in range(2):
        for name in (names if rep == 0 else reversed(names)):
            passed.append(trial(root, f"pressure-{name}-{rep}", name, "window", 16384, 64))
    return passed


def main():
    suite = {"scheduling": scheduling, "profile": profiles, "transport": screen, "batch": batching,
             "pressure": pressure, "pairs": lambda root: screen(root, long=True)}[sys.argv[1]]
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        build(root, "driver")
        build(root, "voter")
        results = suite(root)
        print(json.dumps(dict(suite=sys.argv[1], attempted=len(results),
                              failed=results.count(False), release_credit=False)))
        return int(not all(results))


if __name__ == "__main__":
    sys.exit(main())
