"""Frozen expansion. Identity includes platform, commit, attempt, shard and index."""
import hashlib
import json
from pathlib import Path
import runpy

audit = runpy.run_path("scripts/audit-trials.py")
require = audit["require"]
plan = json.loads(Path("docs/cycle-6-plan.json").read_bytes(), object_pairs_hook=audit["unique"])
matrix = runpy.run_path("scripts/hosted-matrix.py")
git, digest = matrix["git"], matrix["digest"]


def provenance(shard):
    files = ("decision6.py", "assess6.py", "audit-trials.py", "inspect6.py", "join6.py",
             "trial_evidence.py", "plan6.py", "run6.py", "pack6.py", "hosted_guard.py",
             "hosted-matrix.py", "retrieve-public.py", "reuse6.py")
    # A list preserves execution order even when object keys are sorted.
    encoded = json.dumps(list(rows(shard).items()), sort_keys=True,
                         separators=(",", ":"), allow_nan=False).encode()
    return dict(plan_sha256=hashlib.sha256(encoded).hexdigest(),
                scripts={name: digest(Path("scripts")/name) for name in files})


def contract():
    files = ["docs/cycle-6.json", "docs/cycle-6-plan.json", "docs/CYCLE-6-PROTOCOL.md",
             "scripts/plan6.py", "scripts/run6.py", "scripts/assess6.py", "scripts/audit-trials.py",
             "scripts/trial_evidence.py", "scripts/hosted_guard.py", "scripts/decision6.py",
             "scripts/join6.py", "scripts/inspect6.py", "scripts/pack6.py", "scripts/reuse6.py",
             "scripts/hosted-matrix.py", "scripts/retrieve-public.py",
             ".github/workflows/native-candidate.yml"]
    return hashlib.sha256(json.dumps({p: digest(Path(p)) for p in files},
                                     sort_keys=True).encode()).hexdigest()


def cell(mode, n=16, size=1024, arm="c6", driver="c6", batch=0, phase=0,
         tick=0, window=0, study="", minute=False, inline=False, varied=False):
    args = ["-trial", mode, "-size", str(size), "-producers", str(n)]
    if batch:
        args.extend(["-append-batch-size", str(batch)])
    if phase:
        args.extend(["-phase", str(phase)])
    if tick:
        args.extend(["-trial-tick-ms", str(tick)])
    if window:
        args.extend(["-window-mib", str(window)])
    if arm == "c4" or window > 32:
        args.append("-packed-snapshots")
    if window > 32:
        args.append("-extended-window")
    if inline:
        args.append("-inline-snapshots")
    if varied:
        args.append("-varied-payload")
    if minute:
        args.append("-scheduled-minute")
    if mode == "paired" and size == 16384:
        args.append("-paired-6")
    return dict(mode=mode, n=n, size=size, arm=arm, driver=driver, batch=batch,
                phase=phase, tick=tick, window=window, study=study or mode, args=args)


def expand(shard):
    rounds = range(plan["rounds"])
    if shard.startswith("compare-"):
        _, size, n = shard.split("-")
        size, n = int(size), int(n)
        all_arms = [*plan["sources"], "c6", "sequence"]
        for _ in range(2):
            yield cell("short", n, size, study="aa")
        for study, driver, arms in [("original", "c2", ["v1", "c1"]),
                                    ("matched", "c2", ["v1", "c1", "c2"]),
                                    ("short", "c6", all_arms), ("paired", "c6", all_arms)]:
            mode = "paired" if study == "paired" else "short"
            stores = plan["paired16"]["stores"] if mode == "paired" and size == 16384 else 1
            for rep in rounds:
                for store in range(stores):
                    k = (rep+store) % len(arms)
                    for arm in arms[k:]+arms[:k]:
                        yield cell(mode, n, size, arm, driver,
                                   0 if arm in ("c6", "sequence") else 8, study=study)
    elif shard == "election":
        intervals = runpy.run_path("scripts/hosted-series.py")["intervals"]
        for phase in range(plan["groups"]):
            for mode in ("steady-kill", "turnover-kill"):
                for tick in intervals(phase):
                    yield cell(mode, phase=phase, tick=tick)
    elif shard == "sustain":
        for rep in rounds:
            for n in ((1, 16) if rep % 2 else (16, 1)):
                yield cell("sustained", n)
    elif shard == "arrival":
        for rate in plan["rates"]:
            yield cell("scheduled", phase=rate)
        yield cell("scheduled", phase=400, minute=True)
    elif shard == "hour":
        yield cell("soak", 1)
    elif shard == "retention":
        for window in (0, 8, 16, 32, 32):
            for batch in (0, 64):
                yield cell("window" if window else "large", 64, 16384, batch=batch, window=window)
        yield cell("window", 64, 16384, window=32, varied=True)
        yield cell("window", 64, 16384, window=32, batch=64, inline=True)
    elif shard in ("extended64", "extended128"):
        for batch in (64, 0, 0, 64):
            yield cell("window", 64, 16384, batch=batch, window=int(shard[8:]))
    elif shard == "check":
        for study, arm, driver, batch in (("original", "v1", "c2", 8), ("short", "c4", "c6", 8),
                                           ("paired", "c6", "c6", 0), ("short", "sequence", "c6", 0)):
            yield cell("paired" if study == "paired" else "short", 4, 16384,
                       arm, driver, batch, study=study)
        yield cell("paired", 4, 16384, "sequence", study="paired")
        yield cell("turnover-kill", phase=2)
        yield cell("scheduled", phase=400)
        yield cell("window", 64, 16384, window=32)
    else:
        raise ValueError("unknown shard")


def workloads(shard):
    return plan["mac_jobs"].get(shard, [shard])


def placements(system):
    if plan["platforms"][system] == "darwin/arm64":
        jobs = list(plan["mac_jobs"])
        require([k for job in jobs for k in workloads(job)] == plan["shards"],
                "macOS placement must preserve every workload exactly once in order")
        return jobs
    return plan["shards"]


def rows(shard):
    return {f"{key}-{i:03d}-{r['study']}-{r['arm']}": r for key in workloads(shard)
            for i, r in enumerate(expand(key))}


if __name__ == "__main__":
    print(json.dumps({k: rows(k) for k in plan["shards"]}, sort_keys=True))
