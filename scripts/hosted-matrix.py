"""One size and concurrency pair per runner. No reference-machine credit."""
import hashlib
import json
import math
import os
from pathlib import Path
import runpy
import statistics
import subprocess
import tempfile

audit = runpy.run_path("scripts/audit-trials.py")
require = audit["require"]
sources = {
    "v1": ("7e02f0631735a3c1bcaae8a411c2b11cc9026fcd", "a51b9c60be4ef51fd22a39bdec82274bb8849544"),
    "c1": ("469045f05a0b4ce7d3104495047e8ec7aab32177", "bc761e784c2acce03a2891256508198f045d599d"),
    "c2": ("21730fa1525181a8db214ecc36baa016de83ac5f", "c8379edb5cd978284894a365d48a629ffa69a7d5"),
    "c3": ("7c295295afe858b8a055312749c9f6f1b6fbb031", "9181275a0dab726756fc8fcc3422dc9ed539bd79"),
    "c4": ("6d25e35e8ebc862129518e6e339043ed67721960", "8dd00e479d0051efec6ae9fd1a5ba777dea742c9"),
}


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def build(root):
    head = git("rev-parse", "HEAD")
    require(head == os.environ["GITHUB_SHA"], "wrong candidate")
    identities = dict(sources, c5=(head, git("rev-parse", "HEAD^{tree}")))
    for arm, (revision, tree) in identities.items():
        require(git("rev-parse", revision+"^{tree}") == tree, "wrong comparator")
        target = root/arm
        target.mkdir()
        archive = root/(arm+".tar")
        subprocess.run(["git", "archive", "-o", archive, revision], check=True)
        subprocess.run(["tar", "-xf", archive, "-C", target], check=True)
        for binary, package in [("voter", "./cmd/logmantle"), ("driver", "./tools/benchmark")]:
            if binary == "driver" and arm not in ("c2", "c5"):
                continue
            path = root/(arm+"-"+binary)
            subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-o", path, package],
                           cwd=target, check=True)
            print(json.dumps(dict(arm=arm, commit=revision, tree=tree, binary=binary,
                                  digest=digest(path))), flush=True)


def schedule(size, workers):
    prefix = f"{size}-{workers}"
    for rep in range(2):
        yield f"aa-{prefix}-{rep}", "c5", "c5", "short"
    for study, driver, arms, mode in (
            ("original", "c2", ["v1", "c1"], "short"),
            ("matched", "c2", ["v1", "c1", "c2"], "short"),
            ("short", "c5", [*sources, "c5"], "short"),
            ("paired", "c5", [*sources, "c5"], "paired"),
            ("supplement", "c5", [*sources, "c5"], "paired")):
        if study == "supplement" and size != 16384:
            continue
        for rep in range(5):
            shift = rep % len(arms)
            for arm in arms[shift:]+arms[:shift]:
                yield f"{study}-{prefix}-{rep}-{arm}", driver, arm, mode


def packed_generations(t):
    observations = t["ManifestGenerations"]
    require(len(observations) == 2 and all(len(row) == 3 for row in observations),
            "missing manifests")
    for first, last in zip(*observations):
        require(type(first) is int and type(last) is int and 0 < first < last,
                "stale packed generation")


def run(root, size, workers, cell):
    label, driver, arm, mode = cell
    output = root/(label+".json")
    cmd = [root/(driver+"-driver"), "-binary", root/(arm+"-voter"),
           "-trial", mode, "-size", str(size), "-producers", str(workers),
           "-append-batch-size", "8"]
    if label.startswith("supplement-"):
        cmd.append("-supplement-512")
    if arm == "c4":
        cmd.append("-packed-snapshots")
    row = dict(id=label, driver=driver, arm=arm, state="running", release_credit=False)
    print(json.dumps(row), flush=True)
    with output.open("xb") as dest:
        result = subprocess.run(cmd, stdout=dest, stderr=subprocess.DEVNULL)
    row.update(state="invalidated", exit=result.returncode, raw=digest(output))
    try:
        from trial_evidence import emit
        row["public_raw"] = emit(label, output)
        t = audit["load"](output)
        count, warm = t["Success"], t["Warm"]
        row.update(supplement=t.get("Supplement", False),
                   success=count, attempts=t["Attempts"], warm=warm,
                   limited=t["CapacityLimited"], elapsed=t["DurationNS"],
                   stage=t.get("Startup", {}).get("Stage"), missed=t["Missed"],
                   rss=t["RSSKiB"], syncs=t["Syncs"], cpu=t["CPUSeconds"],
                   failed=len(t["Failed"] or []), warm_ns=t["WarmNS"])
        require((t["Mode"], t["Size"], t["Producers"], t["Batch"]) ==
                (mode, size, workers, 8), "wrong workload")
        ordered = sorted(t["LatencyNS"] or [])
        if ordered and t["DurationNS"] > 0:
            row.update(rate=count*1e9/t["DurationNS"],
                       ms=[ordered[math.ceil(len(ordered)*p)-1]/1e6 for p in (.5, .95, .99, 1)])
        require(result.returncode == 0 and not t["InvalidOffsets"] and not t["Failed"]
                and t["Attempts"] == count == len(ordered) and count > 0
                and not t["Missed"] and t["Syncs"] > 0, "unsuccessful trial")
        supplemental = label.startswith("supplement-")
        if driver == "c5":
            if arm in ("c4", "c5"):
                packed_generations(t)
            if arm == "c5":
                require(all(v["Diagnostics"]["Packed"] and v["Diagnostics"]["TickMS"] == 60
                            and not v["Diagnostics"]["Extended"] for v in t["After"]["Status"]),
                        "unexpected defaults")
            require(t["PackedSnapshots"] is (arm in ("c4", "c5"))
                    and t["Supplement"] is supplemental, "configuration")
        if supplemental:
            require(not t["CapacityLimited"] and t["WarmNS"] >= 2*10**9 and size == 16384
                    and count == 512 and (warm+count)*size <= 30*2**20, "supplement")
        elif mode == "short":
            require(count == 128 and warm == 8, "short")
        else:
            require(not t["CapacityLimited"] and t["WarmNS"] >= 2*10**9
                    and count <= 2048 and (count == 2048 or t["DurationNS"] >= 30*10**9)
                    and (size < 16384 or (warm+count)*size <= 30*2**20), "paired")
        for period, events in [("Before", warm), ("After", warm+count)]:
            status = t[period]["Status"]
            require(not t[period].get("Errors") and len(status) == 3
                    and all(v["ID"] == i+1 and v["Events"] == events and
                            v["Applied"] == v["Commit"] and not v["Stopped"]
                            for i, v in enumerate(status)), "status")
        if driver == "c5":
            audit["history"](t)
            audit["rss"](t)
            require(all(not o["Errors"] for o in (t["Series"] or [])+[t["Foreground"]]),
                    "missing observation")
        row["state"] = "completed"
    except (ValueError, KeyError, TypeError, IndexError) as exc:
        row["reason"] = type(exc).__name__
    print(json.dumps(row, allow_nan=False), flush=True)
    return row


def main():
    size, workers = int(os.environ["SIZE"]), int(os.environ["WORKERS"])
    require(size in (128, 1024, 16384) and workers in (1, 4, 16, 64), "invalid cell")
    cells = list(schedule(size, workers))
    planned = {cell[0] for cell in cells}
    require(len(cells) == len(planned) == (117 if size == 16384 else 87), "duplicate cell")
    print(json.dumps(dict(planned=sorted(planned), protocol=5, release_credit=False)), flush=True)
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        build(root)
        rows = [run(root, size, workers, cell) for cell in cells]
        failed = [r["id"] for r in rows if r["state"] != "completed"]
        require({r["id"] for r in rows} == planned, "incomplete plan")
        require(len({r["raw"] for r in rows}) == len(planned), "repeated evidence")
        for study in ("original", "matched", "short", "paired", "supplement"):
            for arm in [*sources, "c5"]:
                data = [r for r in rows if r["arm"] == arm and r["id"].startswith(study+"-")]
                if len(data) != 5 or any(r["state"] != "completed" for r in data):
                    continue
                rates = [r["rate"] for r in data]
                q = statistics.quantiles(rates, n=4, method="inclusive")
                print(json.dumps(dict(study=study, arm=arm, median=statistics.median(rates),
                                      iqr=q[2]-q[0], p95=statistics.median(r["ms"][1] for r in data))))
        print(json.dumps(dict(invalid=failed, completed=len(rows)-len(failed), release_credit=False)))
        return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
