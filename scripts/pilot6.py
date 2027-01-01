"""Unscored paired controls on one standard runner. Never promote pilot rows."""
import hashlib
import json
import math
from pathlib import Path
import runpy
import subprocess
import tempfile

from trial_evidence import emit

audit = runpy.run_path("scripts/audit-trials.py")
require = audit["require"]


def commands():
    for n in (1, 64):
        yield "paired", 16384, n, 8, 0, ["-paired-6"]
    for mode, workers, rate in (("paired", 1, 0), ("paired", 16, 0),
                                ("scheduled", 16, 400), ("steady-kill", 16, 11)):
        for batch in ((1, 0, 16, 64) if workers == 1 or rate else (64, 16, 0, 1)):
            yield mode, 1024, workers, batch, rate, []
    yield "scheduled", 1024, 16, 8, 400, ["-scheduled-minute"]


def main():
    failures = []
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        for tool, package in (("voter", "./cmd/logmantle"), ("driver", "./tools/benchmark")):
            subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-o",
                            root/tool, package], check=True)
            print(tool, hashlib.sha256((root/tool).read_bytes()).hexdigest())
        for i, (mode, size, workers, batch, phase, extra) in enumerate(commands()):
            name = f"pilot-{i}-{mode}-{size}-{workers}-{batch}"
            path = root/name
            args = [root/"driver", "-binary", root/"voter", "-trial", mode, "-size",
                    str(size), "-producers", str(workers), "-phase", str(phase), *extra]
            if batch:
                args.extend(["-append-batch-size", str(batch)])
            with path.open("xb") as output:
                code = subprocess.run(args, stdout=output, timeout=300).returncode
            try:
                require(emit(name, path), "unavailable raw")
                t = audit["load"](path)
                require(code == 0 and not t["Failed"] and not t["CapacityLimited"]
                        and t["Attempts"] == t["Success"] > 0, "failed trial")
                if size == 16384:
                    require(t["Warm"] == 1024 and t["Success"] == 512, "capacity")
                if mode == "scheduled":
                    require(t["Success"]+t["Missed"] == (24000 if extra else 4000),
                            "missing slots")
                if mode.endswith("kill"):
                    audit["recovery"](t)
                lat = sorted(t["LatencyNS"])
                before = t["Before"]["Status"]
                after = t["After"]["Status"]
                require(all(v["Diagnostics"]["AppendLimit"] == (batch or 8)
                            for v in before+after), "append limit")
                def delta(k):
                    return sum(b["Diagnostics"][k]-a["Diagnostics"][k]
                               for a, b in zip(before, after))
                print(json.dumps(dict(pilot=name, batch=t["Batch"], warm=t["Warm"],
                                      success=t["Success"], missed=t["Missed"],
                                      p95=lat[math.ceil(.95*len(lat))-1]/1e6,
                                      rate=t["Success"]*1e9/t["DurationNS"],
                                      read_ms=t["ReadNS"]/1e6,
                                      grouped=delta("GroupAppends")/delta("Groups"),
                                      wait_ms=delta("QueueWaitNS")/1e6/t["Success"],
                                      rss=audit["rss"](t)[0], syncs=t["Syncs"],
                                      credit=False)), flush=True)
            except (KeyError, ValueError, ArithmeticError, TypeError, IndexError) as exc:
                failures.append(name)
                print(json.dumps(dict(pilot=name, failed=type(exc).__name__, code=code)))
    require(not failures, str(failures))


if __name__ == "__main__":
    main()
