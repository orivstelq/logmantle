"""Unscored native A/B. Compare extended publication on the same runner."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from assess6 import evaluate
from plan6 import audit, cell, digest, git, plan, require
from trial_evidence import emit

base = "e20757bd946ee5fcc9f02e849c34ebdf8c4dc6b2"
tree = "7e1cce1cb32f8fa0c931996e46ddd2ded8b8a8e6"


def experiment(root):
    require(git("rev-parse", base+"^{tree}") == tree, "control tree")
    control = root/"original"
    control.mkdir()
    subprocess.run(["git", "archive", "-o", root/"src.tar", base], check=True)
    subprocess.run(["tar", "-xf", root/"src.tar", "-C", control], check=True)
    env = dict(os.environ, CGO_ENABLED="0", GOTOOLCHAIN="local", GOAMD64="v1",
               GOARM64="v8.0", GOFLAGS="", GOEXPERIMENT="")
    for src, arm in ((control, "old"), (Path.cwd(), "new")):
        subprocess.run(["go", "build", *plan["flags"], "-o", root/arm, "./cmd/logmantle"],
                       cwd=src, env=env, check=True)
        print("VOTER6", arm, git("-C", str(src), "rev-parse", "HEAD") if arm == "new" else base,
              digest(root/arm), flush=True)
    subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-o", root/"driver",
                    "./tools/benchmark"], check=True)
    print("DRIVER6", digest(root/"driver"))
    bad = []
    require("GOMEMLIMIT" not in os.environ, "unexpected memory control")
    schedule = ["old", "new"]
    for i, arm in enumerate(schedule + schedule[::-1]):
        batch = 0 if i < len(schedule) else 64
        cfg = cell("window", 64, 16384, batch=batch, window=128)
        label = f"turn-{i}-{arm}-{batch}"
        path = root/label
        with path.open("xb") as out:
            result = subprocess.run([root/"driver", "-binary", root/arm, *cfg["args"]],
                                    stdout=out, stderr=subprocess.DEVNULL)
        try:
            require(emit(label, path), "withheld")
            t = audit["load"](path)
            obs = (t["Series"] or [])+[t["After"]]
            targets = [v.get("Diagnostics", {}).get("MemoryTarget") for v in t["Before"]["Status"]]
            print("TARGET6", label, targets, flush=True)
            require(targets == [52*1024**2]*3, "wrong target")
            print("TURN6", json.dumps(dict(label=label, exit=result.returncode, calls=t["Success"],
                  failed=len(t["Failed"] or []), syncs=t["Syncs"], seconds=t["DurationNS"]/1e9, peak=t["RSSKiB"],
                  slow_syncs=[v["Diagnostics"]["SyncBuckets"][-1] for v in t["After"]["Status"]],
                  tick_ms=[v.get("Diagnostics", {}).get("TickDelayNS", 0)/1e6 for v in t["After"]["Status"]],
                  misses=len(t["SampleFailures"] or []), status_misses=sum(bool(o["Errors"]) for o in obs),
                  max_age=max(s.get("Diagnostics", {}).get("TurnAgeMS", 0) for o in obs for s in o["Status"]))),
                  flush=True)
            require(result.returncode == 0, "trial exit")
            measured = evaluate(cfg, t)
            print("WINDOW6", label, json.dumps(measured), flush=True)
            require(not measured["failures"], "resource gate")
        except (ValueError, KeyError, TypeError, IndexError) as error:
            print("STOP6", label, type(error).__name__, flush=True)
            bad.append(label)
    require(not bad, str(bad))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        experiment(Path(tmp))
