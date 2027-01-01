"""Unscored native A/B. Only the linked voter changes between arms."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from assess6 import evaluate
from plan6 import audit, cell, digest, git, plan, require
from trial_evidence import emit

base = "53a197f42b082877170f3a971276641bc9d8823b"
tree = "4135cfd629d7670e2924483caf6ab60d2abf8f9a"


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
    for i, (arm, batch) in enumerate((("old", 64), ("new", 64), ("new", 0), ("old", 0))):
        cfg = cell("window", 64, 16384, batch=batch, window=128)
        label = f"turn-{i}-{arm}"
        path = root/label
        with path.open("xb") as out:
            result = subprocess.run([root/"driver", "-binary", root/arm, *cfg["args"]],
                                    stdout=out, stderr=subprocess.DEVNULL)
        try:
            require(emit(label, path), "withheld")
            t = audit["load"](path)
            obs = (t["Series"] or [])+[t["After"]]
            print("TURN6", json.dumps(dict(label=label, exit=result.returncode, calls=t["Success"],
                  failed=len(t["Failed"] or []), seconds=t["DurationNS"]/1e9, peak=t["RSSKiB"],
                  tick_ms=[v["Diagnostics"]["TickDelayNS"]/1e6 for v in t["After"]["Status"]],
                  max_age=max(s["Diagnostics"]["TurnAgeMS"] for o in obs for s in o["Status"]))),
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
