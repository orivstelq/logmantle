"""Unscored native A/B. Cross the voter build with an explicit process memory control."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from assess6 import evaluate
from plan6 import audit, cell, digest, git, plan, require
from trial_evidence import emit

base = "df0554f357a3d6f7f23576248613042e7eddfa10"
tree = "a10afb7952ead50a9d4dfba43c30f005ce1b11ce"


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
    schedule = [("old", 0), ("new", 0), ("new", 48), ("old", 48)]
    for i, (arm, budget) in enumerate(schedule + schedule[::-1]):
        batch = 0 if i < 4 else 64
        wrapper = root/f"launch-{i}"
        control = f"export GOMEMLIMIT={budget}MiB\n" if budget else ""
        wrapper.write_text(f'#!/bin/sh\n{control}exec "$(dirname "$0")/{arm}" "$@"\n')
        wrapper.chmod(0o700)
        print("WRAPPER6", i, digest(wrapper), arm, budget, flush=True)
        cfg = cell("window", 64, 16384, batch=batch, window=128)
        label = f"turn-{i}-{arm}-{budget}"
        path = root/label
        with path.open("xb") as out:
            result = subprocess.run([root/"driver", "-binary", wrapper, *cfg["args"]],
                                    stdout=out, stderr=subprocess.DEVNULL)
        try:
            require(emit(label, path), "withheld")
            t = audit["load"](path)
            obs = (t["Series"] or [])+[t["After"]]
            print("TURN6", json.dumps(dict(label=label, exit=result.returncode, calls=t["Success"],
                  failed=len(t["Failed"] or []), seconds=t["DurationNS"]/1e9, peak=t["RSSKiB"],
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
