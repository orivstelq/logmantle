"""Unscored paired admission trial. Keep normal storage and RPC behavior."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from assess6 import evaluate
from plan6 import audit, cell, digest, git, plan, require
from trial_evidence import emit

base = "c163dcf585d9d387df6a6370901a3ff7e1cf59f1"
tree = "57890c0e231fccabe79417e6b3fa090ecbc25404"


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
    cases = [("sustained", 16, 0), ("sustained", 1, 0), ("scheduled", 16, 400),
             ("scheduled", 16, 1000), ("sustained", 1, 0), ("sustained", 16, 0),
             ("sustained", 16, 0), ("sustained", 1, 0), ("sustained", 1, 0),
             ("sustained", 16, 0), ("sustained", 16, 0), ("sustained", 1, 0)]
    for i, (mode, n, rate) in enumerate(cases):
        cfg = cell(mode, n, 1024, phase=rate)
        for arm in (("old", "new") if i % 2 == 0 else ("new", "old")):
            label = f"round-{i}-{arm}"
            path = root/label
            with path.open("xb") as out:
                result = subprocess.run([root/"driver", "-binary", root/arm, *cfg["args"]],
                                        stdout=out, stderr=subprocess.DEVNULL)
            try:
                require(emit(label, path), "withheld")
                t = audit["load"](path)
                print("COUNT6", label, result.returncode, t["Success"], len(t["Failed"] or []), flush=True)
                require(result.returncode == 0, "trial exit")
                r = evaluate(cfg, t)
                print("ROUND6", label, json.dumps(r), flush=True)
                require(not r["failures"], "resource gate")
            except (ValueError, KeyError, TypeError, IndexError) as error:
                print("STOP6", label, type(error).__name__, flush=True)
                bad.append(label)
    require(not bad, str(bad))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        experiment(Path(tmp))
