"""Two unthrottled arms on one machine. Diagnostic boundary observations."""
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import tempfile

audit = runpy.run_path("scripts/audit-trials.py")
require = audit["require"]


def main():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        for binary, package in (("voter", "./cmd/logmantle"), ("driver", "./tools/benchmark")):
            subprocess.run(["go", "build", "-trimpath", "-buildvcs=false", "-o",
                            root/binary, package], check=True)
            print(binary, hashlib.sha256((root/binary).read_bytes()).hexdigest())
        for workers in (1, 64):
            for short in ((False, True) if workers == 1 else (True, False)):
                label = f"boundary-{workers}-{int(short)}"
                path = root/label
                command = [root/"driver", "-trial", "paired", "-size", "16384",
                           "-producers", str(workers), "-binary", root/"voter",
                           "-append-batch-size", "8", "-packed-snapshots"]
                with path.open("xb") as output:
                    code = subprocess.run(command+(["-supplement-512"] if short else []),
                                          stdout=output).returncode
                t = audit["load"](path)
                total = t["Warm"]+t["Success"]
                print(json.dumps(dict(id=label, exit=code, raw=hashlib.sha256(path.read_bytes()).hexdigest(),
                                      success=t["Success"], warm=t["Warm"], elapsed=t["DurationNS"],
                                      charged=total*16384, limited=t["CapacityLimited"],
                                      release_credit=False)), flush=True)
                require(not code and not t["Failed"] and total <= 1920 and
                        t["WarmNS"] >= 2*10**9 and not t["InvalidOffsets"] and
                        t["Supplement"] is short, "bad boundary")
                audit["rss"](t)
                if short:
                    require(t["Success"] == 512 and not t["CapacityLimited"], "supplement")
                else:
                    require((total == 1920 and t["CapacityLimited"]) or
                            (t["DurationNS"] >= 30*10**9 and not t["CapacityLimited"]), "guard")


if __name__ == "__main__":
    main()
