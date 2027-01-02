"""Generate the reference manifest offline. Does not start a workload."""
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import sys

gate = runpy.run_path(str(Path(__file__).with_name("evaluate-candidate.py")))


def revision(ref):
    return subprocess.check_output(["git", "rev-parse", ref], text=True).strip()


def arguments(spec):
    label = spec["id"]
    command = ["-trial", spec["Mode"], "-size", str(spec["Size"]),
               "-producers", str(spec["Producers"]), "-append-batch-size", str(spec["Batch"])]
    if spec["Phase"]:
        command.extend(["-phase", str(spec["Phase"])])
    if spec["WindowMiB"]:
        command.extend(["-window-mib", str(spec["WindowMiB"])])
    if spec["WindowMiB"] >= 64:
        command.extend(["-packed-snapshots", "-extended-window"])
    if label.endswith("-c4"):
        command.append("-packed-snapshots")
    if label.startswith("supplement-"):
        command.append("-supplement-512")
    return command


def main(folder, machine):
    root = Path(folder)
    source, tree = revision("HEAD"), revision("HEAD^{tree}")
    sources = dict(gate["matrix"]["sources"], c5=(source, tree))
    binaries = {}
    for arm, (rev, expected) in sources.items():
        if revision(rev+"^{tree}") != expected:
            raise ValueError("wrong source")
        binaries[rev] = gate["file_hash"](root/(arm+"-voter"))
    for arm in ("c2", "c5"):
        binaries[arm] = gate["file_hash"](root/(arm+"-driver"))
    plan = gate["frozen_plan"](source, tree, machine, binaries)
    gate["validate_plan"](plan)
    data = json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()
    freeze = hashlib.sha256(data).hexdigest()
    with (root/freeze).open("xb") as out:
        out.write(data)
    names = {rev: name for name, (rev, _) in sources.items()}
    with (root/"commands.jsonl").open("x") as out:
        for spec in plan["trials"]:
            voter = names[spec["source"]]+"-voter"
            driver = "c2-driver" if spec["id"].startswith(("original-", "matched-")) else "c5-driver"
            print(json.dumps(dict(id=spec["id"], argv=["./"+driver, "-binary", "./"+voter,
                                                        *arguments(spec)])), file=out)
    print(freeze)


if __name__ == "__main__":
    main(*sys.argv[1:])
