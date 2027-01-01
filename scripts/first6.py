"""Independently read the durable first attempt. No current qualification credit."""
import hashlib
import json
import subprocess

from assess6 import evaluate, series
from inspect6 import inspect
from plan6 import git, plan, require, rows
from trial_evidence import unique

commit = "b1a6ff0c93d141c46359810171005de9c65c244c"
prefix = "docs/benchmarks/v2/records/53187343837/"


def read(name):
    return subprocess.check_output(["git", "show", commit+":"+prefix+name])


def main():
    require(git("rev-parse", commit+"^{tree}") == "b446b1c28d87483ed03dec048c68c24a9e689327",
            "historical evidence tree")
    index = json.loads(read("index.json"), object_pairs_hook=unique)
    require(len(index["parts"]) == 44 and len(index["shards"]) == 38, "manifest")
    files = set()
    for entry in index["shards"]:
        _, system, shard = entry["name"].split()
        require(system in ("ubuntu-24.04", "macos-15") and shard in plan["shards"], "shard")
        job = entry["job"]
        parts = [p for p in index["parts"] if p["job"] == job]
        if not parts:
            require(entry["conclusion"] == "cancelled" and not entry["retained"], "unexplained gap")
            print("FIRST6 unassigned", system, shard, job)
            continue
        blocks = []
        for i, part in enumerate(parts):
            data = read(f"{system}/{shard}.gz.{i:03d}")
            require(i == part["part"] and part["bytes"] == len(data)
                    and hashlib.sha256(data).hexdigest() == part["sha256"], "stored part")
            blocks.append(data)
        pairs = []
        cells = rows(shard)

        def report(label, t, exit_code):
            if exit_code:
                print("FIRST6 failed", system, label, t["Attempts"], t["Success"],
                      len(t["Failed"] or []), flush=True)
                return
            try:
                result = evaluate(cells[label], t)
            except (TypeError, ValueError, KeyError, IndexError) as exc:
                print("FIRST6 incomplete", system, label, type(exc).__name__)
                return
            pairs.append((cells[label], result))
            if not shard.startswith("compare"):
                print("PRIOR6", system, label, json.dumps(result))

        for _, label, sha, status in inspect(b"".join(blocks), index["identity"],
                                            system, shard, job, report, historical=True):
            require(sha not in files, "duplicate record")
            files.add(sha)
        if len(cells) == len(pairs):
            print("FIRST6", system, shard, len(pairs), json.dumps(series(shard, pairs)), flush=True)
    require(len(files) == 2*1921-6-120-3*107-227, "historical file count")
    print("FIRST6 verified", len(files), "historical records")


if __name__ == "__main__":
    main()
