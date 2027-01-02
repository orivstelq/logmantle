"""Version 6. Only authenticated jobs for this exact push can enter the decision."""
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import sys
import tempfile

import assess6
from plan6 import audit, contract, digest, git, plan, placements, require, rows, workloads
import reuse6
import run6
from trial_evidence import approved, extract, unique

request = runpy.run_path("scripts/retrieve-public.py")["request"]


def bound(job, identity, label):
    require(job["head_sha"] == identity["source"] and str(job["run_id"]) == identity["run"]
            and str(job["run_attempt"]) == identity["attempt"] and job["labels"] == [label]
            and job["status"] == "completed" and job["conclusion"] == "success",
            "missing, stale or unsuccessful job")


def parse(log, marker):
    for line in log.splitlines():
        line = re.sub(r"^\d{4}-\d\d-\d\dT\S+\s+", "", line.lstrip("\ufeff"))
        if line.startswith(marker):
            yield json.loads(line[len(marker):], object_pairs_hook=unique)


def check_env(env, expected, system, binaries):
    require(set(env) == set(expected) | {"host", "binaries"} and
            all(env[k] == v for k, v in expected.items()) and env["version"] == 6,
            "protocol or revision")
    host = env["host"]
    require(host["platform"] == plan["platforms"][system] and host["go"] == plan["go"]
            and host["procs"] == 3 and host["ram"] > 0 and host["free"] >= 2_000_000_000
            and host["kernel"] and host["cpu"] and host["image"], "host")
    require(env["binaries"] == binaries and all(re.fullmatch("[0-9a-f]{64}", h)
            for h in binaries.values()), "binary or driver digest")


def inventory(cells, starts, ends, manifest):
    require(starts == [dict(label=k, cell=c) for k, c in cells.items()], "wrong plan")
    require([row["label"] for row in ends] == list(cells) ==
            [r["evidence_id"] for r in manifest.values()] and
            [row["sha"] for row in ends] == list(manifest), "wrong raw set")


def extended_target(t):
    views = [t["Before"], t["After"]]
    views.extend(t["ExtendedCheck"][k] for k in ("Rejoin", "BeforeCold", "Cold"))
    require(all(len(o["Status"]) == 3 and all(v["Diagnostics"]["MemoryTarget"] == 52*1024**2
                for v in o["Status"]) for o in views), "extended runtime target")


def read_shard(root, log, identity, system, shard, builds, job):
    path = root/"log"
    path.write_bytes(log)
    data = log.decode()
    env, = parse(data, "ENV6 ")
    cells = rows(shard)
    binaries = {k: builds[k] for c in cells.values() for k in
                (c["arm"]+"-voter", c["driver"]+"-driver")}
    check_env(env, dict(identity, version=6, shard=shard), system, binaries)
    print("HOST6", job, json.dumps(env, sort_keys=True), flush=True)
    manifest = extract(path, root)
    ends = list(parse(data, "END6 "))
    inventory(cells, list(parse(data, "BEGIN6 ")), ends, manifest)
    pairs, issues, checksums = {}, [], []
    for item in ends:
        sha, label = item["sha"], item["label"]
        try:
            require(digest(root/sha) == sha, "trial digest")
            t = audit["load"](root/sha)
            require("synthetic" not in t and approved(t), "unapproved data")
            if type(item["exit"]) is not int or item["exit"] != 0:
                errors = t["Failed"] or []
                print("STOP6", json.dumps(dict(label=label, calls=t["Attempts"], success=t["Success"],
                      elapsed=t["DurationNS"], phase=t["Startup"]["Stage"],
                      warm=t["Warm"], status_ns=[o.get("StatusNS") for o in t["Series"] or []
                                                  if o["Errors"]][:3],
                      lifecycle=t["ExtendedCheck"]["Stage"], errors=len(errors),
                      unresolved=sum(not f["ResolvedOffset"] for f in errors),
                      longest=[s.get("Diagnostics", {}).get("LongestSlowSync")
                               for s in t["After"]["Status"]],
                      sync=[s.get("Diagnostics", {}).get("LastSlowSync")
                            for s in t["After"]["Status"]])),
                      flush=True)
                raise ValueError("nonzero driver")
            result = assess6.evaluate(cells[label], t)
            if cells[label]["window"] > 32:
                extended_target(t)
            pairs[label] = (cells[label], result)
            checksums.append(sha)
            print("ROW6", json.dumps(dict(label=label, sha=sha, job=job, result=result),
                                     allow_nan=False, sort_keys=True), flush=True)
            if result["failures"]:
                issues.append(label)
        except (KeyError, IndexError, ValueError, ArithmeticError, TypeError) as exc:
            print("INVALID6", label, sha, type(exc).__name__, str(exc)[:100], flush=True)
            issues.append(label)
    for key in workloads(shard):
        group = rows(key)
        if any(label not in pairs for label in group):
            print("MISSING6", key, [label for label in group if label not in pairs], flush=True)
            continue
        stats, failures = assess6.series(key, [pairs[label] for label in group])
        print("SERIES6", key, json.dumps(stats), [k for k in group if k in issues],
              failures, flush=True)
        issues.extend(failures)
    require(len(pairs) == len(cells), "incomplete rows")
    require(not issues, "binding measurement")
    return checksums


def capacity(log):
    meta, = parse(log, "BLOCK6 ")
    require(meta["tolerance"] == reuse6.NOISE and abs(meta["background"]) <= reuse6.NOISE,
            "calibration")
    reuse6.verify(list(parse(log, "CAPACITY6 ")), meta["block"])


def archive(log, identity, system, binary):
    meta, = [json.loads(line[line.index("{"):], object_pairs_hook=unique)
             for line in log.splitlines() if 'Z {"archive_sha256":' in line]
    require(all(meta[k] == identity[k] for k in ("source", "tree", "run", "attempt"))
            and meta["subject"] == "logmantle-v2.0.0-"+plan["platforms"][system].replace("/", "-")+".tar.gz"
            and meta["recipe_sha256"] == digest(Path("tools/release/main.go"))
            and meta["members"]["logmantle"] == binary and len(meta["members"]) == 13
            and re.fullmatch("[0-9a-f]{64}", meta["archive_sha256"]), "archive")
    print("ASSET6", json.dumps(meta, sort_keys=True))


def main(system, mode):
    token = os.environ.pop("LOG_READER")
    require(os.environ["GITHUB_EVENT_NAME"] == "push" and os.environ["GITHUB_REF"] ==
            "refs/heads/release/v2.0.0" and os.environ["GITHUB_REPOSITORY"] == "orivstelq/logmantle"
            and mode in ("full", "check") and git("rev-parse", "HEAD") == os.environ["GITHUB_SHA"],
            "ineligible context")
    identity = dict(source=os.environ["GITHUB_SHA"], tree=git("rev-parse", "HEAD^{tree}"),
                    run=os.environ["GITHUB_RUN_ID"], attempt=os.environ["GITHUB_RUN_ATTEMPT"],
                    protocol=contract())
    run = identity["run"]
    jobs = request(f"runs/{run}/attempts/{identity['attempt']}/jobs?per_page=100", token)
    by_name = {j["name"]: j for j in jobs["jobs"]}
    require(len(by_name) == len(jobs["jobs"]) == jobs["total_count"], "jobs")
    shards = placements(system) if mode == "full" else ["check"]
    cells = {k: c for shard in shards for k, c in rows(shard).items()}
    with tempfile.TemporaryDirectory() as path:
        hashes = run6.build(Path(path), cells)
    failures, checksums = [], []
    for shard in shards:
        try:
            job = by_name[f"measure {system} {shard}"]
            data = request(f"jobs/{job['id']}/logs", token, True)
            with tempfile.TemporaryDirectory() as folder:
                checksums.extend(read_shard(Path(folder), data, identity, system, shard, hashes, job["id"]))
            bound(job, identity, system)
        except Exception as exc:
            print("HOLD6", shard, type(exc).__name__, str(exc)[:120] if isinstance(exc, ValueError) else "",
                  flush=True)
            failures.append(shard)
    if mode == "full":
        for key in (f"capacity ({system})", "verify" if system == "ubuntu-26.04" else "darwin"):
            try:
                job = by_name[key]
                bound(job, identity, system)
                log = request(f"jobs/{job['id']}/logs", token, True).decode()
                if key.startswith("capacity"):
                    capacity(log)
                else:
                    archive(log, identity, system, hashes["c6-voter"])
            except Exception as exc:
                print("HOLD6", key, type(exc).__name__, flush=True)
                failures.append(key)
    require(not failures and len(set(checksums)) == len(checksums) == len(cells),
            "failed or incomplete shards "+str(failures))
    print("REPLAY6", json.dumps(dict(identity, system=system, mode=mode, count=len(checksums),
                                    index=hashlib.sha256("\n".join(checksums).encode()).hexdigest())))


if __name__ == "__main__":
    main(*sys.argv[1:])
