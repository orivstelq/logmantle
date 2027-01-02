"""Verify retained public trial bytes. This cannot promote or credit any run."""
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import tempfile

from plan6 import plan, require, rows
from trial_evidence import extract, unique

root = Path("docs/benchmarks/v2/records")
shards = plan["shards"]
combined = {"native-load": shards[:7], "native-small": shards[7:15],
            "native-wide": shards[15:17], "native-bulk": shards[17:]}
candidate = "c163dcf585d9d387df6a6370901a3ff7e1cf59f1"


def parse(data):
    return json.loads(data, object_pairs_hook=unique)


def report(job, label, t):
    errors = t.get("Failed") or []
    observations = (t.get("Series") or [])+[t.get("Foreground", {}), t["After"]]
    gaps = [[o["AtNS"]-o.get("StartedNS", 0), o.get("StatusNS"),
             [n+1 for n, h in enumerate(o.get("StatusErrors", [])) if any(h)]]
            for o in observations if o.get("Errors")]
    print("INTERRUPTION6", job, label, json.dumps(dict(
          issued=t["Attempts"], success=t["Success"], warm=t["Warm"], elapsed=t["DurationNS"],
          stage=(t.get("Startup") or {}).get("Stage"), lifecycle=(t.get("ExtendedCheck") or {}).get("Stage"),
          status_errors=gaps[:3], missing=len(t.get("SampleFailures") or []), failures=len(errors),
          unresolved=sum(not f.get("ResolvedOffset") for f in errors),
          latest=[[v.get(k) for k in ("ID", "Term", "Leader", "Commit", "Applied", "Events")]
                  for v in ((t.get("Reconciliation") or [t["After"]])[-1])["Status"]],
          codes=[[f.get("Code"), f.get("LookupCode")] for f in errors[:2]],
          sync=[v.get("Diagnostics", {}).get("LastSlowSync") for v in t["After"]["Status"]])),
          flush=True)


def inventory(folder):
    index = parse((folder/"index.json").read_bytes())
    identity = index["identity"]
    require(identity["run"] == folder.name and identity["attempt"] == "1", "index identity")
    hashes, parts, total = set(), set(), 0
    for job in index["shards"]:
        kind, system, unit = job["name"].split()
        require(kind == "measure" and system in ("ubuntu-24.04", "ubuntu-26.04", "macos-15", "macos-26")
                and unit in [*shards, *combined], "unknown job")
        data = io.BytesIO()
        group = [p for p in index["parts"] if p["job"] == job["job"]]
        if not job["retained"]:
            require(not group and job["conclusion"] != "success", "unexplained absent bytes")
            print("ABSENT6", folder.name, job["job"], system, unit)
            continue
        for i, p in enumerate(group):
            require(p["shard"] == unit and p["part"] == i and p["system"] == system, "ordering")
            b = (folder/system/f"{unit}.gz.{i:03d}").read_bytes()
            require(0 < len(b) == p["bytes"] <= 4194304 and hashlib.sha256(b).hexdigest() == p["sha256"]
                    and p["sha"] not in parts, "stored bytes")
            parts.add(p["sha"])
            data.write(b)
            total += len(b)
        data.seek(0)
        with gzip.GzipFile(fileobj=data) as f:
            env = parse(f.readline(32768))
            require(all(env[k] == v for k, v in identity.items()) and env["job"] == job["job"]
                    and env["system"] == system and env["shard"] == unit, "header mismatch")
            for logical in combined.get(unit, [unit]):
                for label in rows(logical):
                    h = parse(f.readline(2048))
                    require(h["label"] == label and type(h["exit"]) is int and
                            type(h["size"]) is int and 0 < h["size"] < 160000000, "framing")
                    raw = f.read(h["size"])
                    sha = hashlib.sha256(raw).hexdigest()
                    require(len(raw) == h["size"] and sha == h["sha"] and sha not in hashes, "raw bytes")
                    hashes.add(sha)
                    if h["exit"]:
                        report(job["job"], label, parse(raw))
            require(not f.read(1), "trailing bytes")
    require(len(parts) == len(index["parts"]), "extra parts")
    print("READBACK6", folder.name, len(parts), total, len(hashes), flush=True)


def pending(token, run=53219524340, source=candidate):
    request = runpy.run_path("scripts/retrieve-public.py")["request"]
    jobs = request(f"runs/{run}/attempts/1/jobs?per_page=100", token)
    for j in jobs["jobs"]:
        if not j["name"].startswith("measure macos-26 ") or j["conclusion"] not in ("failure", "success"):
            continue
        require(j["head_sha"] == source and j["labels"] == ["macos-26"] and
                int(j["run_attempt"]) == 1, "job")
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            log = request(f"jobs/{j['id']}/logs", token, True)
            (folder/"log").write_bytes(log)
            manifest = extract(folder/"log", folder)
            for line in log.splitlines():
                if b"Z END6 " in line:
                    item = parse(line.split(b"Z END6 ", 1)[1])
                    sha = item["sha"]
                    require(manifest[sha]["evidence_id"] == item["label"], "row")
                    if item["label"].startswith("sustain-"):
                        t = parse((folder/sha).read_bytes())
                        print("PERIOD6", item["label"], t["Success"], t["DurationNS"],
                              t["Syncs"], t["RSSKiB"], [v.get("Diagnostics", {}).get("Groups")
                              for v in t["After"]["Status"]], flush=True)
                    if item["exit"]:
                        raw = (folder/sha).read_bytes()
                        require(hashlib.sha256(raw).hexdigest() == sha, "diagnostic digest")
                        report(j["id"], item["label"], parse(raw))


if __name__ == "__main__":
    token = os.environ.pop("LOG_READER")
    for path in sorted(root.glob("*/index.json")):
        inventory(path.parent)
    if not (root/"53219524340"/"index.json").exists():
        pending(token)
    elif not (root/"53270418914"/"index.json").exists():
        pending(token, 53270418914, "3ac3f28ff15bc0810344d1b724e4b998c6532a7f")
