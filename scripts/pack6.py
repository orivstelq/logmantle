"""Stage public workload bytes as unreferenced Git blobs. Never update refs."""
import base64
import gzip
import hashlib
from http.client import HTTPSConnection
import json
import os
from pathlib import Path
import re
import tempfile
import time

from decision6 import parse, request
from plan6 import audit, contract, git, plan, provenance, placements, require, rows
from trial_evidence import approved, extract, unique


def blob(data, key):
    expected = hashlib.sha1(b"blob %d\0" % len(data)+data).hexdigest()
    url = "/repos/orivstelq/logmantle/git/blobs"
    for method in ("POST", "GET"):
        connection = HTTPSConnection("api.github.com", timeout=120)
        try:
            payload = None
            if method == "POST":
                payload = json.dumps(dict(content=base64.b64encode(data).decode(), encoding="base64"))
            connection.request(method, url if payload else url+"/"+expected, payload,
                               {"User-Agent": "logmantle-retention", "Content-Type": "application/json",
                                "Authorization": "Bearer "+key})
            response = connection.getresponse()
            require(response.status == (201 if payload else 200), "blob API "+str(response.status))
            obj = json.loads(response.read())
            require(obj["sha"] == expected, "Git blob mismatch")
            if method == "GET":
                require(base64.b64decode(obj["content"]) == data, "independent readback")
        finally:
            connection.close()
    return dict(sha=expected, sha256=hashlib.sha256(data).hexdigest(), bytes=len(data))


def prepare(root, job, system, shard, key):
    log = root/"log"
    data = request(f"jobs/{job['id']}/logs", key, True)
    log.write_bytes(data)
    manifest = extract(log, root)
    cells = rows(shard)
    env, = parse(data.decode(), "ENV6 ")
    require(env["source"] == os.environ["GITHUB_SHA"] and env["protocol"] == contract()
            and env["tree"] == git("rev-parse", "HEAD^{tree}") and env["shard"] == shard
            and env["run"] == os.environ["GITHUB_RUN_ID"]
            and env["attempt"] == os.environ["GITHUB_RUN_ATTEMPT"]
            and env["host"]["platform"] == plan["platforms"][system], "identity")
    require(all(re.fullmatch(r"[a-z0-9-]+", k) and re.fullmatch("[0-9a-f]{64}", v)
                for k, v in env["binaries"].items()), "executable identity")
    require(all(re.fullmatch(r"[-a-zA-Z0-9() @+.,_:/]+", str(v)) and len(str(v)) <= 160
                for v in env["host"].values()), "host fields")
    guard, = [json.loads(line[line.index("{"):], object_pairs_hook=unique)
              for line in data.decode().splitlines() if 'Z {"source":' in line and '"filesystem":' in line]
    require(re.fullmatch("[a-zA-Z0-9_/-]{1,40}", guard["filesystem"]), "filesystem")
    public = dict(job=job["id"], system=system, shard=shard, source=env["source"], tree=env["tree"],
                  version=6, run=env["run"], attempt=env["attempt"], protocol=env["protocol"],
                  provenance=provenance(shard), host=env["host"], binaries=env["binaries"],
                  filesystem=guard["filesystem"])
    ends = {r["label"]: r for r in parse(data.decode(), "END6 ")}
    archive = root/"rows.gz"
    with archive.open("xb") as out, gzip.GzipFile(filename="", fileobj=out, mode="wb",
                                                   mtime=0, compresslevel=5) as dest:
        dest.write(json.dumps(public, sort_keys=True).encode()+b"\n")
        for sha, metadata in manifest.items():
            label = metadata["evidence_id"]
            require(label in cells and ends[label]["sha"] == sha and type(ends[label]["exit"]) is int
                    and approved(audit["load"](root/sha)), "row")
            raw = (root/sha).read_bytes()
            dest.write(json.dumps(dict(label=label, sha=sha, size=len(raw),
                                       exit=ends[label]["exit"]), sort_keys=True).encode()+b"\n")
            dest.write(raw)
    return archive


def main():
    key = os.environ.pop("BLOB_WRITER")
    require(os.environ["GITHUB_REPOSITORY"] == "orivstelq/logmantle"
            and os.environ["GITHUB_EVENT_NAME"] == "push"
            and os.environ["GITHUB_REF"] == "refs/heads/release/v2.0.0"
            and os.environ["GITHUB_SHA"] == git("rev-parse", "HEAD"), "scope")
    run, attempt = os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"]
    jobs = request(f"runs/{run}/attempts/{attempt}/jobs?per_page=100", key)
    by_name = {j["name"]: j for j in jobs["jobs"]}
    require(len(by_name) == jobs["total_count"], "job inventory")
    total, failures = 0, []
    for system in plan["platforms"]:
        for shard in placements(system):
            try:
                job = by_name[f"measure {system} {shard}"]
                require(job["head_sha"] == os.environ["GITHUB_SHA"] and
                        job["status"] == "completed" and job["labels"] == [system], "job identity")
                with tempfile.TemporaryDirectory() as tmp:
                    path = prepare(Path(tmp), job, system, shard, key)
                    total += path.stat().st_size
                    require(total < 768*1024**2, "evidence budget")
                    with path.open("rb") as stream:
                        i = 0
                        while data := stream.read(4*1024**2):
                            record = blob(data, key)
                            print("BLOB6", json.dumps(dict(record, system=system, shard=shard,
                                                        part=i, job=job["id"])), flush=True)
                            time.sleep(1)
                            i += 1
            except Exception as exc:
                failures.append((system, shard))
                print("INCOMPLETE6", system, shard, type(exc).__name__,
                      str(exc)[:80] if isinstance(exc, ValueError) else "", flush=True)
    require(not failures, "unstaged shards "+str(failures))


if __name__ == "__main__":
    main()
