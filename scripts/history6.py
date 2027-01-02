"""Verify published historical commitments without granting new credit."""
import base64
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import runpy

from trial_evidence import unique

client = runpy.run_path("scripts/retrieve-public.py")
request = client["request"]
require = client["require"]
root = Path("docs/benchmarks/v2")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read(job, token, raw):
    data = request(f"jobs/{job}/logs", token, True)
    records, parts, metadata = [], {}, {}
    for line in data.decode().replace("\ufeff", "").splitlines():
        line = re.sub(r"^\d{4}-\d\d-\d\dT\S+\s+", "", line)
        if line.startswith("TRIAL5 ") and raw:
            _, sha, n, fragment = line.split()
            seq = parts.setdefault(sha, [])
            require(len(seq) == int(n), "chunk")
            seq.append(fragment)
        # Both older endurance drivers ran sha256sum before printing
        # their summary. Bind only the generated observations file.
        if not raw and job in (164466444534, 164481918998):
            match = re.fullmatch(r"([0-9a-f]{64})  [^ ]+/observations\.json", line)
            if match:
                records.append(("soak", match[1]))
        if not line.startswith("{"):
            continue
        try:
            row = json.loads(line, object_pairs_hook=unique)
        except ValueError:
            continue
        if raw and "evidence_id" in row:
            require(row["sha256"] not in metadata, "repeated raw")
            metadata[row["sha256"]] = row
        if not raw and "id" in row and ("raw" in row or "evidence" in row):
            records.append((row["id"], row.get("raw", row.get("evidence"))))
    if raw:
        require(set(parts) == set(metadata), "incomplete bundle")
        for sha, meta in metadata.items():
            wire = "".join(parts[sha]).encode("ascii")
            require(len(parts[sha]) == meta["chunks"] and digest(wire) == meta["encoded_sha256"],
                    "incomplete encoding")
            record = gzip.decompress(base64.b64decode(wire, validate=True))
            require(len(record) == meta["size"] and digest(record) == sha, "changed bytes")
            records.append((meta["evidence_id"], sha))
    require(len(records) == len({k for k, _ in records}), "repeated label")
    return records


def main():
    token = os.environ.pop("LOG_READER")
    prior = [j for p in ("hosted-index", "continuation-index")
             for j in json.loads((root/(p+".json")).read_bytes())["jobs"]]
    complete = True
    total = 0
    for item in prior:
        job = item["job"]
        try:
            rows = read(job, token, False)
            data = "".join(sorted(k+" "+h+"\n" for k, h in rows)).encode()
            require(len(rows) == item["records"] and digest(data) == item["id_hash_sha256"], "index")
            total += len(rows)
        except Exception as error:
            print("HISTORY4", job, type(error).__name__, flush=True)
            complete = False
    print("HISTORY4 commitments", total, flush=True)
    for run, (amount, sha) in json.loads((root/"cycle-5-index.json").read_bytes()).items():
        data = []
        jobs = request(f"runs/{run}/attempts/1/jobs?per_page=100", token)["jobs"]
        for j in jobs:
            if j["conclusion"] not in ("success", "failure"):
                continue
            try:
                rows = read(j["id"], token, True)
                data.extend(f'{run} 1 {j["id"]} {k} {h}\n' for k, h in rows)
            except Exception as error:
                print("HISTORY5", j["id"], type(error).__name__, flush=True)
                complete = False
        actual = digest("".join(sorted(data)).encode())
        print("HISTORY5", run, len(data), actual, flush=True)
        complete = complete and len(data) == amount and actual == sha
    require(complete, "historical gaps remain")


if __name__ == "__main__":
    main()
