"""Public synthetic workload output only. Never read private evidence here."""
import base64
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
import time

labels = set("""short paired sustained scheduled large steady-kill turnover-kill window soak
    ready launch operator-ready client-construction policy authenticated-fetch warmup
    receipt rejected unknown acknowledged complete lag transfer online offline restore cold""".split())


def approved(v, field=""):
    if isinstance(v, dict):
        return all(re.fullmatch(r"[A-Za-z0-9_]{1,64}", k) and approved(x, k)
                   for k, x in v.items())
    if isinstance(v, list):
        return all(approved(x, field) for x in v)
    if isinstance(v, str):
        return (not v or v in labels or
                (field == "FirstSampleError" and v == "missing or invalid ps sample") or
                (field in ("Online", "Offline", "Restored") and
                 re.fullmatch("[0-9a-f]{64}", v)) or
                (field == "ProbeOutcome" and re.fullmatch(
                    r"unknown_mutation(: rpc error: code = (Unavailable|Canceled|DeadlineExceeded)"
                    r" desc = (mutation outcome unknown|context canceled|context deadline exceeded|"
                    r"error reading from server: EOF|EOF))?", v)))
    return v is None or (type(v) in (int, float, bool) and math.isfinite(v))


def unique(pairs):
    if len(dict(pairs)) != len(pairs):
        raise ValueError("repeated field")
    return dict(pairs)


def emit(label, path):
    if os.getenv("GITHUB_REPOSITORY") != "orivstelq/logmantle" or os.getenv("RUNNER_ENVIRONMENT") != "github-hosted":
        raise ValueError("expected hosted diagnostic")
    if not re.fullmatch("[A-Za-z0-9_-]{1,100}", label):
        raise ValueError("unexpected trial")
    raw = Path(path).read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    try:
        clean = approved(json.loads(raw, object_pairs_hook=unique))
    except (ValueError, OverflowError):
        clean = False
    if not clean:
        print(json.dumps(dict(withheld=label, sha256=sha, reason="outside public schema")), flush=True)
        return False
    data = base64.b64encode(gzip.compress(raw, compresslevel=6, mtime=0))
    if gzip.decompress(base64.b64decode(data, validate=True)) != raw:
        raise ValueError("lossy encoding")
    print(json.dumps(dict(evidence_id=label, sha256=sha, size=len(raw),
                          encoded_sha256=hashlib.sha256(data).hexdigest(),
                          chunks=(len(data)+2999)//3000)), flush=True)
    # The child has already exited. Keep each log record below a
    # single pipe write and bound bursts during evidence transfer.
    for i in range(0, len(data), 3000):
        if i and i % 120000 == 0:
            sys.stdout.flush()
            time.sleep(.04)
        print(f"TRIAL5 {sha} {i//3000} {data[i:i+3000].decode('ascii')}", flush=True)
    sys.stdout.flush()
    return True


def extract(log, dest):
    manifest, parts = {}, {}
    for line in Path(log).read_text().replace("\ufeff", "").splitlines():
        line = re.sub(r"^\d{4}-\d\d-\d\dT\S+ ", "", line)
        if line.startswith('{"evidence_id":'):
            record = json.loads(line, object_pairs_hook=unique)
            key = record["sha256"]
            if not re.fullmatch("[0-9a-f]{64}", key) or key in manifest:
                raise ValueError("bad identity")
            manifest[key], parts[key] = record, []
        elif line.startswith("TRIAL5 "):
            _, key, seq, text = line.split()
            if int(seq) != len(parts[key]):
                raise ValueError("chunk order")
            parts[key].append(text)
        elif line.startswith('{"withheld":'):
            raise ValueError("incomplete public material")
    if not manifest:
        raise ValueError("empty log")
    for key, record in manifest.items():
        data = "".join(parts[key]).encode("ascii")
        if len(parts[key]) != record["chunks"] or hashlib.sha256(data).hexdigest() != record["encoded_sha256"]:
            raise ValueError("incomplete transport")
        raw = gzip.decompress(base64.b64decode(data, validate=True))
        if len(raw) != record["size"] or hashlib.sha256(raw).hexdigest() != key:
            raise ValueError("raw mismatch")
        with (Path(dest)/key).open("xb") as output:
            output.write(raw)
    return manifest


if __name__ == "__main__":
    print(json.dumps(extract(*sys.argv[1:]), sort_keys=True))
