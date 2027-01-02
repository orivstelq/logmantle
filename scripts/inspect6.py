"""Replay an ordered, reviewed evidence inventory without project write access."""
import base64
import gzip
import hashlib
from http.client import HTTPSConnection
import io
import json
import os
import re
import sys

from plan6 import plan, provenance, placements, require, rows
from trial_evidence import approved, unique


def download(part, key):
    sha = part["sha"]
    require(re.fullmatch("[0-9a-f]{40}", sha), "blob ID")
    headers = {"User-Agent": "logmantle-evidence-reader"}
    if key:
        headers["Authorization"] = "Bearer "+key
    api = HTTPSConnection("api.github.com", timeout=120)
    try:
        api.request("GET", "/repos/orivstelq/logmantle/git/blobs/"+sha, headers=headers)
        response = api.getresponse()
        require(response.status == 200, "stored part unavailable")
        data = base64.b64decode(json.loads(response.read(7_000_000))["content"])
        require(len(data) == part["bytes"] and 0 < len(data) <= 4*1024**2 and
                hashlib.sha256(data).hexdigest() == part["sha256"], "stored part digest")
        return data
    finally:
        api.close()


def inspect(data, identity, system, shard, job, report=None, *, historical=False):
    platforms = plan["platforms"]
    if historical:
        require(report is not None and identity["run"] in ("53187343837", "53204285680"),
                "unrecognized prior inventory")
        platforms = {"ubuntu-24.04": "linux/amd64", "macos-15": "darwin/arm64"}
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as src:
        env = json.loads(src.readline(32768), object_pairs_hook=unique)
        require(all(env[k] == v for k, v in identity.items()) and env["system"] == system
                and env["host"]["platform"] == platforms[system] and env["version"] == 6
                and env["job"] == job and env["shard"] == shard, "archive source")
        if not historical:
            require(env.get("provenance") == provenance(shard), "verifier or workload mismatch")
        for label in rows(shard):
            h = json.loads(src.readline(2048), object_pairs_hook=unique)
            require(h["label"] == label and type(h["exit"]) is int and type(h["size"]) is int
                    and 0 < h["size"] < 160_000_000, "archive framing")
            raw = src.read(h["size"])
            require(len(raw) == h["size"] and hashlib.sha256(raw).hexdigest() == h["sha"]
                    and approved(json.loads(raw, object_pairs_hook=unique)), "archive bytes")
            if report is not None:
                report(label, json.loads(raw, object_pairs_hook=unique), h["exit"])
            yield job, label, h["sha"], h["exit"]
        require(src.read(1) == b"", "trailing data")


def recover(parts, identity, system, key):
    items = [v for v in parts if v["system"] == system]
    require({v["shard"] for v in items} == set(placements(system)), "missing retained shard")
    for shard in placements(system):
        group = [v for v in items if v["shard"] == shard]
        require([v["part"] for v in group] == list(range(len(group))) and
                len({v["job"] for v in group}) == 1, "piece order")
        data = b"".join(download(v, key) for v in group)
        yield from inspect(data, identity, system, shard, group[0]["job"])


if __name__ == "__main__":
    with open(sys.argv[1], "rb") as src:
        index = json.load(src, object_pairs_hook=unique)
    for system in plan["platforms"]:
        for row in recover(index["parts"], index["identity"], system, os.getenv("LOG_READER")):
            print(system, *row)
