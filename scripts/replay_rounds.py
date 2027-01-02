"""Recheck unscored same-machine controls, including unsuccessful arms."""
import json
import os
from pathlib import Path
import statistics
import tempfile

from assess6 import evaluate
from decision6 import request
from plan6 import audit, cell, require
from trial_evidence import extract


def read(job, token, count):
    periods = [16, 1, 400, 1000, 1, 16, 16, 1, 1, 16, 16, 1]
    if count == 6:
        periods[4] = 16
    data = request(f"jobs/{job['id']}/logs", token, True)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)
        (path/"log").write_bytes(data)
        manifest = extract(path/"log", path)
        expected = [f"round-{i}-{arm}" for i in range(count)
                    for arm in (("old", "new") if i % 2 == 0 else ("new", "old"))]
        require(expected == [v["evidence_id"] for v in manifest.values()], "control inventory")
        values = {}
        for label, sha in zip(expected, manifest):
            _, i, arm = label.split("-")
            load = periods[int(i)]
            cfg = cell("scheduled", phase=load) if load >= 400 else cell("sustained", load)
            raw = audit["load"](path/sha)
            try:
                v = evaluate(cfg, raw)
            except (KeyError, ValueError, TypeError, IndexError):
                print("INTERRUPTED6", job["id"], label, sha, raw["Success"], flush=True)
                raise
            print("PAIR6", job["id"], label, load, sha, json.dumps(v), flush=True)
            if load <= 16:
                values.setdefault((arm, load), []).append(v["ms"][1] if load == 1 else v["rate"])
        for key, samples in values.items():
            print("MEDIAN6", job["id"], *key, statistics.median(samples), flush=True)


def main():
    token = os.environ.pop("LOG_READER")
    failures = []
    for run, source, n in (("53237225872", "1dfc4a43de3275c8f27971f881bb454e689e82c8", 6),
                           (os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_SHA"], 12)):
        response = request(f"runs/{run}/attempts/1/jobs?per_page=100", token)
        for label in ("ubuntu-26.04", "macos-26"):
            job, = [j for j in response["jobs"] if j["name"] == f"admission ({label})"]
            require(job["head_sha"] == source and job["labels"] == [label], "identity")
            try:
                read(job, token, n)
                require(job["conclusion"] == "success", "control exit")
            except Exception as exc:
                print("INCOMPLETE6", job["id"], type(exc).__name__, flush=True)
                failures.append(job["id"])
    require(not failures, str(failures))


if __name__ == "__main__":
    main()
