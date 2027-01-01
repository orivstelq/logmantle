"""Combine authenticated job results. No repository writes or promotion."""
import hashlib
import json
import os

from decision6 import bound, parse, request
from inspect6 import recover
from plan6 import contract, git, plan, placements, require, rows


def main():
    key = os.environ.pop("LOG_READER")
    source, tree = git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
    run, attempt = os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"]
    identity = dict(source=source, tree=tree, run=run, attempt=attempt, protocol=contract())
    require(os.environ["GITHUB_SHA"] == source and os.environ["GITHUB_EVENT_NAME"] == "push"
            and os.environ["GITHUB_REF"] == "refs/heads/release/v2.0.0", "context")
    response = request(f"runs/{run}/attempts/{attempt}/jobs?per_page=100", key)
    jobs = {j["name"]: j for j in response["jobs"]}
    require(len(jobs) == response["total_count"], "incomplete inventory")
    for name in ("contract", "compatibility", "evidence"):
        bound(jobs[name], identity, "ubuntu-26.04")
    archives = request(f"jobs/{jobs['evidence']['id']}/logs", key, True).decode()
    parts = list(parse(archives, "BLOB6 "))
    require({part["system"] for part in parts} == set(plan["platforms"]), "retention inventory")
    for system, name, native in (("ubuntu-26.04", "linux", "verify"), ("macos-26", "mac", "darwin")):
        replay = jobs["replay_"+name]
        for job in [replay, jobs[native], jobs[f"formats ({system})"], jobs[f"capacity ({system})"]]:
            bound(job, identity, system)
        data = request(f"jobs/{replay['id']}/logs", key, True).decode()
        result, = parse(data, "REPLAY6 ")
        evidence = list(parse(data, "ROW6 "))
        expected = []
        for shard in placements(system):
            job = jobs[f"measure {system} {shard}"]
            bound(job, identity, system)
            expected.extend((job["id"], label) for label in rows(shard))
        require(expected == [(r["job"], r["label"]) for r in evidence], "wrong replay")
        raw = list(recover(parts, identity, system, key))
        require(raw == [(r["job"], r["label"], r["sha"], 0) for r in evidence],
                "retained bytes differ from independently evaluated set")
        hashes = [r["sha"] for r in evidence]
        require(result == dict(identity, mode="full", system=system, count=len(expected),
                               index=hashlib.sha256("\n".join(hashes).encode()).hexdigest()),
                "incomplete digest")
        print("NATIVE6", json.dumps(result))
    print("Native gates complete. Require durable evidence, PR CI, review and merge tree checks.")


if __name__ == "__main__":
    main()
