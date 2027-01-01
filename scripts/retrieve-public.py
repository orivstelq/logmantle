"""Recover only public diagnostic logs for matching builds in this repository."""
import hashlib
from http.client import HTTPSConnection
import json
import math
import os
from pathlib import Path
import re
import runpy
import sys
import tempfile
from urllib.parse import urlsplit

from trial_evidence import extract, unique

repo = "orivstelq/logmantle"
prefix = "/repos/"+repo+"/actions/"
audit = runpy.run_path("scripts/audit-trials.py")
require = audit["require"]
modes = ("steady-kill", "turnover-kill")
sizes, workers = (128, 1024, 16384), (1, 4, 16, 64)


def request(path, key, binary=False):
    headers = {"User-Agent": "logmantle-evidence-audit",
               "Authorization": "Bearer "+key, "Accept": "application/vnd.github+json"}
    api = HTTPSConnection("api.github.com", timeout=45)
    try:
        api.request("GET", prefix+path, headers=headers)
        response = api.getresponse()
        if not binary:
            require(response.status == 200, "job list unavailable")
            return json.loads(response.read(), object_pairs_hook=unique)
        require(response.status == 302, "job log unavailable")
        url = urlsplit(response.getheader("Location"))
    finally:
        api.close()
    require(url.scheme == "https" and url.port in (None, 443) and not url.username
            and not url.password and url.hostname.endswith(
                (".blob.core.windows.net", ".githubusercontent.com", ".github.com")),
            "unexpected log storage")
    # A new connection sends no credentials or cookies to the object store.
    download = HTTPSConnection(url.hostname, timeout=90)
    try:
        download.request("GET", url.path+"?"+url.query)
        response = download.getresponse()
        require(response.status == 200, "missing log")
        data = response.read(180_000_001)
        require(0 < len(data) <= 180_000_000, "invalid log size")
        return data
    finally:
        download.close()


def expected(job):
    if job == "timing":
        return ({f"{mode}-16-{phase}-0{suffix}" for mode in modes for phase in range(20)
                 for suffix in ("", "-tick100")} |
                {f"scheduled-16-{rate}-0" for rate in (10, 50, 100, 400, 1000)} |
                {f"sustained-{n}-0-{i}" for n in (1, 16) for i in range(5)})
    if job == "diagnostics (pairs)":
        return {f"paired-{arm}-{size}-{n}-{i}" for arm in ("voter", "sequence")
                for size in sizes for n in workers for i in range(5)}
    require(job == "endurance", "unplanned job")
    return {"soak"}


def recover(log, root, name, rev):
    plan = expected(name)
    manifest = extract(log, root)
    index = {v["evidence_id"]: k for k, v in manifest.items()}
    require(set(index) == plan and len(manifest) == len(plan), "raw set")
    record = {}
    for line in log.read_text().splitlines():
        line = re.sub(r"^\d{4}-\d\d-\d\dT\S+ ", "", line)
        if not line.startswith("{"):
            continue
        try:
            row = json.loads(line, object_pairs_hook=unique)
        except ValueError:
            continue
        label = row.get("id")
        if label in plan and ("exit" in row or label == "soak"):
            require(label not in record, "duplicate result")
            record[label] = row
    require(set(record) == plan, "result set")
    digest = hashlib.sha256("".join(sorted(k+" "+v+"\n" for k, v in index.items())).encode()).hexdigest()
    print(json.dumps(dict(verified_raw=len(index), manifest=digest, source=rev,
                          log_bytes=log.stat().st_size, release_credit=False)))
    invalid = []
    for label, sha in sorted(index.items()):
        row = record[label]
        t = audit["load"](root/sha)
        stats = dict(id=label, raw=sha, duration_ns=t["DurationNS"], success=t["Success"],
                     attempted=t["Attempts"], missed=t["Missed"], limited=t["CapacityLimited"],
                     warm=t["Warm"], unknown=t["Accounting"]["Unknown"])
        try:
            if name != "endurance":
                require(row["raw"] == sha and row["exit"] == 0 and row["state"] == "completed",
                        "unfinished")
            if name == "timing":
                stamp = "-tick100" if label.endswith("-tick100") else ""
                mode, num, phase, rep = label.removesuffix(stamp).rsplit("-", 3)
                require(row["source"] == rev and (t["Mode"], t["Size"], t["Producers"], t["Phase"]) ==
                        (mode, 1024, int(num), int(phase)), "timing identity")
                require(all(v["Diagnostics"]["TickMS"] == (100 if stamp else 50)
                            for v in t["After"]["Status"]), "tick")
                if mode in modes:
                    stats.update(read_ms=t["ReadNS"]/1e6, append_ms=t["NextAppendNS"]/1e6,
                                 probe_offset=t["RecoveredProbe"], retry=t["RetryOffset"],
                                 duplicate=t["RetryDuplicate"])
                if mode == "scheduled":
                    period = 10**9//int(phase)
                    skips = t["SlotMisses"] or []
                    busy = sum(m["AvailableNS"] > (m["Slot"]+1)*period for m in skips)
                    prep = sum(m.get("PreparedNS", 0) > 0 for m in skips)
                    stats.update(worker_busy=busy, wake_late=len(skips)-busy-prep,
                                 preparation_late=prep, rejected=t["Accounting"]["Rejected"],
                                 late=sum(x > 3*10**9 for x in t["LatencyNS"]))
            elif name == "diagnostics (pairs)":
                _, arm, size, num, rep = label.split("-")
                require((t["Mode"], t["Size"], t["Producers"]) ==
                        ("paired", int(size), int(num)), "pair identity")
            else:
                require(t["Mode"] == "soak", "wrong soak")
            values = sorted(t["LatencyNS"])
            stats["ms"] = [values[math.ceil(len(values)*q)-1]/1e6 for q in (.5, .95, .99, 1)]
            audit["rss"](t)
            metrics = audit["audit"](t, strict=name != "endurance")
            stats.update(rate=metrics["per_second"], peak_kib=metrics["peak_kib"],
                         worst=max(metrics["writes"]), local=metrics["local"],
                         removed=metrics["removed"], turns=metrics["turns"])
            require(not audit["gates"](metrics), "failed threshold")
        except (ValueError, TypeError, IndexError, KeyError, ArithmeticError) as exc:
            stats["invalid"] = type(exc).__name__
            invalid.append(label)
        print(json.dumps(stats, allow_nan=False, sort_keys=True))
    print(json.dumps(dict(invalid=invalid, release_credit=False)))
    return not invalid


def main():
    require(os.environ["GITHUB_REPOSITORY"] == repo and
            os.environ["RUNNER_ENVIRONMENT"] == "github-hosted", "runner")
    key = os.environ.pop("LOG_READER")
    run, attempt, rev = os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"], os.environ["GITHUB_SHA"]
    if sys.argv[1:] == ["--previous"]:
        sources = [("53127507648", "1", "053e7b4012a3bb9f1149d201e64cf9916bf3fad4")]
    elif sys.argv[1:] == ["--archive"]:
        sources = [("53127507648", "1", "053e7b4012a3bb9f1149d201e64cf9916bf3fad4"),
                   ("53128684911", "1", "41620952656aed77888a0ae22bf2aa4fbe69b745")]
    else:
        require(not sys.argv[1:], "unsupported study")
        sources = [(run, attempt, rev)]
    ok = True
    for run, attempt, rev in sources:
        jobs = request(f"runs/{run}/attempts/{attempt}/jobs?per_page=100", key)["jobs"]
        for name in ("timing", "diagnostics (pairs)", "endurance"):
            if name == "endurance" and sys.argv[1:] == ["--previous"]:
                continue
            try:
                job, = [j for j in jobs if j["name"] == name]
                require(job["head_sha"] == rev and str(job["run_id"]) == run and
                        str(job["run_attempt"]) == attempt and job["status"] == "completed"
                        and job["conclusion"] in ("success", "failure"), "unavailable job")
                job_id = int(job["id"])
                print(json.dumps(dict(job=job_id, name=name, run=run, attempt=attempt,
                                      conclusion=job["conclusion"])), flush=True)
                with tempfile.TemporaryDirectory() as tmp:
                    log = Path(tmp)/"job.log"
                    log.write_bytes(request(f"jobs/{job_id}/logs", key, True))
                    passed = recover(log, Path(tmp), name, rev)
                    ok = ok and passed and job["conclusion"] == "success"
            except Exception as exc:
                print(json.dumps(dict(job_name=name, unavailable=type(exc).__name__,
                                      line=exc.__traceback__.tb_lineno)))
                ok = False
    return int(not ok)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(json.dumps(dict(invalid=type(exc).__name__, release_credit=False)))
        sys.exit(1)
