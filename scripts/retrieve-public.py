"""Recover only public diagnostic logs for matching builds in this repository."""
import base64
import gzip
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

from trial_evidence import approved, unique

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


def expected(job, historical):
    if job == "extended":
        return {f"window-128-packed-{rep}{suffix}" for rep in range(4)
                for suffix in ("", "-reread")}
    if job == "timing":
        return ({f"{mode}-16-{phase}-0{suffix}" for mode in modes for phase in range(20)
                 for suffix in (("", "-tick100") if historical else ("", "-tick50", "-tick100"))} |
                {f"scheduled-16-{rate}-0" for rate in (10, 50, 100, 400, 1000)} |
                {f"sustained-{n}-0-{i}" for n in (1, 16) for i in range(5)})
    if job == "diagnostics (pairs)":
        return {f"paired-{arm}-{size}-{n}-{i}" for arm in ("voter", "sequence")
                for size in sizes for n in workers for i in range(5)}
    require(job == "endurance", "unplanned job")
    return {"soak"}


def timing_identity(row, rev, run):
    require(row["source"] == rev and row["machine"] == run
            and row["durability"] == "synchronous", "wrong timing environment")
    pair = row["binary"], row["driver"]
    require(all(re.fullmatch("[a-f0-9]{64}", x) for x in pair)
            and pair[0] != pair[1], "invalid build identity")
    return pair


def recover(log, root, name, rev, run):
    historical = rev in {"053e7b4012a3bb9f1149d201e64cf9916bf3fad4",
                         "41620952656aed77888a0ae22bf2aa4fbe69b745"}
    plan = expected(name, historical)
    record, metadata, parts, index = {}, {}, {}, {}
    builds, started = set(), set()
    withheld = []
    malformed = 0
    content = log.read_text()
    print(json.dumps(dict(log_markers=content.count("\ufeff"))))
    for line in content.replace("\ufeff", "").splitlines():
        line = re.sub(r"^\d{4}-\d\d-\d\dT\S+\s+", "", line)
        if "TRIAL5 " in line:
            line = line[line.index("TRIAL5 "):]
            chunks = line.strip().split()
            if len(chunks) != 4 or not chunks[2].isdecimal():
                malformed += 1
                continue
            _, sha, seq, data = chunks
            values = parts.setdefault(sha, {})
            if int(seq) in values:
                malformed += 1
            values[int(seq)] = data
            continue
        if not line.startswith("{"):
            continue
        try:
            row = json.loads(line, object_pairs_hook=unique)
        except ValueError:
            continue
        if "withheld" in row and row["withheld"] in plan:
            withheld.append(row["withheld"])
        if "evidence_id" in row:
            label = row["evidence_id"]
            if label not in plan or label in metadata:
                malformed += 1
                continue
            metadata[label] = row
        label = row.get("id")
        if name == "timing" and label in plan:
            try:
                builds.add(timing_identity(row, rev, run))
                if "exit" not in row:
                    require(row["state"] == "running" and label not in started, "duplicate start")
                    started.add(label)
                else:
                    require(label in started, "missing start")
            except (ValueError, TypeError, KeyError):
                malformed += 1
        if label in plan and ("exit" in row or label == "soak"):
            if label in record:
                malformed += 1
            record[label] = row
    if name == "timing":
        if len(builds) != 1 or started != plan:
            malformed += 1
        print(json.dumps(dict(builds=sorted(builds), starts=len(started))))
    print(json.dumps(dict(planned=len(plan), metadata=len(metadata), logs=len(record),
                          parts=len(parts), withheld=withheld, malformed=malformed,
                          log_bytes=log.stat().st_size)), flush=True)
    for label, meta in metadata.items():
        sha = meta["sha256"]
        try:
            require(re.fullmatch("[a-f0-9]{64}", sha) and sha not in index.values(), "digest")
            blocks = parts[sha]
            missing = set(range(meta["chunks"]))-set(blocks)
            if missing:
                print(json.dumps(dict(label=label, lost_indices=sorted(missing), chunks=meta["chunks"])))
            require(set(blocks) == set(range(meta["chunks"])), "missing part")
            wire = "".join(blocks[i] for i in range(len(blocks))).encode("ascii")
            require(hashlib.sha256(wire).hexdigest() == meta["encoded_sha256"], "wire")
            raw = gzip.decompress(base64.b64decode(wire, validate=True))
            require(len(raw) == meta["size"] and hashlib.sha256(raw).hexdigest() == sha, "raw")
            require(approved(json.loads(raw, object_pairs_hook=unique)), "unreviewed schema")
            with (root/sha).open("xb") as f:
                f.write(raw)
            index[label] = sha
        except Exception as exc:
            print(json.dumps(dict(unverified=label, cause=type(exc).__name__,
                                  line=exc.__traceback__.tb_lineno)))
    digest = hashlib.sha256("".join(sorted(k+" "+v+"\n" for k, v in index.items())).encode()).hexdigest()
    complete = (set(record) == plan == set(index) and not withheld and not malformed
                and len(parts) == len(plan))
    print(json.dumps(dict(verified_raw=len(index), manifest=digest, source=rev, complete=complete,
                          release_credit=False)))
    for label in sorted(plan-set(index)):
        r = record.get(label, {})
        summary = {k: r[k] for k in ("read_ms", "success", "attempts", "warm", "missed", "elapsed",
                   "limited", "rate", "exit") if type(r.get(k)) in (int, float, bool)}
        metrics = r.get("metrics", {})
        if type(r.get("cpu")) in (float, int):
            summary["cpu"] = r["cpu"]
        if type(r.get("peak_kib")) is int:
            summary["peak_kib"] = r["peak_kib"]
        if type(metrics.get("per_second")) in (int, float):
            summary["rate"] = metrics["per_second"]
        if type(metrics.get("p95_ms")) in (int, float):
            summary["p95_ms"] = metrics["p95_ms"]
        print(json.dumps(dict(unverified_summary=label, **summary)))
    invalid = []
    for label, sha in sorted(index.items()):
        row = record.get(label, {})
        t = audit["load"](root/sha)
        stats = dict(id=label, raw=sha, duration_ns=t["DurationNS"], success=t["Success"],
                     attempted=t["Attempts"], missed=t["Missed"], limited=t["CapacityLimited"],
                     warm=t["Warm"], unknown=t["Accounting"]["Unknown"])
        try:
            if t["Failed"]:
                stats["unresolved"] = sum(not f.get("ResolvedOffset") for f in t["Failed"])
                stats["terms"] = [v.get("Term") for v in t["Foreground"]["Status"]]
                stats["last_slow_sync"] = [v["Diagnostics"].get("LastSlowSync")
                                           for v in t["Foreground"]["Status"]]
            if name == "extended":
                require(row["evidence"] == sha and row["sha"] == rev
                        and t["Mode"] == "window" and t["WindowMiB"] == 128, "window")
                stats.update(cpu=t["CPUSeconds"], elapsed=t["DurationNS"], peak=t["RSSKiB"],
                             restored=t["ExtendedCheck"]["Stage"] == "complete",
                             terms=[v.get("Term") for v in t["Foreground"]["Status"]],
                             tick_ms=[v.get("Diagnostics", {}).get("TickDelayNS", 0)/1e6
                                      for v in t["Foreground"]["Status"]])
                require(row["exit"] == 0 and not row.get("failures"), "incomplete window")
            elif name != "endurance":
                require(row["raw"] == sha and row["exit"] == 0 and row["state"] == "completed",
                        "unfinished")
            if name == "timing":
                stamp = next((s for s in ("-tick50", "-tick100") if label.endswith(s)), "")
                tick = int(stamp[5:]) if stamp else (50 if historical else 60)
                mode, num, phase, rep = label.removesuffix(stamp).rsplit("-", 3)
                require(row["source"] == rev and (t["Mode"], t["Size"], t["Producers"], t["Phase"]) ==
                        (mode, 1024, int(num), int(phase)), "timing identity")
                require(all(v["Diagnostics"]["TickMS"] == tick
                            for v in t["After"]["Status"]), "tick")
                if mode in modes:
                    stats.update(election_ms=t["ElectionNS"]/1e6, commit_ms=t["NewCommitNS"]/1e6,
                                 read_ms=t["ReadNS"]/1e6, append_ms=t["NextAppendNS"]/1e6,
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
            elif name == "endurance":
                require(t["Mode"] == "soak", "wrong soak")
            values = sorted(t["LatencyNS"])
            stats["ms"] = [values[math.ceil(len(values)*q)-1]/1e6 for q in (.5, .95, .99, 1)]
            audit["rss"](t)
            metrics = audit["audit"](t, strict=name not in ("endurance", "extended"))
            stats.update(rate=metrics["per_second"], peak_kib=metrics["peak_kib"],
                         samples=t["Samples"], gap_ms=metrics["gap_ms"],
                         worst=max(metrics["writes"]), local=metrics["local"],
                         removed=metrics["removed"], turns=metrics["turns"])
            require(not audit["gates"](metrics), "failed threshold")
        except (ValueError, TypeError, IndexError, KeyError, ArithmeticError) as exc:
            stats["invalid"] = type(exc).__name__
            invalid.append(label)
        print(json.dumps(stats, allow_nan=False, sort_keys=True))
    print(json.dumps(dict(invalid=invalid, release_credit=False)))
    return complete and not invalid


def main():
    require(os.environ["GITHUB_REPOSITORY"] == repo and
            os.environ["RUNNER_ENVIRONMENT"] == "github-hosted", "runner")
    key = os.environ.pop("LOG_READER")
    run, attempt, rev = os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"], os.environ["GITHUB_SHA"]
    if sys.argv[1:] == ["--previous"]:
        sources = [("53129415847", "1", "a6d766d0099415831039bbe4249e2c66aecdad4d"),
                   ("53128684911", "1", "41620952656aed77888a0ae22bf2aa4fbe69b745")]
    elif sys.argv[1:] == ["--archive"]:
        sources = [("53129415847", "1", "a6d766d0099415831039bbe4249e2c66aecdad4d"),
                   ("53132253878", "1", "d6cb10304fc4e3ec5b7263298e571d656b335942"),
                   ("53131052572", "1", "83687414c647ffcbf2db16e045879cac6ac901fe"),
                   ("53127507648", "1", "053e7b4012a3bb9f1149d201e64cf9916bf3fad4"),
                   ("53128684911", "1", "41620952656aed77888a0ae22bf2aa4fbe69b745")]
    else:
        require(not sys.argv[1:], "unsupported study")
        sources = [(run, attempt, rev)]
    ok = True
    for run, attempt, rev in sources:
        jobs = request(f"runs/{run}/attempts/{attempt}/jobs?per_page=100", key)["jobs"]
        names = ("extended",) if run == "53129415847" else ("timing", "diagnostics (pairs)", "endurance")
        for name in names:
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
                    passed = recover(log, Path(tmp), name, rev, run)
                    ok = ok and passed and job["conclusion"] == "success"
            except Exception as exc:
                print(json.dumps(dict(job_name=name, unavailable=type(exc).__name__,
                                      line=exc.__traceback__.tb_lineno,
                                      inner=exc.__traceback__.tb_next.tb_lineno if exc.__traceback__.tb_next else 0)))
                ok = False
    return int(not ok)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(json.dumps(dict(invalid=type(exc).__name__, release_credit=False)))
        sys.exit(1)
