"""Independent checks on a frozen plan and raw evidence, revision 5.

No write token, release command or dispatch permission. Trial validation
is necessary but cannot grant approval, sign a tag or certify a machine.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import sys

base = Path(__file__).resolve().parent
check = runpy.run_path(str(base/"audit-trials.py"))
matrix = runpy.run_path(str(base/"hosted-matrix.py"))
require, number = check["require"], check["number"]
jobs = {"log_audit", "investigation", "verify", "darwin", "formats", "windows", "extended", "timing", "compatibility", "endurance", "comparisons", "diagnostics"}
traits = dict(os="Darwin", arch="arm64", toolchain="go1.27.5", procs=3,
              quiet=True, ac=True, thermal="nominal", native=True,
              voters=3, fresh=True, loopback=True, mtls=True, slots=8, deadline_ms=3000,
              retries=0, durability="synchronous", payload="6a", profiled=False)


def ids():
    ordered = []
    for size in (128, 1024, 16384):
        for workers in (1, 4, 16, 64):
            ordered += [c[0] for c in matrix["schedule"](size, workers)]
    for mode in ("steady-kill", "turnover-kill"):
        ordered.extend(f"{mode}-16-{phase}-0" for phase in range(20))
    ordered.extend(f"scheduled-16-{rate}-0" for rate in (10, 50, 100, 400, 1000))
    ordered.extend(f"sustained-{workers}-0-{rep}" for workers in (1, 16) for rep in range(5))
    ordered.extend(["large", "soak"])
    ordered.extend(f"window-{size}-packed-{rep}" for size, n in
                   ((8, 1), (16, 1), (32, 3), (64, 2), (128, 2)) for rep in range(n))
    require(len(set(ordered)) == len(ordered) == 1230, "schedule")
    return ordered


def indexed(rows):
    result = {}
    for row in rows:
        key = row["id"]
        require(type(key) is str and key and key not in result, "invalid or duplicate ID")
        result[key] = row
    return result


def verify_sets(plan, observed, expected):
    p, o = indexed(plan), indexed(observed)
    require(p.keys() == o.keys() == set(expected), "missing or extra evidence")
    return p, o


def digest(value, length=64):
    require(type(value) is str and re.fullmatch(f"[a-f0-9]{{{length}}}", value)
            and int(value, 16) > 0, "digest")
    return value


def validate_row(spec, row, machine):
    require(row["states"] == ["planned", "running", "completed"] and
            number(row["exit"]) == 0 and row["timed_out"] is False, "unfinished trial")
    require(row["machine"] == machine and row["traits"] == traits and
            json.dumps(row["traits"], sort_keys=True) == json.dumps(traits, sort_keys=True),
            "reference conditions")
    for k in ("source", "tree", "driver", "binary", "checker", "protocol"):
        require(digest(row[k], 40 if k in ("source", "tree") else 64) == spec[k],
                "identity mismatch")
    require(number(row["elapsed_ns"]) >= number(spec["minimum_ns"]) and
            number(row["elapsed_ns"]) > 0, "duration")
    return digest(row["raw"])


def workload(key, candidate, tree):
    if key.startswith(("aa-", "short-", "original-", "matched-", "paired-", "supplement-")):
        study, size, workers, _, *arm = key.split("-")
        revision, root = matrix["sources"].get(arm[0] if arm else "c5", (candidate, tree))
        expected = ("paired" if study in ("paired", "supplement") else "short", int(size), int(workers), 0, 8, 0)
    else:
        revision, root = candidate, tree
        if key in ("soak", "large"):
            expected = (key, 1024, 1, 0, 8, 0) if key == "soak" else (key, 16384, 64, 0, 64, 0)
        elif key.startswith("window-"):
            expected = ("window", 16384, 64, 0, 64, int(key.split("-")[1]))
        else:
            mode, workers, phase, _ = key.rsplit("-", 3)
            expected = (mode, 1024, int(workers), int(phase), 8, 0)
    return revision, root, expected


def verify_cell(key, t, row, candidate, tree):
    revision, root, expected = workload(key, candidate, tree)
    if not key.startswith(("original-", "matched-")):
        packed = revision in (candidate, matrix["sources"]["c4"][0])
        require(t["PackedSnapshots"] is packed, "wrong storage mode")
        if packed and expected[0] in ("short", "paired"):
            matrix["packed_generations"](t)
        require(t.get("Supplement", False) is key.startswith("supplement-"), "wrong budget")
    require(row["source"] == revision and row["tree"] == root, "stale comparator")
    require((t["Mode"], t["Size"], t["Producers"], t["Phase"], t["Batch"],
             t.get("WindowMiB", 0)) == expected, "wrong study")


def verify_raw(root, name):
    # Content addresses only. Raw material stays in the evidence store.
    path = root/digest(name)
    require(path.is_file() and not path.is_symlink(), "missing raw input")
    with path.open("rb") as f:
        require(hashlib.file_digest(f, "sha256").hexdigest() == name, "raw changed")
        f.seek(0)
        return json.load(f, object_pairs_hook=check["unique"],
                         parse_constant=lambda x: require(False, "nonfinite number"))


def verify_extra(t):
    mode = t["Mode"]
    if mode == "window" and t["WindowMiB"] >= 64:
        x = t["ExtendedCheck"]
        require(x["Stage"] == "complete" and x["High"] == t["Warm"]+t["Success"]+1056
                and x["Lagged"] in (1, 2, 3) and number(x["Installs"]) >= 1
                and number(x["Staged"]) >= t["WindowMiB"]*2**20
                and digest(x["Offline"]) == digest(x["Online"]) != digest(x["Restored"])
                and number(x["Misses"]) == 0 and number(x["Samples"]) >= 4
                and 0 < number(x["PeakKiB"]) <= check["GATES"]["rss_kib"], "extended")
        require(max(check["restart_cost"](t)["ratios"]) <= check["GATES"]["writes"], "restart budget")
        for obs in (x["Cold"], x["Rejoin"]):
            require(not obs["Errors"] and [v["ID"] for v in obs["Status"]] == [1, 2, 3]
                    and all(v["Events"] == x["High"] and v["Commit"] == v["Applied"]
                            and v["RetainedBytes"] == t["WindowMiB"]*2**20
                            for v in obs["Status"]), "cold convergence")


def file_hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def spec_for(key, candidate, tree, binaries):
    rev, source_tree, values = workload(key, candidate, tree)
    mode, size, workers, phase, batch, window = values
    driver = "c2" if key.startswith(("original-", "matched-")) else "c5"
    minimum = {"scheduled": 10, "sustained": 60, "soak": 3600}.get(mode, 0)
    return dict(id=key, Mode=mode, Size=size, Producers=workers, Phase=phase, Batch=batch,
                WindowMiB=window, source=rev, tree=source_tree, minimum_ns=minimum*10**9,
                binary=digest(binaries[rev]), driver=digest(binaries[driver]),
                checker=file_hash(base/"audit-trials.py"),
                protocol=file_hash(base.parent/"docs"/"cycle-5.json"))


def frozen_plan(candidate, tree, machine, binaries):
    expected = {candidate, "c2", "c5"} | {rev for rev, tree_id in matrix["sources"].values()}
    require(set(binaries) == expected and len(expected) == 8, "binary inventory")
    return dict(version=5, candidate=digest(candidate, 40), tree=digest(tree, 40),
                reference_machine=digest(machine), binaries=binaries,
                verifier=file_hash(base/"evaluate-candidate.py"),
                trials=[spec_for(k, candidate, tree, binaries) for k in ids()])


def validate_plan(plan):
    expected = frozen_plan(plan["candidate"], plan["tree"], plan["reference_machine"], plan["binaries"])
    require(json.dumps(expected, sort_keys=True) == json.dumps(plan, sort_keys=True), "altered freeze")


def evaluate(root, freeze):
    root = Path(root)
    plan = verify_raw(root, freeze)
    validate_plan(plan)
    observed = check["load"](root/"observations.json")
    p, o = verify_sets(plan["trials"], observed, ids())
    candidate = digest(plan["candidate"], 40)
    checks = []
    identity = {}
    drivers = {}
    policies = set()
    used = set()
    for key, spec in p.items():
        row = o[key]
        require("synthetic" not in row and "release_credit" not in row, "untrusted assertion")
        name = validate_row(spec, row, plan["reference_machine"])
        require(name not in used, "duplicate evidence")
        used.add(name)
        require(identity.setdefault(row["source"], row["binary"]) == row["binary"],
                "inconsistent voter binary")
        frozen = key.startswith(("original-", "matched-"))
        require(drivers.setdefault(frozen, row["driver"]) == row["driver"],
                "inconsistent driver")
        policies.add((row["checker"], row["protocol"]))
        require(len(policies) == 1, "inconsistent policy")
        t = verify_raw(root, name)
        require("synthetic" not in t and "release_credit" not in t, "untrusted raw")
        require(t.get("VariedPayload", False) is False, "diagnostic payload")
        verify_cell(key, t, row, candidate, digest(plan["tree"], 40))
        if row["source"] == candidate:
            require(t["Supplement"] is key.startswith("supplement-"), "missing budget")
            for point in (t["Before"], t["After"]):
                require(len(point["Status"]) == 3 and all(
                    s["Diagnostics"]["Packed"] is True and
                    s["Diagnostics"]["Extended"] is (spec["WindowMiB"] >= 64) and
                    number(s["Diagnostics"]["TickMS"]) == 60
                    for s in point["Status"]), "candidate settings")
            if t["Mode"] == "scheduled":
                require("SlotMisses" in t, "missing slot coverage")
        require(t["DurationNS"] == row["elapsed_ns"] and
                all(t.get(k, 0) == spec[k] for k in ("Mode", "Size", "Producers", "Phase", "Batch", "WindowMiB")),
                "wrong workload")
        if t["Mode"] in ("short", "paired"):
            # Historical drivers predate complete request and status
            # histories. They need a separate reviewed continuity audit.
            if key.startswith(("original-", "matched-")):
                require(t["Mode"] == "short" and t["Warm"] == 8 and
                        t["Attempts"] == t["Success"] == len(t["LatencyNS"]) == 128
                        and not t["Failed"] and not t["Missed"] and
                        not t["InvalidOffsets"], "frozen history")
            else:
                check["history"](t)
                check["rss"](t)
                require(t["Syncs"] > 0 and (t["Size"] < 16384 or t["Mode"] != "paired"
                        or (t["Warm"]+t["Success"])*t["Size"] <= 30*check["MIB"]),
                        "comparison bounds")
                if key.startswith("supplement-"):
                    require(not t["CapacityLimited"] and t["Success"] == 512, "supplement")
                    continue
                require(not t["CapacityLimited"] and
                        ((t["Mode"] == "short" and t["Warm"] == 8 and t["Success"] == 128)
                         or (t["Mode"] == "paired" and t["Success"] <= 2048 and
                             (t["Success"] == 2048 or t["DurationNS"] >= 30*10**9))),
                        "incomplete comparison")
            continue
        require(row["source"] == candidate, "stale candidate")
        verify_extra(t)
        result = check["audit"](t)
        require(not check["gates"](result), "failed trial gate")
        if t["Mode"] in ("sustained", "steady-kill", "turnover-kill", "scheduled"):
            checks.append((dict(row, durability=traits["durability"]), t))
    result = check["series"](checks)
    require(not result["failures"], "failed aggregate")
    return result


def dependencies(data):
    require(set(data) == jobs, "missing job")
    return sorted(k for k in jobs if data[k]["result"] != "success")


def decision():
    return dict(version=5, status="HOLD", release_credit=False,
                hosted_suite_integrity="unverified", measured_performance="unverified",
                release_eligibility="blocked",
                missing_external=["independent reference identity", "historical continuity",
                                  "physical release", "independent review"])


def hosted(data):
    report = decision()
    failed = dependencies(data)
    report.update(failed_or_unavailable=failed,
                  hosted_suite_integrity="incomplete" if failed else "dependencies succeeded",
                  measured_performance="see trial audits, no reference credit")
    return report


def main():
    report = decision()
    try:
        if sys.argv[1:] == ["--hosted"]:
            report = hosted(json.loads(os.environ["JOB_RESULTS"], object_pairs_hook=check["unique"]))
            report["head"] = digest(os.environ["GITHUB_SHA"], 40)
            report["reason"] = "Hosted jobs do not certify the reference machine or historical evidence"
        elif len(sys.argv) == 3:
            report["series"] = evaluate(sys.argv[1], sys.argv[2])
            report["reason"] = "Separate platform, continuity, review and release checks required"
        else:
            raise ValueError("expected evidence directory and plan digest")
    except (ValueError, KeyError, TypeError, IndexError, OSError, ArithmeticError) as exc:
        report["invalid"] = type(exc).__name__
    if "series" in report:
        report["measured_performance"] = "trial checks passed"
    print(json.dumps(report, sort_keys=True, allow_nan=False))
    return int("series" not in report)


if __name__ == "__main__":
    sys.exit(main())
