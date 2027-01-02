"""Read-only trial evaluator. Recompute measures from independent log retrieval."""
import math
import re
import statistics

from plan6 import audit, matrix, plan, require, rows

M = 1 << 20
second = 10**9


def quantiles(values):
    ordered = sorted(values)
    require(ordered and all(type(x) in (int, float) and math.isfinite(x) and x > 0
                            for x in ordered), "invalid sample")
    return [ordered[math.ceil(len(ordered)*p)-1] for p in (.5, .95, .99, 1)]


def distribution(values):
    q = statistics.quantiles(values, n=4, method="inclusive") if len(values) > 1 else values*3
    return dict(n=len(values), median=statistics.median(values), quartiles=q,
                iqr=q[2]-q[0], ranks=quantiles(values))


def endpoint(t, count):
    for key, high in (("Before", t["Warm"]), ("After", t["Warm"]+count)):
        voters = t[key]["Status"]
        require(not t[key].get("Errors") and len(voters) == 3 and
                all(s["ID"] == i+1 and s["Events"] == high and
                    s["Applied"] == s["Commit"] and not s["Stopped"]
                    for i, s in enumerate(voters)), "incomplete endpoint")


def verify_recovery(t):
    audit["recovery"](t)
    obs = t["Converged"]
    old = t["LostLeader"]
    final = [s for s in obs["Status"] if s["ID"]]
    require(not obs["Errors"] and {s["ID"] for s in final} == {1, 2, 3}-{old}
            and len(final) == 2 and sum(s["IsLeader"] for s in final) == 1,
            "survivors")
    leader = next(s for s in final if s["IsLeader"])
    require(any(s["ID"] == leader["ID"] and s["Term"] == leader["Term"] and s["IsLeader"]
                for s in t["PostKill"][-1]["Status"]) and all(
        s["Term"] == leader["Term"] and s["Leader"] == leader["ID"] and
        s["Applied"] == s["Commit"] == leader["Commit"] and
        s["Events"] == max(t["FirstAppend"], t["RetryOffset"]) and
        not s["Pending"] and not s["Stopped"] for s in final), "survivor state")


def misses(t):
    rate = t["Phase"]
    skipped = t["SlotMisses"] or []
    counts = dict(owner=0, wake=0, preparation=0)
    for slot in skipped:
        end = (slot["Slot"]+1)*second//rate
        category = ("owner" if slot["AvailableNS"] > end else
                    "wake" if slot["WakeNS"] > end else "preparation")
        counts[category] += 1
    require(sum(counts.values()) == t["Missed"], "miss accounting")
    return counts


def extended(t, window):
    x = t["ExtendedCheck"]
    cost = audit["restart_cost"](t)
    require(x["Installs"] >= 1 and x["Staged"] >= window*M
            and x["Online"] == x["Offline"] != x["Restored"]
            and all(re.fullmatch("[0-9a-f]{64}", x[k]) for k in ("Online", "Restored"))
            and not x["Misses"] and x["Samples"] >= 4 and x["PeakKiB"] > 0,
            "rejoin or backup")
    return cost


def periodic(t):
    previous = t["Before"]["AtNS"]
    skew = slowest = 0
    for o in t["Series"] or []:
        starts, elapsed = o["StatusStartNS"], o["StatusNS"]
        require(not o["Errors"] and o["StatusErrors"] == [[0]*32]*3 and
                [s["ID"] for s in o["Status"]] == [1, 2, 3], "periodic results")
        require(len(starts) == len(elapsed) == 3 and
                all(type(v) is int for v in starts+elapsed+[o["AtNS"], o["StartedNS"]])
                and previous <= o["StartedNS"] <= min(starts) and min(elapsed) > 0
                and max(s+d for s, d in zip(starts, elapsed)) <= o["AtNS"]
                <= t["Foreground"]["AtNS"], "periodic intervals")
        previous = o["AtNS"]
        skew = max(skew, max(starts)-min(starts))
        slowest = max(slowest, max(elapsed))
    return dict(observations=len(t["Series"] or []), skew_ns=skew, status_ns=slowest)


def evaluate(c, t):
    mode, size, arm, n = (c[k] for k in ("mode", "size", "arm", "n"))
    count = audit["number"](t["Success"])
    duration = audit["number"](t["DurationNS"])
    require((t["Mode"], t["Size"], t["Producers"], t["Batch"]) ==
            (mode, size, n, c["batch"] or 8), "workload")
    require(duration > 0 and count == t["Attempts"] == len(t["LatencyNS"]) > 0
            and not t["InvalidOffsets"] and not t["Failed"] and not t["CapacityLimited"]
            and (mode == "scheduled" or not t["Missed"]) and t["Syncs"] > 0, "partial trial")
    lat = [x/1e6 for x in quantiles(t["LatencyNS"])]
    result = dict(ms=lat, count=count, ns=duration, warm=t["Warm"], syncs=t["Syncs"],
                  rate=count*second/duration, failures=[], controls=[])
    endpoint(t, count)
    if mode == "short":
        require(t["Warm"] == 8 and count == 128, "short")
    revised = mode == "paired" and size == 16384
    if mode == "paired":
        limit = plan["paired16"]
        if revised:
            require(t["Warm"] == limit["warm"] and count == limit["count"]
                    and (t["Warm"]+count)*size <= limit["capacity"], "bounded pair")
            ordered = sorted(t["History"], key=lambda a: a["StartNS"])
            values = [(a["EndNS"]-a["StartNS"])/1e6 for a in ordered]
            result.update(first=quantiles(values[:128]), last=quantiles(values[-128:]))
        else:
            require(count <= 2048 and (count == 2048 or duration >= 30*second), "pair")
    if c["driver"] == "c2":
        require(mode == "short" and arm in ("v1", "c1", "c2"), "old driver")
        return result
    flags = c["args"]
    inline = "-inline-snapshots" in flags
    packed = arm in ("c4", "c5", "c6", "sequence") and not inline
    require(t["CyclePair"] is revised and t["Phase"] == c["phase"] and
            t["PackedSnapshots"] is packed and t["WindowMiB"] == c["window"]
            and t["DefaultBatch"] is (not c["batch"]) and not t["Supplement"]
            and t["LongLoad"] is ("-scheduled-minute" in flags)
            and t["VariedPayload"] is ("-varied-payload" in flags), "flags")
    if mode in ("short", "paired") and packed:
        matrix["packed_generations"](t)
    rss, gap = audit["rss"](t)
    result.update(peak=rss, gap_ms=gap/1e6)
    require(all(not o["Errors"] for o in (t["Series"] or [])+[t["Foreground"]]), "status")
    result.update(periodic(t))
    if arm not in ("c6", "sequence"):
        audit["history"](t, revised)
        return result
    for obs in (t["Before"], t["After"]):
        for s in obs["Status"]:
            d = s["Diagnostics"]
            require(d["TickMS"] == (c["tick"] or 60) and d["Packed"] is packed
                    and d["Extended"] is (c["window"] > 32)
                    and d["AppendLimit"] == t["Batch"], "actual configuration")
    m = audit["audit"](t, strict=False, cycle6=True)
    require(m["p95_ms"] == lat[1] and m["peak_kib"] == rss, "inconsistent percentile")
    result.update(writes=m["writes"], cluster=m["cluster_writes"], local=m["local"],
                  removed=m["removed"], turns=m["turns"], outstanding=m["outstanding"])
    issues = audit["gates"](m)
    result["controls" if inline else "failures"] = issues
    before, after = (t[k]["Status"] for k in ("Before", "After"))
    result["queue"] = [s["Diagnostics"]["QueuePeak"] for s in after]
    if mode not in ("short", "paired"):
        result["owners"] = [dict(
            wait=b["Diagnostics"]["QueueWaitNS"]-a["Diagnostics"]["QueueWaitNS"],
            groups=b["Diagnostics"]["Groups"]-a["Diagnostics"]["Groups"],
            appends=b["Diagnostics"]["GroupAppends"]-a["Diagnostics"]["GroupAppends"],
            tick_ns=b["Diagnostics"]["TickDelayNS"], heap=b["Diagnostics"]["HeapInUse"],
            pins=b["Diagnostics"]["PinnedBytes"], retired=b["Diagnostics"]["RetiredBytes"],
            lag_expirations=b["Diagnostics"]["LagExpirations"],
            term_change=b["Term"]-a["Term"]) for a, b in zip(before, after)]
    if mode in ("window", "soak", "large", "sustained"):
        for a, b in zip(before, after):
            d, old = b["Diagnostics"], a["Diagnostics"]
            require(not d["UnmeasuredUnlinks"] and
                    (d["SegmentsRemoved"] == old["SegmentsRemoved"] or
                     d["UnlinkedAllocatedBytes"] > old["UnlinkedAllocatedBytes"]), "unlink audit")
        if c["window"] > 32:
            x = extended(t, c["window"])
            result.update(lifetime=x["ratios"], restart_peak=t["ExtendedCheck"]["PeakKiB"])
            if max(x["ratios"]) > 2.5 or result["restart_peak"] > 256*1024:
                issues.append("restart resources")
    if mode == "scheduled":
        result.update(missed=t["Missed"], categories=misses(t),
                      late=sum(x > 3*second for x in t["LatencyNS"]),
                      rejected=t["Accounting"]["Rejected"], unknown=t["Accounting"]["Unknown"])
    if mode.endswith("-kill"):
        verify_recovery(t)
        result.update(read=t["ReadNS"]/1e6, election=t["ElectionNS"]/1e6,
                      commit=t["NewCommitNS"]/1e6, append=t["NextAppendNS"]/1e6,
                      probe=t["ProbeOutcome"])
    return result


def comparison(shard, pairs):
    # Preserve the position of each fresh store. Never splice its 512
    # confirmations onto another store or combine drivers or protocols.
    require([c for c, _ in pairs] == list(rows(shard).values()), "comparison plan")
    arms = {}
    for c, v in pairs:
        key = "/".join((c["driver"], c["study"], c["arm"]))
        arms.setdefault(key, []).append(v)
    result = {}
    for key, group in arms.items():
        _, study, _ = key.split("/")
        revised = study == "paired" and shard.startswith("compare-16384-")
        width = plan["paired16"]["stores"] if revised else 1
        rounds = 2 if study == "aa" else plan["rounds"]
        require(len(group) == rounds*width, "comparison length")
        for pos in range(width):
            samples = group[pos::width]
            def spread(values):
                stats = distribution(values)
                return [stats["median"], stats["iqr"]]
            metrics = dict(n=rounds, rate=spread([v["rate"] for v in samples]),
                           maximum=max(v["ms"][3] for v in samples))
            for field in (("ms", "first", "last") if revised else ("ms",)):
                metrics[field] = [spread([v[field][i] for v in samples]) for i in range(4)]
            result[key+"/"+str(pos)] = metrics
    return result


def series(shard, pairs):
    if shard.startswith("compare-"):
        return comparison(shard, pairs), []
    stats, failures = {}, []
    if shard == "sustain":
        for n, field, limit in ((1, "p95", 30), (16, "rate", 400)):
            values = [v["ms"][1] if n == 1 else v["rate"] for c, v in pairs if c["n"] == n]
            require(len(values) == 5, "missing minute")
            stats[field] = distribution(values)
            if (statistics.median(values) > limit if n == 1 else statistics.median(values) < limit):
                failures.append(field)
    if shard == "election":
        for mode in ("steady-kill", "turnover-kill"):
            for tick in (0, 50, 100):
                values = [v["read"] for c, v in pairs if c["mode"] == mode and c["tick"] == tick]
                require(len(values) == 20, "missing phase")
                key = mode+str(tick or 60)
                stats[key] = distribution(values)
                if not tick and statistics.median(values) > 900:
                    failures.append(key)
    return stats, failures
