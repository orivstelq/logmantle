"""Read-only structural audit of Logmantle trial JSON. Never a release oracle."""
import json
import math
import statistics
import sys
from pathlib import Path

SECOND = 10**9
MIB = 1 << 20
VERSION = 4
GATES = dict(minutes=5, throughput=400, p95_ms=30, recovery_ms=900,
             kills=20, rss_kib=256*1024, writes=2.5, turns=10, removals=16)


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def number(x):
    require(type(x) is int and x >= 0, "invalid counter")
    return x


def unique(pairs):
    obj = dict(pairs)
    require(len(pairs) == len(obj), "duplicate JSON field")
    return obj


def load(path):
    with Path(path).open("rb") as src:
        return json.load(src, object_pairs_hook=unique,
                         parse_constant=lambda s: require(False, "invalid number"))


def rss(t, strict=True):
    pids = t["VoterPIDs"]
    require(len(pids) == len(set(pids)) == 3 and all(map(number, pids)), "PID set")
    series, values = t["RSSSeries"], t["VoterRSSKiB"]
    require(len(series) == len(values) == t["Samples"] > 1, "sample count")
    if strict:
        require(not t["SampleFailures"] and t["SamplePIDs"] == [pids]*len(series),
                "missing sample or PID replacement")
    prev = peak = gap = 0
    for (at, total), current in zip(series, values):
        require(number(at) > prev and len(current) == 3 and all(map(number, current))
                and sum(current) == number(total), "incomplete voter sample")
        if prev:
            gap = max(gap, at-prev)
        prev, peak = at, max(peak, total)
    require(peak == t["RSSKiB"], "peak mismatch")
    require(series[0][0] <= t["Before"]["AtNS"] and
            prev + 2*10**8 >= t["Foreground"]["AtNS"], "sampling coverage")
    return peak, gap


def history(t, paired6=False):
    workers, warm, duration = map(number, (t["Producers"], t["Warm"], t["DurationNS"]))
    count, setup = len(t["History"]), t["Startup"]
    require(1 <= workers <= 64 and duration and count and setup["Stage"] == "ready"
            and warm >= 8 and warm == setup["WarmIssued"] == len(t["WarmHistory"])
            and t["ListenerSlots"] == 8 and not t["DedicatedChannels"]
            and len(setup["BarrierNS"]) == min(8, workers)
            and all(map(number, setup["BarrierNS"])), "startup")
    require(not t["Failed"] and not t["InvalidOffsets"] and not t["CapacityLimited"]
            and count == t["Success"] == t["Attempts"] == len(t["LatencyNS"])
            == len(t["ServiceNS"]), "partial result")
    if paired6:
        require(t["CyclePair"] and warm == 1024 and count == 512 and t["Mode"] == "paired"
                and t["Size"] == 16384, "revised pair")
    elif t["Mode"] not in ("short", "large"):
        require(t["WarmNS"] >= 2*SECOND, "warm duration")
    sequences, ends, offsets = {}, {}, set()
    for start, rows in [(True, t["WarmHistory"]), (False, t["History"])]:
        for j, a in enumerate(rows):
            w, seq, offset = map(number, (a["Worker"], a["Sequence"], a["Offset"]))
            lo, hi = number(a["StartNS"]), number(a["EndNS"])
            require((64 <= w <= 72 if start else w < workers)
                    and a["Channel"] == w % min(workers, 8)
                    and seq == sequences.get(w, 0)+1 and lo >= ends.get(w, 0)
                    and hi > lo and a["Outcome"] == "receipt", "attempt")
            require(offset not in offsets and
                    (1 <= offset <= warm if start else warm < offset <= warm+count),
                    "noncontiguous offset")
            if not start:
                require(hi <= duration and number(t["LatencyNS"][j]) >= hi-lo
                        and number(t["ServiceNS"][j]) >= hi-lo, "timing")
            offsets.add(offset)
            sequences[w], ends[w] = seq, hi
    active = sum(a["EndNS"]-a["StartNS"] for a in t["History"])/duration
    a = t["Accounting"]
    require(a["Issued"] == a["Receipts"] == count and
            a["Pending"] == a["Rejected"] == a["Unknown"] == 0
            and math.isclose(a["Outstanding"], active), "accounting")
    return count, active


def timeline(t):
    prev, stamp = None, 0
    size = t["Size"]
    for o in (t["Before"], *(t["Series"] or []), t["Foreground"], t["After"]):
        rows = o["Status"]
        require(number(o["AtNS"]) > stamp and not o.get("Errors")
                and [x["ID"] for x in rows] == [1, 2, 3], "status")
        stamp = o["AtNS"]
        for i, s in enumerate(rows):
            require(not s["Stopped"] and
                    number(s.get("SnapshotIndex", 0)) <= number(s["Applied"])
                    <= number(s["Commit"]) <= number(s["Last"]), "watermark")
            high, first = number(s["Events"]), number(s["FirstReadableOffset"])
            require(0 < first <= high+1 and
                    (high-first+1)*size == number(s["RetainedBytes"]), "occupancy")
            require(number(s["ID"]) == i+1 and s["Stopped"] is False, "voter")
            if prev:
                old = prev[i]
                require(set(s["Written"]) == set(old["Written"]), "changed classes")
                for key, value in s["Written"].items():
                    require(number(value) >= number(old["Written"][key]), "write reset")
                for field in ("PhysicalReclaimedBytes", "UnlinkedAllocatedBytes",
                              "UnmeasuredUnlinks", "StagingBytes"):
                    if field in old["Diagnostics"] or field in s["Diagnostics"]:
                        require(number(s["Diagnostics"][field]) >=
                                number(old["Diagnostics"][field]), "reset")
                for obj, names in [(None, ("Events", "Applied", "Commit", "FirstReadableOffset")),
                                   ("Written", ("WAL", "Snapshot", "Manifest")),
                                   ("Diagnostics", ("Compactions", "Installs",
                                                    "SegmentsRemoved", "ReclaimedBytes"))]:
                    now, prior = (s[obj], old[obj]) if obj else (s, old)
                    require(all(number(now[k]) >= number(prior[k]) for k in names), "reset")
                require(s.get("SnapshotIndex", 0) >= old.get("SnapshotIndex", 0),
                        "snapshot regression")
        prev = rows
        yield rows


def restart_cost(t):
    # Survivor counters continue. The lagging voter starts a new lifetime
    # after the measured interval. All three restart before the cold read.
    x = t["ExtendedCheck"]
    require(x["Stage"] == "complete" and x["Lagged"] in (1, 2, 3), "missing lifecycle")
    victim = x["Lagged"]-1
    ids = t["VoterPIDs"]
    first, second = x["RestartIDs"]
    for group in (ids, first, second):
        require(len(group) == len(set(group)) == 3 and all(map(number, group)), "restart IDs")
    require(first[victim] not in ids and not set(first).intersection(second) and
            all(first[i] == ids[i] for i in range(3) if i != victim), "lifetime")
    for key in ("Rejoin", "BeforeCold", "Cold"):
        obs = x[key]
        require(not obs["Errors"] and [s["ID"] for s in obs["Status"]] == [1, 2, 3],
                "lifecycle status")
    total, post = [], []
    for i in range(3):
        prior = t["Before"]["Status"][i]["Written"]
        last = t["After"]["Status"][i]["Written"]
        join = x["Rejoin"]["Status"][i]["Written"]
        close = x["BeforeCold"]["Status"][i]["Written"]
        cold = x["Cold"]["Status"][i]["Written"]
        require(set(prior) == set(last) == set(join) == set(close) == set(cold)
                and {"WAL", "Manifest", "Snapshot"} <= set(prior), "lifecycle classes")
        extra = {}
        for k in prior:
            baseline = 0 if i == victim else number(last[k])
            require(number(close[k]) >= number(join[k]) >= baseline and
                    number(last[k]) >= number(prior[k]), "reset within lifetime")
            extra[k] = close[k]-baseline+number(cold[k])
        require(i != victim or extra["Snapshot"] >= number(x["Staged"]), "staging omitted")
        total.append({k: last[k]-prior[k]+extra[k] for k in prior})
        post.append(extra)
    committed = number(x["High"])-number(t["Warm"])
    require(committed == number(t["Success"])+1056, "rejoin denominator")
    ratios = [sum(v.values())/(committed*t["Size"]) for v in total]
    return dict(post=post, total=total, ratios=ratios, cluster=sum(ratios))


def advances(samples, capacity, size, strict=True):
    # One shared anchor enforces the stronger common boundary on all voters.
    anchor, turns = None, 0
    for rows in samples:
        if strict:
            require(all(number(s["Diagnostics"]["PhysicalReclaimedBytes"]) >= 0
                        and s["Diagnostics"].get("UnmeasuredUnlinks") == 0 for s in rows),
                    "unverified physical reclamation")
        if not all(s["RetainedBytes"] == capacity for s in rows):
            continue
        if anchor is not None:
            high = max(s["Events"] for s in anchor)
            index = max(s.get("SnapshotIndex", 0) for s in anchor)
            def progressed(s, old):
                a, b = s["Diagnostics"], old["Diagnostics"]
                return (s["FirstReadableOffset"] > high and
                        (s["Events"]-high)*size >= capacity and
                        s.get("SnapshotIndex", 0) > index and
                        a["SegmentsRemoved"] > b["SegmentsRemoved"] and
                        a["ReclaimedBytes"]-b["ReclaimedBytes"] >= capacity and
                        (not strict or a["PhysicalReclaimedBytes"] -
                         b["PhysicalReclaimedBytes"] >= capacity))
            if not all(progressed(s, o) for s, o in zip(rows, anchor)):
                continue
            turns += 1
        anchor = rows
    return turns


def arrivals(t, seconds=10):
    rate = number(t["Phase"])
    require(number(t["DurationNS"]) >= seconds*SECOND and rate in (10, 50, 100, 400, 1000)
            and number(t["Producers"]) == 16, "scheduled interval")
    slots = t["ScheduledSlots"]
    require(len(slots) == len(set(slots)) == len(t["History"]) == t["Success"]
            == len(t["LatencyNS"]) == len(t["ServiceNS"])
            and len(slots)+number(t["Missed"]) == seconds*rate, "scheduled slots")
    if "SlotMisses" in t:
        misses = t["SlotMisses"] or []
        skipped = set()
        for m in misses:
            k = number(m["Slot"])
            end = (k+1)*SECOND//rate
            ready, wake, prepared = map(number, (m["AvailableNS"], m["WakeNS"], m.get("PreparedNS", 0)))
            require(k < seconds*rate and k not in skipped and ready <= wake <= t["DurationNS"]
                    and (wake > end if not prepared else wake <= end < prepared <= t["DurationNS"]),
                    "invalid skipped slot")
            skipped.add(k)
        require(len(skipped) == t["Missed"] and not skipped.intersection(slots),
                "incomplete miss evidence")
    lag, previous = [], {}
    for i, (slot, a) in enumerate(zip(slots, t["History"])):
        w = number(a["Worker"])
        require(w < 16 and previous.get(w, -1) < number(slot) < seconds*rate
                and slot % 16 == w, "arrival ownership")
        previous[w] = slot
        intended = slot*SECOND//rate
        start, end = number(a["StartNS"]), number(a["EndNS"])
        require(intended <= start <= (slot+1)*SECOND//rate and start < end <= t["DurationNS"]
                and end-intended <= number(t["LatencyNS"][i]) <= t["DurationNS"]-intended
                and number(t["ServiceNS"][i]) >= end-start, "intended latency")
        lag.append(start-intended)
    return lag


def recovery(t):
    killed = number(t["LostLeader"])
    require(1 <= killed <= 3 and number(t["KillUnixNS"]) > 0
            and number(t["ProbeDelayNS"]) >= (t["Phase"]*7 % 83)*10**6, "kill")
    old = t["After"]["Status"][killed-1]
    require(old["ID"] == killed and old["IsLeader"] is True, "wrong victim")
    prev = 0
    for obs in t["PostKill"]:
        require(not obs["Errors"] and prev < number(obs["AtNS"])
                and [x["ID"] for x in obs["Status"]] ==
                [0 if i == killed else i for i in (1, 2, 3)], "successor sample")
        prev = obs["AtNS"]
    require(0 < prev <= t["ReadNS"] and any(
        v["ID"] and v["IsLeader"] and v["Term"] > old["Term"]
        and v["Applied"] == v["Commit"] > old["Commit"]
        for v in t["PostKill"][-1]["Status"]), "uncommitted successor")
    high = t["Warm"]+t["Success"]
    read = number(t["RecoveredHigh"])
    hit = read == high+1
    require(read in (high, high+1) and number(t["FirstAppend"]) == read+1
            and t["RetryDuplicate"] is hit
            and number(t["RetryOffset"]) == (read if hit else read+2)
            and number(t["RecoveredProbe"]) == (read if hit else 0), "probe retry")
    kind = t["ProbeOutcome"].split(":", 1)[0]
    require((kind == "acknowledged" and hit and number(t["ProbeOffset"]) == read)
            or (kind == "unknown_mutation" and number(t["ProbeOffset"]) == 0),
            "probe result")


def audit(t, strict=True, cycle6=False):
    mode, size, workers = t["Mode"], t["Size"], t["Producers"]
    pair = cycle6 and t["Mode"] == "paired" and size == 16384
    count, active = history(t, pair)
    peak, gap = rss(t, strict)
    rows = list(timeline(t))
    before, after = rows[0], rows[-1]
    require(all(a["Events"] == t["Warm"] and b["Events"] == t["Warm"]+count
                and b["Applied"] == b["Commit"] for a, b in zip(before, after)),
            "receipt boundary")
    duration = t["DurationNS"]
    require(t["Foreground"]["AtNS"]-t["Before"]["AtNS"] >= duration, "elapsed")
    require(not t["Missed"] or mode == "scheduled", "missed")
    require(t["Batch"] == (64 if mode in ("large", "window") and not (cycle6 and t["DefaultBatch"]) else 8), "batch")
    if mode in ("sustained", "scheduled", "steady-kill", "turnover-kill", "soak"):
        require(size == 1024, "payload")
    if mode == "sustained":
        require(workers in (1, 16) and duration >= 60*SECOND, "short interval")
    elif mode == "scheduled":
        arrivals(t, 60 if cycle6 and t["LongLoad"] else 10)
    elif mode in ("steady-kill", "turnover-kill"):
        require(workers == 16 and count == 128 and 0 <= t["Phase"] < 20 and
                0 < t["ElectionNS"] <= t["NewCommitNS"] <= t["ReadNS"]
                < t["NextAppendNS"] and t["ProbeOutcome"] and t["PostKill"],
                "missing recovery")
        recovery(t)
    elif mode in ("large", "window"):
        cap = t["WindowMiB"] if mode == "window" else 8
        require(workers == 64 and size == 16384 and cap in (8, 16, 32, 64, 128)
                and count == (2048 if mode == "large" else
                              {64: 16384, 128: 32768}.get(cap, 5120))
                and all(s["RetainedBytes"] == cap*MIB for s in after), "window")
    elif mode == "soak":
        require(workers == 1 and duration >= 3600*SECOND, "short soak")
    elif mode in ("paired", "short"):
        require(size in (128, 1024, 16384) and workers in (1, 4, 16, 64), "cell")
        if mode == "short":
            require(count == 128 and t["Warm"] == 8, "short count")
        else:
            require(count <= 2048 and (pair or count == 2048 or duration >= 30*SECOND)
                    and (size < 16384 or (count+t["Warm"])*size <= 30*MIB), "paired")
    else:
        raise ValueError("unsupported mode")
    ratios = []
    for a, b in zip(before, after):
        require(set(a["Written"]) == set(b["Written"]), "write classes")
        delta = [number(b["Written"][k])-number(v) for k, v in a["Written"].items()]
        require(min(delta) >= 0 and sum(delta) > 0, "writes")
        ratios.append(sum(delta)/(size*count))
    local = [b["Diagnostics"]["Compactions"]-a["Diagnostics"]["Compactions"]
             for a, b in zip(before, after)]
    removed = [b["Diagnostics"]["SegmentsRemoved"]-a["Diagnostics"]["SegmentsRemoved"]
               for a, b in zip(before, after)]
    turns = None
    if mode in ("window", "soak"):
        capacity = 512*1024 if mode == "soak" else cap*MIB
        turns = advances(rows, capacity, size, strict)
    return dict(mode=mode, count=count, per_second=count*SECOND/duration,
                p95_ms=sorted(t["LatencyNS"])[math.ceil(.95*count)-1]/1e6,
                outstanding=active, peak_kib=peak, gap_ms=gap/1e6, writes=ratios,
                cluster_writes=sum(ratios), worst_voter=max(ratios),
                local=local, removed=removed, turns=turns, release_credit=False)


def gates(result):
    """Report independent failures without pooling unrelated scopes."""
    reasons = []
    def check(ok, msg):
        if not ok:
            reasons.append(msg)
    if result["mode"] in ("window", "soak", "large", "sustained"):
        check(result["peak_kib"] <= GATES["rss_kib"], "RSS")
        check(max(result["writes"]) <= GATES["writes"], "write amplification")
    if result["mode"] in ("window", "soak"):
        check(min(result["removed"]) >= GATES["removals"], "segment removals")
        check(min(result["local"]) >= (10 if result["mode"] == "soak" else 8),
              "local compactions")
        if result["mode"] == "soak":
            check(result["turns"] >= GATES["turns"], "disjoint advances")
        elif result["count"] > 5120:
            check(result["turns"] >= 2, "extended advances")
    return reasons


def series(trials):
    """Group raw exclusive measurement rows by workload on one identity."""
    seen, cells, reasons = set(), {}, []
    identity = None
    for row, t in trials:
        require(row["id"] not in seen, "repeated ID")
        seen.add(row["id"])
        require(row["states"] == ["planned", "running", "completed"], "run state")
        key = tuple(row[k] for k in ("source", "binary", "driver", "machine", "durability"))
        require(all(key) and (identity is None or identity == key), "mixed identities")
        identity = key
        result = audit(t)
        reasons.extend((row["id"], why) for why in gates(result))
        cells.setdefault((t["Mode"], t["Producers"]), []).append((t, result))
    require(len(seen) == 55 and sorted(t["Phase"] for t, _ in
            cells.get(("scheduled", 16), [])) == [10, 50, 100, 400, 1000],
            "incomplete schedule")
    metrics = {}
    for mode, n, field, target in [("sustained", 16, "per_second", GATES["throughput"]),
                                   ("sustained", 1, "p95_ms", GATES["p95_ms"]),
                                   ("steady-kill", 16, "read_ms", GATES["recovery_ms"]),
                                   ("turnover-kill", 16, "read_ms", GATES["recovery_ms"])]:
        rows = cells.get((mode, n), [])
        if field == "read_ms":
            require(sorted(t["Phase"] for t, _ in rows) == list(range(GATES["kills"])),
                    "incomplete kill phases")
            data = [t["ReadNS"]/1e6 for t, _ in rows]
        else:
            require(len(rows) == GATES["minutes"], "incomplete sustained series")
            data = [r[field] for _, r in rows]
        mid = statistics.median(data)
        q = statistics.quantiles(data, method="inclusive")
        metrics[f"{mode}/{n}"] = dict(values=data, median=mid, iqr=q[2]-q[0])
        if (mid < target if field == "per_second" else mid > target):
            reasons.append((mode, field))
    return dict(metrics=metrics, failures=reasons, release_credit=False)


if __name__ == "__main__":
    for filename in sys.argv[1:]:
        result = audit(load(filename))
        print(json.dumps(dict(result, failures=gates(result)), allow_nan=False))
        if gates(result):
            raise SystemExit(1)
