"""Generated in memory. No token, job export, release verdict or artifact."""
import copy
import gzip
import hashlib
import json
import unittest

from assess6 import evaluate, periodic, quantiles, series, verify_recovery
from decision6 import bound, check_env, extended_target, inventory
from inspect6 import inspect
from plan6 import cell, plan, placements, provenance, rows


def fixture():
    def attempt(worker, seq, i):
        return dict(Worker=worker, Sequence=seq, Offset=i+1, Channel=0,
                    StartNS=i*10, EndNS=i*10+5, Outcome="receipt")

    def obs(at, high):
        def status(i):
            return dict(ID=i, Term=2, Applied=high, Commit=high, Last=high, Stopped=False,
                        Events=high, FirstReadableOffset=1, RetainedBytes=high*1024,
                        Written=dict(WAL=high*1050, Snapshot=0, Manifest=high),
                        Diagnostics=dict(Packed=True, Extended=False, TickMS=60, QueuePeak=1,
                                         QueueWaitNS=0, Groups=high, GroupAppends=high,
                                         TickDelayNS=0, HeapInUse=10, PinnedBytes=0,
                                         RetiredBytes=0, LagExpirations=0,
                                         AppendLimit=8, Compactions=0, Installs=0,
                                         SegmentsRemoved=0, ReclaimedBytes=0,
                                         UnmeasuredUnlinks=0, UnlinkedAllocatedBytes=0))
        return dict(AtNS=at, Status=[status(i) for i in (1, 2, 3)], Errors=[])

    return dict(synthetic=True, Mode="sustained", Size=1024, Producers=1, Batch=8,
                DefaultBatch=True, LongLoad=False, CyclePair=False, Phase=0,
                WindowMiB=0, PackedSnapshots=True, VariedPayload=False, Supplement=False,
                Warm=8, DurationNS=60*10**9, WarmNS=2*10**9, Syncs=128, Missed=0,
                History=[attempt(0, i+1, i+8) for i in range(128)],
                WarmHistory=[attempt(i+64, 1, i) for i in range(8)],
                Startup=dict(Stage="ready", WarmIssued=8, BarrierNS=[10]),
                ListenerSlots=8, DedicatedChannels=False, Failed=[], InvalidOffsets=False,
                CapacityLimited=False, Success=128, Attempts=128, LatencyNS=[5]*128,
                ServiceNS=[5]*128, Accounting=dict(Issued=128, Receipts=128, Rejected=0,
                    Pending=0, Unknown=0, Outstanding=640/(60*10**9)),
                VoterPIDs=[1, 2, 3], SamplePIDs=[[1, 2, 3]]*601, SampleFailures=[],
                RSSSeries=[[1+i*10**8, 300] for i in range(601)], VoterRSSKiB=[[100]*3]*601,
                Samples=601, RSSKiB=300, Before=obs(2, 8), Series=[],
                Foreground=obs(60*10**9+2, 136), After=obs(60*10**9+3, 136))


class Contract(unittest.TestCase):
    def test_complete(self):
        t = fixture()
        c = cell("sustained", 1)
        r = evaluate(c, t)
        self.assertEqual(r["failures"], [])
        self.assertEqual(r["writes"], [1051/1024]*3)
        for patch in (dict(DurationNS=t["DurationNS"]-1), dict(Missed=1),
                      dict(Samples=600), dict(Attempts=127), dict(Batch=64),
                      dict(History=t["History"][:-1]), dict(SampleFailures=[3]),
                      dict(DefaultBatch=False), dict(LatencyNS=[0]*128),
                      dict(VoterPIDs=[1, 1, 3]), dict(RSSKiB=299),
                      dict(Accounting=dict(t["Accounting"], Pending=1))):
            with self.assertRaises(ValueError):
                evaluate(c, dict(t, **patch))
        for key in ("WAL", "Manifest"):
            changed = copy.deepcopy(t)
            changed["After"]["Status"][0]["Written"][key] = 0
            with self.assertRaises(ValueError):
                evaluate(c, changed)
        t["After"]["Status"].pop()
        with self.assertRaises(ValueError):
            evaluate(c, t)
        with self.assertRaises((ValueError, KeyError)):
            verify_recovery(t)

    def test_set(self):
        for shard in plan["shards"]:
            cells = rows(shard)
            starts = [dict(label=k, cell=c) for k, c in cells.items()]
            ends = [dict(label=k, sha=str(i)) for i, k in enumerate(cells)]
            raw = {e["sha"]: dict(evidence_id=e["label"]) for e in ends}
            inventory(cells, starts, ends, raw)
            for a, b in ((starts[:-1], ends), (starts*2, ends), (starts, ends[:-1]),
                         (starts, ends*2), (starts, [dict(ends[0], sha="x"), *ends[1:]])):
                with self.assertRaises(ValueError):
                    inventory(cells, a, b, raw)
        self.assertEqual(len(rows("compare-16384-64")), 227)
        self.assertEqual(len(rows("compare-128-1")), 107)

    def test_identity(self):
        identity = dict(source="a"*40, tree="b"*40, protocol="c"*64,
                        run="1", attempt="1", shard="check", version=6)
        binaries = dict(voter="f"*64, driver="e"*64)
        env = dict(identity, binaries=binaries,
                   host=dict(platform="linux/amd64", go="go1.27.5", procs=3, ram=1,
                             free=10**10, kernel="test", cpu="test", image="test"))
        label = "ubuntu-26.04"
        check_env(env, identity, label, binaries)
        for patch in [dict(source="x"), dict(tree="x"), dict(version=5), dict(attempt="2"),
                      dict(protocol="x"), dict(binaries=dict(binaries, driver="b"*64)),
                      dict(host=dict(env["host"], platform="darwin/arm64"))]:
            with self.assertRaises(ValueError):
                check_env(dict(env, **patch), identity, label, binaries)
        job = dict(head_sha=identity["source"], run_id=1, run_attempt=1, labels=[label],
                   status="completed", conclusion="success")
        bound(job, identity, label)
        for state in ("cancelled", "failure", "skipped", None):
            with self.assertRaises(ValueError):
                bound(dict(job, conclusion=state), identity, label)

    def test_persisted_bytes(self):
        identity = dict(source="a"*40, tree="b"*40, protocol="c"*64, run="1", attempt="1")
        env = dict(identity, system="ubuntu-26.04", shard="hour", job=1, version=6,
                   host=dict(platform="linux/amd64"), provenance=provenance("hour"))
        raw = json.dumps(fixture(), sort_keys=True).encode()
        sha = hashlib.sha256(raw).hexdigest()
        label, = rows("hour")
        meta = dict(label=label, sha=sha, size=len(raw), exit=1)
        prefix = (json.dumps(env)+"\n"+json.dumps(meta)+"\n").encode()

        def read(data):
            return list(inspect(gzip.compress(data), identity, "ubuntu-26.04", "hour", 1))

        self.assertEqual(read(prefix+raw), [(1, label, sha, 1)])
        for attr in ("scripts", "plan_sha256"):
            altered = copy.deepcopy(env)
            del altered["provenance"][attr]
            with self.assertRaises(ValueError):
                read((json.dumps(altered)+"\n"+json.dumps(meta)+"\n").encode()+raw)
        for bad in (prefix+raw[:-1], prefix+raw+b"x", prefix+raw*2,
                    prefix.replace(sha.encode(), b"e"*64)+raw):
            with self.assertRaises(ValueError):
                read(bad)

    def test_extended_target(self):
        def view():
            return dict(Status=[dict(Diagnostics=dict(MemoryTarget=52*1024**2)) for _ in range(3)])
        life = dict(Rejoin=view(), BeforeCold=view(), Cold=view())
        t = dict(Before=view(), After=view(), ExtendedCheck=life)
        extended_target(t)
        for obs in [t["Before"], t["After"], *life.values()]:
            for voter in obs["Status"]:
                voter["Diagnostics"]["MemoryTarget"] = 0
                with self.assertRaises(ValueError):
                    extended_target(t)
                voter["Diagnostics"]["MemoryTarget"] = 52*1024**2

    def test_placement(self):
        expected = [row for k in plan["shards"] for row in rows(k).items()]
        self.assertEqual(len(expected), 1921)
        self.assertEqual(len(dict(expected)), 1921)
        for system in plan["platforms"]:
            actual = [r for j in placements(system) for r in rows(j).items()]
            self.assertEqual(actual, expected)
        for job, group in plan["mac_jobs"].items():
            for wrong in (group[:-1], group*2, group[::-1]):
                plan["mac_jobs"][job] = wrong
                try:
                    with self.assertRaises(ValueError):
                        placements("macos-26")
                finally:
                    plan["mac_jobs"][job] = group

    def test_periodic(self):
        t = fixture()
        sample = dict(t["Before"], StatusStartNS=[4, 6, 5], StatusNS=[9, 2, 5],
                      StatusErrors=[[0]*32]*3, StartedNS=3, AtNS=13)
        t["Series"] = [sample]
        self.assertEqual(periodic(t), dict(observations=1, skew_ns=2, status_ns=9))
        for bad in (dict(AtNS=12), dict(StatusNS=[9, 0, 1]), dict(StartedNS=1),
                    dict(Errors=["unknown"]), dict(StatusErrors=[[1]*32]*3),
                    dict(StatusStartNS=[5, 6]), dict(Status=sample["Status"][1:])):
            t["Series"] = [dict(sample, **bad)]
            with self.assertRaises(ValueError):
                periodic(t)
        t["Series"] = [sample, sample]
        with self.assertRaises(ValueError):
            periodic(t)

    def test_comparison_strata(self):
        shard = "compare-16384-1"
        pairs = []
        counter = 0
        for c in rows(shard).values():
            rate = 1
            if c["study"] == "paired" and c["arm"] == "sequence":
                rate = 100*(counter % 4+1)+counter//4
                counter += 1
            pairs.append((c, dict(rate=rate, ms=[1, 2, 3, rate+4],
                                  first=[1, 1, 2, 3], last=[3, 4, 5, 6])))
        groups, failures = series(shard, pairs)
        self.assertEqual(failures, [])
        self.assertEqual(groups["c6/aa/c6/0"]["n"], 2)
        self.assertEqual(groups["c2/matched/c1/0"]["n"], 5)
        self.assertNotIn("first", groups["c6/short/c1/0"])
        for pos in range(4):
            metric = groups[f"c6/paired/sequence/{pos}"]
            self.assertEqual(metric["rate"], [100*(pos+1)+2, 2])
            self.assertEqual(metric["maximum"], 100*(pos+1)+8)
            self.assertEqual(metric["first"][0], [1, 0])
            self.assertEqual(metric["last"][2], [5, 0])
        for bad in (pairs[:-1], pairs[::-1], pairs[:1]+pairs[:-1]):
            with self.assertRaises(ValueError):
                series(shard, bad)

    def test_numerical(self):
        self.assertEqual(quantiles(list(range(1, 101))), [50, 95, 99, 100])
        with self.assertRaises(ValueError):
            quantiles([1, float("nan")])
        pairs = [(c, dict(ms=[10, 30, 35, 40], rate=400)) for c in rows("sustain").values()]
        self.assertEqual(series("sustain", pairs)[1], [])
        with self.assertRaises(ValueError):
            series("sustain", pairs[:-1])
        for _, row in pairs:
            row["rate"] = 399
        self.assertEqual(series("sustain", pairs)[1], ["rate"])


if __name__ == "__main__":
    unittest.main()
