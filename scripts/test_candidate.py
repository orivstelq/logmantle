import copy
import hashlib
import runpy
import tempfile
import unittest
from pathlib import Path

gate = runpy.run_path("scripts/evaluate-candidate.py")
audit = gate["check"]


class EvidenceTests(unittest.TestCase):
    def test_packed_generations(self):
        verify = gate["matrix"]["packed_generations"]
        verify(dict(ManifestGenerations=[[5, 9, 3], [90, 40, 88]]))
        for row in ([], [[0]*3, [2]*3], [[1]*3, [2, 1, 3]], [[1]*3, [2, 3]],
                    [[1]*3, [True]*3], [[1]*3, [2]*3, [3]*3]):
            with self.assertRaises(ValueError):
                verify(dict(ManifestGenerations=row))

    def test_log_identity(self):
        read = runpy.run_path("scripts/retrieve-public.py")
        identity = read["timing_identity"]
        row = dict(source="f"*40, machine="12", durability="synchronous",
                   binary="a"*64, driver="b"*64)
        self.assertEqual(identity(row, "f"*40, "12"), ("a"*64, "b"*64))
        for key, value in (("source", "e"*40), ("machine", "13"), ("durability", ""),
                           ("binary", "b"*64), ("driver", "bad")):
            with self.assertRaises(ValueError):
                identity(dict(row, **{key: value}), "f"*40, "12")
        self.assertEqual(len(read["expected"]("timing", False)), 135)
        self.assertEqual(len(read["expected"]("timing", True)), 95)

    def test_soak_settings(self):
        verify = runpy.run_path("scripts/endurance-check.py")["verify_soak"]
        point = dict(Status=[dict(ID=i, Diagnostics=dict(Packed=True, Extended=False, TickMS=60))
                             for i in (1, 2, 3)])
        t = dict(Mode="soak", Before=point, Series=[copy.deepcopy(point)],
                 Foreground=point, After=point, PackedSnapshots=True,
                 Failed=None, Attempts=10, Success=10, Missed=0)
        verify(t)
        for k, value in (("TickMS", 50), ("Packed", False), ("Extended", True)):
            wrong = copy.deepcopy(t)
            wrong["Series"][0]["Status"][1]["Diagnostics"][k] = value
            with self.assertRaises(ValueError):
                verify(wrong)
        with self.assertRaisesRegex(ValueError, "incomplete soak writes"):
            verify(dict(t, PackedSnapshots=False, Failed=[{}], Success=9))

    def test_planned_set(self):
        names = gate["ids"]()
        self.assertEqual(len(names), 1230)
        rows = [dict(id=n) for n in names]
        gate["verify_sets"](rows, rows, names)
        for invalid in (rows[:-1], rows+[rows[0]], rows+[dict(id="extra")]):
            with self.assertRaises(ValueError):
                gate["verify_sets"](rows, invalid, names)

    def test_dependencies(self):
        jobs = {k: dict(result="success") for k in gate["jobs"]}
        self.assertFalse(gate["dependencies"](jobs))
        for outcome in ("cancelled", "skipped", "failure", "timed_out", None):
            jobs["verify"]["result"] = outcome
            self.assertEqual(gate["dependencies"](jobs), ["verify"])
        del jobs["windows"]
        with self.assertRaises(ValueError):
            gate["dependencies"](jobs)

    def test_positive_integrity_never_promotes(self):
        jobs = {k: dict(result="success") for k in gate["jobs"]}
        report = gate["hosted"](jobs)
        self.assertEqual(report["hosted_suite_integrity"], "dependencies succeeded")
        self.assertFalse(report["release_credit"])
        self.assertEqual(report["status"], "HOLD")
        for k in jobs:
            with self.assertRaises(ValueError):
                gate["hosted"]({j: v for j, v in jobs.items() if j != k})
            bad = dict(jobs, **{k: dict(result="skipped")})
            self.assertEqual(gate["hosted"](bad)["failed_or_unavailable"], [k])

    def test_frozen_inputs(self):
        binaries = {rev: "1"*64 for rev, tree in gate["matrix"]["sources"].values()}
        binaries.update({"a"*40: "2"*64, "c2": "3"*64, "c5": "4"*64})
        p = gate["frozen_plan"]("a"*40, "b"*40, "c"*64, binaries)
        gate["validate_plan"](p)
        args = runpy.run_path("scripts/reference-plan.py")["arguments"]
        commands = {s["id"]: args(s) for s in p["trials"]}
        self.assertEqual(sum("-supplement-512" in a for a in commands.values()), 120)
        self.assertEqual(sum("-extended-window" in a for a in commands.values()), 4)
        self.assertNotIn("-packed-snapshots", commands["soak"])
        for k in p:
            with self.assertRaises((ValueError, KeyError)):
                gate["validate_plan"]({j: v for j, v in p.items() if j != k})
        for change in (dict(Batch=1), dict(driver="5"*64), dict(Size=0), dict(minimum_ns=False)):
            bad = dict(p, trials=[dict(p["trials"][0], **change)] + p["trials"][1:])
            with self.assertRaises(ValueError):
                gate["validate_plan"](bad)
        with self.assertRaises(ValueError):
            gate["validate_plan"](dict(p, synthetic=True))
        for k in binaries:
            with self.assertRaises(ValueError):
                gate["validate_plan"](dict(p, binaries={a: b for a, b in binaries.items() if a != k}))

    def test_raw(self):
        with tempfile.TemporaryDirectory() as temp:
            digest = hashlib.sha256(b"{}").hexdigest()
            path = Path(temp)/digest
            path.write_bytes(b"{}")
            self.assertEqual(gate["verify_raw"](Path(temp), digest), {})
            path.write_bytes(b"[]")
            with self.assertRaises(ValueError):
                gate["verify_raw"](Path(temp), digest)

    def test_trial_log(self):
        import contextlib
        import io
        from trial_evidence import approved, emit, extract
        from unittest.mock import patch
        for value in ("file/path", "a token", "diagnostic: unknown", float("inf")):
            self.assertFalse(approved(dict(Status=[dict(Err=value)])))
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/"trial"
            path.write_bytes(b'{"Success":42,"Stage":"ready"}')
            output = io.StringIO()
            with patch.dict("os.environ", GITHUB_REPOSITORY="orivstelq/logmantle",
                            RUNNER_ENVIRONMENT="github-hosted"), contextlib.redirect_stdout(output):
                self.assertTrue(emit("fixture", path))
            log = Path(temp)/"log"
            log.write_text(output.getvalue())
            key, = extract(log, temp)
            self.assertEqual((Path(temp)/key).read_bytes(), path.read_bytes())
            data = output.getvalue().replace("TRIAL5 ", "\ufeffTRIAL5 ")
            log.write_text(data)
            other = Path(temp)/"fresh"
            other.mkdir()
            self.assertEqual(set(extract(log, other)), {key})
            log.write_text(output.getvalue().splitlines()[0])
            with self.assertRaises(ValueError):
                extract(log, temp)

    def test_conditions(self):
        spec = {k: "a"*(40 if k in ("source", "tree") else 64)
                for k in ("source", "tree", "driver", "binary", "checker", "protocol")}
        spec.update(minimum_ns=60*10**9)
        row = dict(spec, states=["planned", "running", "completed"], machine="a"*64,
                   elapsed_ns=60*10**9, exit=0, traits=gate["traits"], raw="a"*64, timed_out=False)
        gate["validate_row"](spec, row, "a"*64)
        for missing in set(row)-{"minimum_ns"}:
            with self.assertRaises((ValueError, KeyError)):
                gate["validate_row"](spec, {k: v for k, v in row.items() if k != missing}, "a"*64)
        for change in (dict(states=["completed"]), dict(exit=1), dict(timed_out=True),
                       dict(elapsed_ns=60*10**9-1), dict(tree="f"*40), dict(machine="unknown"),
                       dict(traits=dict(row["traits"], quiet=False)), dict(raw="0"*64)):
            with self.assertRaises(ValueError):
                gate["validate_row"](spec, dict(row, **change), "a"*64)

    def test_real_cell(self):
        t = dict(Mode="steady-kill", PackedSnapshots=True, Size=1024, Producers=16, Batch=8, Phase=3)
        row = dict(source="a"*40, tree="b"*40)
        gate["verify_cell"]("steady-kill-16-3-0", t, row, row["source"], row["tree"])
        for key in ("turnover-kill-16-3-0", "steady-kill-16-2-0", "window-64"):
            with self.assertRaises(ValueError):
                gate["verify_cell"](key, t, row, row["source"], row["tree"])

    def test_control_schedule(self):
        report = runpy.run_path("scripts/retrieve-public.py")
        driver = runpy.run_path("scripts/hosted-series.py")
        names = set()
        for mode, workers, phase, i in driver["plan"]():
            for ms in (driver["intervals"](phase) if mode.endswith("kill") else (0,)):
                suffix = f"-tick{ms}" if ms else ""
                names.add(f"{mode}-{workers}-{phase}-{i}{suffix}")
        self.assertEqual(len(names), 135)
        self.assertEqual(names, report["expected"]("timing", False))
        self.assertEqual(len(report["expected"]("timing", True)), 95)

    def test_schedule_clock(self):
        t = dict(DurationNS=10**10, Phase=10, Producers=16, Success=2, Missed=98,
                 ScheduledSlots=[0, 99], LatencyNS=[7, 13], ServiceNS=[5, 10],
                 History=[dict(Worker=0, StartNS=2, EndNS=7),
                          dict(Worker=3, StartNS=9900000003, EndNS=9900000013)])
        self.assertEqual(audit["arrivals"](t), [2, 3])
        for change in (dict(DurationNS=9999999999), dict(ScheduledSlots=[0, 0]),
                       dict(ScheduledSlots=[1, 99]), dict(ScheduledSlots=[0, 115]),
                       dict(Missed=97), dict(LatencyNS=[7, 10]), dict(ServiceNS=[5, 9])):
            with self.assertRaises(ValueError):
                audit["arrivals"](dict(t, **change))

    def test_preparation_crossing(self):
        t = dict(DurationNS=10**10, Phase=10, Producers=16, Success=1, Missed=99,
                 ScheduledSlots=[0], LatencyNS=[7], ServiceNS=[5],
                 History=[dict(Worker=0, StartNS=2, EndNS=7)],
                 SlotMisses=[dict(Slot=i, AvailableNS=i*10**8, WakeNS=i*10**8+5,
                                  PreparedNS=(i+1)*10**8+1) for i in range(1, 100)])
        t["DurationNS"] += 100
        self.assertEqual(audit["arrivals"](t), [2])
        bad = copy.deepcopy(t)
        bad["SlotMisses"][0]["PreparedNS"] = 2*10**8
        with self.assertRaises(ValueError):
            audit["arrivals"](bad)
        t["History"][0].update(StartNS=10**8+1, EndNS=10**8+6)
        t["LatencyNS"] = [10**8+6]
        with self.assertRaises(ValueError):
            audit["arrivals"](t)

    def test_successor_proof(self):
        old = dict(ID=1, IsLeader=True, Term=3, Commit=140)
        leader = dict(ID=2, IsLeader=True, Term=4, Commit=141, Applied=141)
        obs = dict(AtNS=10, Errors=[], Status=[dict(ID=0), leader, dict(ID=3, IsLeader=False)])
        t = dict(LostLeader=1, KillUnixNS=1, Phase=1, ProbeDelayNS=7000000, ReadNS=12,
                 After=dict(Status=[old]), PostKill=[obs], Warm=8, Success=128,
                 RecoveredHigh=137, FirstAppend=138, RetryOffset=137, RetryDuplicate=True,
                 ProbeOutcome="acknowledged", ProbeOffset=137, RecoveredProbe=137)
        audit["recovery"](t)
        audit["recovery"](dict(t, ProbeOutcome="unknown_mutation", ProbeOffset=0,
                               RecoveredHigh=136, FirstAppend=137, RecoveredProbe=0,
                               RetryOffset=138, RetryDuplicate=False))
        for change in (dict(LostLeader=0), dict(ProbeDelayNS=1), dict(FirstAppend=139),
                       dict(RecoveredHigh=136), dict(RetryDuplicate=False), dict(RetryOffset=138),
                       dict(ProbeOutcome="other"), dict(PostKill=[]), dict(PostKill=[obs, obs]),
                       dict(PostKill=[dict(obs, Errors=["missing"])]), dict(RecoveredProbe=0)):
            with self.assertRaises(ValueError):
                audit["recovery"](dict(t, **change))

    def test_complete_synthetic_history(self):
        def attempt(worker, seq, index):
            return dict(Worker=worker, Sequence=seq, Offset=index+1, Channel=0,
                        StartNS=index*10, EndNS=index*10+5, Outcome="receipt")
        t = dict(synthetic=True, Mode="short", Producers=1, Warm=8, DurationNS=1360,
                 History=[attempt(0, i+1, i+8) for i in range(128)],
                 WarmHistory=[attempt(i+64, 1, i) for i in range(8)],
                 Startup=dict(Stage="ready", WarmIssued=8, BarrierNS=[10]),
                 ListenerSlots=8, DedicatedChannels=False, Failed=[], InvalidOffsets=False,
                 CapacityLimited=False, Success=128, Attempts=128, LatencyNS=[5]*128,
                 ServiceNS=[5]*128, Accounting=dict(Issued=128, Receipts=128,
                 Rejected=0, Pending=0, Unknown=0, Outstanding=640/1360))
        self.assertEqual(audit["history"](t)[0], 128)
        for change in (dict(History=t["History"][:-1]), dict(InvalidOffsets=True),
                       dict(CapacityLimited=True), dict(Attempts=127), dict(ListenerSlots=7),
                       dict(ServiceNS=[4]*128), dict(Accounting=dict(t["Accounting"], Unknown=1))):
            with self.assertRaises(ValueError):
                audit["history"](dict(t, **change))

    def test_identity(self):
        t = dict(VoterPIDs=[1, 2, 3], SamplePIDs=[[1, 2, 3]]*2, SampleFailures=[],
                 RSSSeries=[[1, 6], [9, 10]], VoterRSSKiB=[[1, 2, 3], [5, 2, 3]],
                 Before=dict(AtNS=2), Foreground=dict(AtNS=8), Samples=2, RSSKiB=10)
        audit["rss"](t)
        for change in (dict(Samples=1), dict(SampleFailures=[5]), dict(RSSKiB=9),
                       dict(SamplePIDs=[[1, 2, 3], [1, 4, 3]]), dict(VoterPIDs=[1, 1, 3])):
            with self.assertRaises(ValueError):
                audit["rss"](dict(t, **change))

    def test_disjoint(self):
        def group(i):
            return [dict(ID=j, Events=4+i, FirstReadableOffset=1+i, SnapshotIndex=i+3,
                         RetainedBytes=4, Diagnostics=dict(SegmentsRemoved=i, ReclaimedBytes=i,
                                                         UnmeasuredUnlinks=0, PhysicalReclaimedBytes=i))
                    for j in (1, 2, 3)]
        samples = [group(i) for i in range(9)]
        self.assertEqual(audit["advances"](samples, 4, 1), 2)
        for change in (dict(RetainedBytes=3), dict(FirstReadableOffset=8), dict(SnapshotIndex=7),
                       dict(Diagnostics=group(4)[1]["Diagnostics"])):
            invalid = copy.deepcopy(samples)
            invalid[-1][1].update(change)
            self.assertEqual(audit["advances"](invalid, 4, 1), 1)
        del samples[-1][1]["Diagnostics"]["PhysicalReclaimedBytes"]
        with self.assertRaises(KeyError):
            audit["advances"](samples, 4, 1)

    def test_lifetime_costs(self):
        def observation(n):
            return dict(Errors=[], Status=[dict(ID=i, Written=dict(WAL=n, Snapshot=2*n, Manifest=n))
                                            for i in (1, 2, 3)])
        x = dict(Stage="complete", Lagged=2, High=1100, Staged=10, Rejoin=observation(7),
                 RestartIDs=[[1, 4, 3], [5, 6, 7]], BeforeCold=observation(9), Cold=observation(1))
        t = dict(Warm=8, Size=16384, Success=36, VoterPIDs=[1, 2, 3], Before=observation(1),
                 After=observation(5), ExtendedCheck=x)
        costs = audit["restart_cost"](t)
        self.assertEqual([v["WAL"] for v in costs["total"]], [9, 14, 9])
        for change in (dict(Staged=999), dict(High=1110), dict(Cold=observation(-1)),
                       dict(RestartIDs=[[1, 2, 3], [4, 5, 6]]), dict(BeforeCold=observation(6))):
            with self.assertRaises(ValueError):
                audit["restart_cost"](dict(t, ExtendedCheck=dict(x, **change)))

    def test_all_write_classes(self):
        def point(stamp):
            rows = [dict(ID=i, Events=2, FirstReadableOffset=1, Stopped=False,
                         Applied=5, Commit=5, Last=5, RetainedBytes=2,
                         Written=dict(WAL=1, Snapshot=1, Manifest=1, Other=stamp),
                         Diagnostics=dict(Compactions=0, Installs=0, SegmentsRemoved=0,
                                          ReclaimedBytes=0, StagingBytes=stamp)) for i in (1, 2, 3)]
            return dict(AtNS=stamp, Status=rows)
        t = dict(Size=1, Before=point(1), Series=[point(2)], Foreground=point(3), After=point(4))
        list(audit["timeline"](t))
        for key, name in (("Written", "Other"), ("Diagnostics", "StagingBytes")):
            bad = copy.deepcopy(t)
            bad["Foreground"]["Status"][1][key][name] = 0
            with self.assertRaises(ValueError):
                list(audit["timeline"](bad))


if __name__ == "__main__":
    unittest.main()
