import subprocess
import sys
import os
from pathlib import Path
from unittest.mock import patch
import unittest

import qualification_guard as g


class BudgetTests(unittest.TestCase):
    def test_boundary(self):
        for free in (g.FLOOR, g.FLOOR-1, g.FLOOR+30):
            with self.assertRaises(g.Pause):
                g.check(free, 20, 10)
        g.check(g.FLOOR+31, 20, 10)
        g.check(41_000_000_000, 400_000_000, 150_000_000)
        with self.assertRaises(g.Pause):
            g.check(g.FLOOR+31, 20, 10, reserved=1)

    def test_unavailable(self):
        for free, age in ((None, 0), (g.FLOOR+100, 3)):
            with self.assertRaises(g.Pause):
                g.check(free, 0, 1, age=age)
        with self.assertRaises(g.Pause):
            g.supervise(["missing"], 20, 10, [], probe=lambda _: [])

    def test_exclusive(self):
        with Path(__file__).open("rb") as first, Path(__file__).open("rb") as second:
            g.reserve(first)
            with self.assertRaises(g.Pause):
                g.reserve(second)
            first.close()
            g.reserve(second)

    def test_drop_and_resume(self):
        events = []
        def run(values, cmd):
            it = iter(values)
            return g.supervise(["."], 100, 10, cmd, interval=.02,
                               probe=lambda _: [next(it)],
                               record=lambda **kw: events.append(kw))
        with self.assertRaises(g.Pause):
            run([g.FLOOR+25], ["false"])
        self.assertFalse(any("pid" in e for e in events))
        with self.assertRaises(g.Pause):
            run([g.FLOOR+111+g.external(.02), g.FLOOR+109+g.external(.02)],
                [sys.executable, "-c", "import time; time.sleep(10)"])
        self.assertTrue(any("pid" in e for e in events))
        self.assertEqual(run([g.FLOOR+111+g.external(.02)]*50, ["true"]), 0)

    def test_historical_excursion(self):
        for free in (40_933_625_856, 40_937_938_944, 40_040_984_576, 39_863_013_376):
            with self.assertRaises(g.Pause):
                g.supervise(["."], 1, 1, [], probe=lambda _: [free])
        need = g.required(60_000_000, 180_000_000, g.external(.2))
        self.assertLess(need, 45_000_000_000)
        self.assertEqual(g.supervise(["."], 60_000_000, 180_000_000, [],
                                     probe=lambda _: [need]), 0)
        with self.assertRaises(g.Pause):
            g.supervise(["."], 60_000_000, 180_000_000, [],
                        reserved=1, probe=lambda _: [need])
        self.assertGreater(need-60_000_000-180_000_000-g.external(.2), g.FLOOR)

    def test_nonminimum_volume_growth(self):
        start = g.required(100, 10, g.external(.02))
        it = iter([[start, start+2000], [start, start+1899]])
        with self.assertRaisesRegex(g.Pause, "growth exceeded"):
            g.supervise(["a", "b"], 100, 10, ["sleep", "5"], interval=.02,
                        probe=lambda _: next(it))

    def test_invalid_measurement(self):
        with self.assertRaises(g.Pause):
            g.supervise(["a", "b"], 100, 10, [],
                        probe=lambda _: [50_000_000_000, float("nan")])
        with self.assertRaises(g.Pause):
            g.check(50_000_000_000, 1, 1, age=float("nan"))
        with patch.object(g, "STALE_SECONDS", 0.01), self.assertRaises(g.Pause):
            g.supervise(["."], 1, 1, [], probe=lambda _: [50_000_000_000],
                        record=lambda **kw: g.time.sleep(0.02))

    def test_directory_lock(self):
        a = os.open(".", os.O_RDONLY | os.O_DIRECTORY)
        b = os.open(".", os.O_RDONLY | os.O_DIRECTORY)
        try:
            g.reserve(a)
            with self.assertRaises(g.Pause):
                g.reserve(b)
        finally:
            os.close(a)
            os.close(b)

    def test_interruption(self):
        job = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"],
                               start_new_session=True)
        g.cancel(job)
        self.assertIsNotNone(job.returncode)


if __name__ == "__main__":
    unittest.main()
