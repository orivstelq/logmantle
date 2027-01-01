import subprocess
import sys
import tempfile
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
        with tempfile.NamedTemporaryFile() as first, open(first.name, "rb") as second:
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
            run([g.FLOOR+111, g.FLOOR+9],
                [sys.executable, "-c", "import time; time.sleep(10)"])
        self.assertTrue(any("pid" in e for e in events))
        self.assertEqual(run([g.FLOOR+111]*50, ["true"]), 0)

    def test_interruption(self):
        job = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"],
                               start_new_session=True)
        g.cancel(job)
        self.assertIsNotNone(job.returncode)


if __name__ == "__main__":
    unittest.main()
