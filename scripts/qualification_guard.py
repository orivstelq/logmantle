"""Serial qualification jobs with a byte budget on the owner's Mac.

Call from the repository root. Supply the incremental peak (including
output), plus the reserve for cancellation latency and competing writes.
Serialize cooperating launches on the same host via the temporary directory.
Also reserve for a historical burst and ordinary loss during detection and
reaping. These bounds cannot constrain arbitrary other writers.
"""
import argparse
import fcntl
import math
import os
from pathlib import Path
import queue
import signal
import subprocess
import sys
import threading
import time

FLOOR = 40_000_000_000
STALE_SECONDS = 2.0
# Last ordinary reading through the historical post-cancel minimum.
BURST_BYTES = 40_937_938_944 - 39_861_821_440
OTHER_BYTES_PER_SECOND = 45_272_529
REAP_SECONDS = 3.25


def external(interval):
    if not math.isfinite(interval) or not 0 < interval <= 0.2:
        raise ValueError("invalid capacity interval")
    return BURST_BYTES + math.ceil(OTHER_BYTES_PER_SECOND *
                                  (interval + STALE_SECONDS + REAP_SECONDS))


class Pause(Exception):
    """No safe admission, or a running job must be stopped."""


def required(peak, shutdown, reserved=0):
    if (any(type(x) is not int for x in (peak, shutdown, reserved))
            or peak < 0 or shutdown <= 0 or reserved < 0):
        raise ValueError("invalid reservation")
    return FLOOR + peak + shutdown + reserved + 1


def check(free, peak, shutdown, reserved=0, age=0):
    if type(free) is not int or not math.isfinite(age) or not 0 <= age <= STALE_SECONDS:
        raise Pause("missing or stale capacity sample")
    need = required(peak, shutdown, reserved)
    if free < need:
        raise Pause(f"free={free} required={need} shortfall={need-free}")


def reserve(handle):
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        raise Pause("another job holds the capacity reservation") from exc


def available(paths):
    # The same APFS capacity can appear at several mount points. Never
    # sum free space. Charge the whole envelope to every backing volume.
    values = []
    for path in paths:
        fs = os.statvfs(path)
        if fs.f_frsize <= 0 or fs.f_bavail < 0:
            raise Pause("unavailable filesystem measurement")
        values.append(fs.f_bavail * fs.f_frsize)
    return values


def cancel(group, grace=2.0):
    try:
        os.killpg(group.pid, signal.SIGTERM)
        # Do not probe with killpg(0), which can report EPERM on Darwin
        # after the group leader exits. Allow children to close first.
        try:
            group.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            os.killpg(group.pid, signal.SIGKILL)
        else:
            try:
                groups = subprocess.check_output(
                    ["ps", "-axo", "pgid="], text=True, timeout=1).split()
            except (OSError, subprocess.SubprocessError):
                # The owned group may still have writers.
                os.killpg(group.pid, signal.SIGKILL)
                raise
            if str(group.pid) in groups:
                time.sleep(0.25)
                os.killpg(group.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    finally:
        group.wait()


def supervise(paths, peak, shutdown, command, health=lambda: None,
              record=lambda **kw: None, probe=available, interval=0.2, reserved=0):
    required(peak, shutdown, reserved)
    allowance = reserved + external(interval)
    samples = queue.Queue(maxsize=1)
    done = threading.Event()

    def observe():
        while not done.is_set():
            start = time.monotonic()
            try:
                sample = probe(paths)
                if (not sample or len(sample) != len(paths)
                        or any(type(x) is not int or x < 0 for x in sample)):
                    raise Pause("incomplete measurement")
                samples.put((start, min(sample), sample), timeout=STALE_SECONDS)
            except queue.Full:
                return
            except Exception as exc:
                try:
                    samples.put((start, None, str(exc)), timeout=STALE_SECONDS)
                except queue.Full:
                    pass
                return
            done.wait(interval)

    def read():
        try:
            at, free, values = samples.get(timeout=STALE_SECONDS)
        except queue.Empty as exc:
            raise Pause("measurement deadline exceeded") from exc
        check(free, 0, 1, age=time.monotonic()-at)
        return free, values, at

    job = None
    low = None
    previous = {}
    try:
        health()
        threading.Thread(target=observe, daemon=True).start()
        low, values, at = read()
        record(available=values, minimum=required(peak, shutdown, allowance),
               reserved=allowance)
        check(low, peak, shutdown, allowance, time.monotonic()-at)
        if not command:
            return 0
        def interrupt(signum, frame):
            raise Pause(f"interrupted by signal {signum}")
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            previous[sig] = signal.signal(sig, interrupt)
        initial = values
        job = subprocess.Popen(command, start_new_session=True)
        record(pid=job.pid)
        last = time.monotonic()
        while True:
            free, values, at = read()
            low = min(low, free)
            check(free, 0, shutdown, allowance, time.monotonic()-at)
            if any(a-b > peak for a, b in zip(initial, values)):
                raise Pause("growth exceeded active reservation")
            code = job.poll()
            if code is not None:
                return code
            if time.monotonic() - last >= 2:
                health()
                last = time.monotonic()
                record(free=free)
    finally:
        done.set()
        for sig in previous:
            signal.signal(sig, signal.SIG_IGN)
        try:
            if job is not None and job.poll() is None:
                cancel(job)
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
            record(min_free=low)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peak", required=True, type=int)
    parser.add_argument("--shutdown", required=True, type=int)
    parser.add_argument("--reserved", default=0, type=int)
    parser.add_argument("--volume", action="append", default=[])
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    paths = [".", os.getenv("TMPDIR", "/tmp"), *args.volume]
    paths.extend(subprocess.check_output(
        ["go", "env", "GOCACHE", "GOMODCACHE"], text=True).splitlines())
    cmd = args.command
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    # All cooperating worktrees on this account use the same parent.
    # Lock the directory descriptor without creating a file at the floor.
    fd = os.open(paths[1], os.O_RDONLY | os.O_DIRECTORY)
    try:
        reserve(fd)
        with Path(__file__).open("rb") as lock:
            reserve(lock)
            return supervise(paths, args.peak, args.shutdown, cmd,
                             reserved=args.reserved,
                             record=lambda **kw: print(kw, file=sys.stderr, flush=True))
    finally:
        os.close(fd)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (Pause, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"qualification paused: {error}", file=sys.stderr)
        sys.exit(77)
