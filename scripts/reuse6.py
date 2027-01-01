"""Observe fresh, exclusive allocations on the same filesystem as the voter."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile
import time

M = 1 << 20
CHANGED = 24*M
NOISE = 3*M


def require(value, reason):
    if not value:
        raise ValueError(reason)


def verify(rows, block):
    require(len(rows) == 13 and 0 < block <= 65536, "incomplete filesystem evidence")
    first = rows[0]
    require(first["phase"] == "initial" and first["gen"] == 1 and
            first["allocated"] == 25*M and first["parts"] == 7, "baseline")
    for i in range(4):
        prior, held, one, end = rows[3*i:3*i+4]
        require([r["phase"] for r in (held, one, end)] == ["pinned", "shared", "released"]
                and all(r["gen"] == i+2 and not r["unknown"] for r in (held, one, end)),
                "publication sequence")
        for n, row in ((2, held), (1, one)):
            require(row["readers"] == n and row["retired"] == CHANGED and
                    row["pinned"] == 25*M and row["allocated"] == 49*M and
                    row["parts"] == 13 and row["old"] == 7, "shared generation")
            require(abs(prior["settled"]-row["settled"]-CHANGED) <= NOISE,
                    "unattributed allocation change")
        require(end["allocated"] == 25*M and end["parts"] == 7 and end["old"] == 1
                and not (end["retired"] or end["pinned"] or end["readers"])
                and end["unlinks"]-one["unlinks"] == CHANGED
                and CHANGED <= end["writes"]-prior["writes"] <= CHANGED+block
                and end["descriptor_bytes"] == CHANGED and end["aliases"] == 2,
                "application accounting")
        require(abs(end["held_free"]-one["settled"]) <= NOISE
                and abs(end["settled"]-end["held_free"]-CHANGED) <= NOISE
                and abs(end["settled"]-first["settled"]) <= NOISE,
                "unresolved release or ambient filesystem activity")


def observe(root, process):
    store = root/"store"
    def free():
        s = os.statvfs(root)
        return s.f_bavail*s.f_frsize

    def settled(row):
        samples = []
        for _ in range(6):
            time.sleep(.35)
            samples.append([time.monotonic_ns(), free()])
        row["samples"] = samples
        row["settled"] = samples[-1][1]

    old = {}
    rows = []
    for line in process.stdout:
        if not line.startswith("WITNESS "):
            continue
        row = json.loads(line[8:])
        current = {}
        for p in store.glob("snap-part-*.lm"):
            st = p.stat()
            require(st.st_nlink == 1 and st.st_size == st.st_blocks*512, "indeterminate extent")
            current[st.st_dev, st.st_ino] = p
        row.update(parts=len(current), allocated=sum(p.stat().st_blocks*512 for p in current.values()),
                   old=len(current.keys() & old.keys()))
        if row["phase"] == "shared":
            # The single 1 MiB part is shared by both manifests.
            handles = [(p.open("rb"), hashlib.sha256(p.read_bytes()).digest())
                       for p in old.values() if p.stat().st_size == 4*M]
            require(len(handles) == 6, "missing old extent")
            alias = root/"alias"
            os.link(handles[0][0].name, alias)
            links = alias.stat().st_nlink
            require(links == 2 and os.path.samefile(alias, handles[0][0].name), "hard link")
            alias.unlink()
        if row["phase"] == "released":
            row["aliases"] = links
            row["descriptor_bytes"] = 0
            for handle, expected in handles:
                st = os.fstat(handle.fileno())
                require(st.st_nlink == 0 and hashlib.sha256(handle.read()).digest() == expected,
                        "descriptor no longer readable")
                row["descriptor_bytes"] += st.st_blocks*512
            time.sleep(.5)
            row["held_free"] = free()
            for handle, _ in handles:
                handle.close()
        settled(row)
        rows.append(row)
        print("CAPACITY6", json.dumps(row, sort_keys=True), flush=True)
        if row["phase"] in ("initial", "released"):
            old = current
        print("next", file=process.stdin, flush=True)
    require(process.wait() == 0, "storage process failed")
    return rows


@contextmanager
def volume(parent):
    if sys.platform != "darwin":
        yield parent
        return
    # APFS container free space on the shared runner changed by more than
    # three complete generations. Isolate a new, bounded container.
    image = parent/"witness.sparseimage"
    mount = parent/"volume"
    mount.mkdir()
    subprocess.run(["hdiutil", "create", "-quiet", "-size", "512m", "-type", "SPARSE",
                    "-fs", "APFS", "-volname", "LogmantleWitness", image], check=True)
    subprocess.run(["hdiutil", "attach", "-quiet", "-nobrowse", "-noautoopen",
                    "-mountpoint", mount, image], check=True)
    try:
        info = plistlib.loads(subprocess.check_output(["diskutil", "info", "-plist", mount]))
        require(info["FilesystemType"].lower() == "apfs" and Path(info["MountPoint"]).samefile(mount)
                and mount.stat().st_dev != parent.stat().st_dev, "APFS isolation")
        print("Isolated APFS sparse image, 512 MiB", flush=True)
        yield mount
    finally:
        subprocess.run(["hdiutil", "detach", "-quiet", mount], check=True)


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        binary = root/"probe"
        subprocess.run(["go", "test", "-c", "-o", binary, "./internal/storage"], check=True)
        with volume(root) as target:
            measure(target, binary)


def measure(root, binary):
    s = os.statvfs(root)
    before = s.f_bavail*s.f_frsize
    time.sleep(1)
    background = os.statvfs(root).f_bavail*s.f_frsize-before
    print("BLOCK6", json.dumps(dict(block=s.f_frsize, baseline=before,
                                     background=background, tolerance=NOISE)), flush=True)
    require(abs(background) <= NOISE, "background above budget")
    env = dict(os.environ, LOGMANTLE_CAPACITY_WITNESS="1", LOGMANTLE_CAPACITY_ROOT=str(root))
    with subprocess.Popen([binary, "-test.run=^TestCapacityWitness$", "-test.v",
                           "-test.timeout=3m"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          env=env, text=True) as process:
        try:
            verify(observe(root, process), s.f_frsize)
        finally:
            if process.poll() is None:
                process.terminate()


if __name__ == "__main__":
    main()
