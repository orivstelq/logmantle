"""Unscored one-hour sync witness. No cluster, peers, benchmark or retries."""
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

clock = time.monotonic_ns
second = 10**9
samples = {key: [] for key in ("wal", "file", "directory")}
public = hashlib.sha256()


def measure(fd, key, i):
    start = clock()
    os.fsync(fd)
    ns = clock() - start
    samples[key].append(ns)
    public.update(f"{i} {key} {ns}\n".encode())
    if ns >= 350_000_000:
        print("STALL6", i, key, ns, flush=True)


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    fs = subprocess.check_output(["findmnt", "-T", root, "-n", "-o", "FSTYPE"], text=True).strip()
    print("CONTROL6", os.environ["ImageOS"], os.environ["ImageVersion"], os.uname().machine,
          fs, root.stat().st_dev, shutil.disk_usage(root).free, flush=True)
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        begin = clock()
        i = 0
        with (root/"tail").open("xb", buffering=0) as tail:
            os.fsync(fd)
            while clock()-begin < 3600*second:
                if i >= 45000:
                    raise ValueError("scratch bound")
                i += 1
                if tail.write(i.to_bytes(1060, "big")) != 1060:
                    raise OSError("short append")
                measure(tail.fileno(), "wal", i)
                for j in (0, 1):
                    with (root/"stage").open("xb", buffering=0) as f:
                        if f.write((2*i+j).to_bytes(84, "big")) != 84:
                            raise OSError("short metadata")
                        measure(f.fileno(), "file", i)
                    os.replace(root/"stage", root/"current")
                    measure(fd, "directory", i)
                time.sleep(.08)
        elapsed = clock()-begin
        if tail.closed is False or (root/"tail").stat().st_size != i*1060:
            raise ValueError("tail size")
        if (root/"current").read_bytes() != (2*i+1).to_bytes(84, "big"):
            raise ValueError("last metadata")
    finally:
        os.close(fd)

for key, group in samples.items():
    group.sort()
    if len(group) != i*(1 if key == "wal" else 2):
        raise ValueError("missing observation")
    print("WITNESS6", json.dumps(dict(target=key, elapsed_ns=elapsed, calls=len(group),
          ranks_ns=[group[math.ceil(len(group)*p)-1] for p in (.50, .95, .99, 1)],
          over350=sum(n >= 350_000_000 for n in group),
          over600=sum(n >= 600_000_000 for n in group),
          over900=sum(n >= 900_000_000 for n in group), digest=public.hexdigest())))
