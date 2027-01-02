"""Attribute available filesystems and synchronously probe a disposable scratch directory."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

from assess6 import quantiles

seen = set()
for name, folder in (("scratch", tempfile.gettempdir()), ("workspace", "."),
                     ("runner", os.environ["RUNNER_TEMP"]), ("mount", "/mnt")):
    path = Path(folder)
    if not path.is_dir():
        continue
    dev = path.stat().st_dev
    kind = subprocess.check_output(["findmnt", "-T", folder, "-n", "-o", "FSTYPE"],
                                   text=True).strip() if sys.platform == "linux" else "apfs"
    free = shutil.disk_usage(path).free
    print("MEDIUM6", json.dumps(dict(location=name, fs=kind, device=dev, free=free,
                                     writable=os.access(path, os.W_OK))), flush=True)
    if dev in seen or name == "mount":
        continue
    seen.add(dev)
    if free < 10_000_000_000:
        raise ValueError("insufficient capacity")
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        root = Path(tmp)
        fd = os.open(root, os.O_RDONLY)
        samples = []
        try:
            for i in range(1024):
                before = time.monotonic_ns()
                with (root/"next").open("xb") as f:
                    f.write(i.to_bytes(4096, "big"))
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(root/"next", root/"published")
                os.fsync(fd)
                samples.append(time.monotonic_ns()-before)
        finally:
            os.close(fd)
        print("SYNC6", name, quantiles(samples), flush=True)
