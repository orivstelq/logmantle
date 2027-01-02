"""Calibrate visible filesystem accounting on owned disposable files."""
import hashlib
import json
import os
import sys
import tempfile
import time
from pathlib import Path


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        def free():
            s = os.statvfs(root)
            return s.f_bavail*s.f_frsize
        samples = []
        def point(label):
            samples.append([label, time.monotonic_ns(), free()])
        point("background_start")
        time.sleep(.5)
        point("background_end")
        with tempfile.TemporaryFile(dir=root) as control:
            control.write(b"allocation control")
            control.flush()
            os.fsync(control.fileno())
        for i in range(2):
            p = root/"owned"
            alias = root/"link"
            with p.open("xb+") as f:
                for n in range(32):
                    f.write(hashlib.shake_256(bytes([i, n])).digest(1<<20))
                f.flush()
                os.fsync(f.fileno())
                initial = os.fstat(f.fileno())
                if initial.st_size != 32<<20 or not initial.st_blocks or initial.st_nlink != 1:
                    raise ValueError("unmeasured allocation")
                point("allocated")
                os.link(p, alias)
                if os.stat(alias).st_ino != initial.st_ino or os.stat(p).st_nlink != 2:
                    raise ValueError("alias identity")
                p.unlink()
                point("linked")
                alias.unlink()
                held = os.fstat(f.fileno())
                f.seek(0)
                if held.st_nlink or held.st_blocks != initial.st_blocks or len(f.read(1)) != 1:
                    raise ValueError("wrong descriptor lifetime")
                point("unlinked_open")
            point("closed")
            time.sleep(.5)
            point("settled")
            print(json.dumps(dict(round=i, unique_bytes=initial.st_blocks*512, samples=samples,
                                  platform=sys.platform, device_release_verified=False,
                                  isolated=False, release_credit=False)))
            samples.clear()


if __name__ == "__main__":
    main()
