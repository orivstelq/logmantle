"""Run an Actions shell step under the existing capacity supervisor."""
import hashlib
import json
import os
from pathlib import Path
import platform
import plistlib
import shutil
import subprocess
import sys

import qualification_guard as guard


def main():
    if (os.getenv("GITHUB_ACTIONS") != "true"
            or os.getenv("RUNNER_ENVIRONMENT") != "github-hosted"
            or os.getenv("GITHUB_REPOSITORY") != "orivstelq/logmantle"
            or not os.environ.get("ImageVersion")):
        raise guard.Pause("expected a hosted public qualification job")
    machine = (platform.system(), platform.machine())
    target = {("Linux", "x86_64"): "linux/amd64",
              ("Darwin", "arm64"): "darwin/arm64"}.get(machine)
    if not target or len(sys.argv) != 2:
        raise guard.Pause("unexpected architecture or step")
    temp = Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)
    script = Path(sys.argv[1]).resolve(strict=True)
    if temp not in script.parents or not script.is_file():
        raise guard.Pause("expected a runner step")
    version, goos, arch, cache, modules = subprocess.check_output(
        ["go", "env", "GOVERSION", "GOOS", "GOARCH", "GOCACHE", "GOMODCACHE"],
        text=True).splitlines()
    if version != "go1.27.5" or f"{goos}/{arch}" != target:
        raise guard.Pause("unexpected Go toolchain")
    print("native", machine, target, version, os.environ["ImageVersion"],
          os.environ["GITHUB_SHA"], flush=True)
    info = os.environ
    run = info["GITHUB_RUN_ID"]
    attempt = info["GITHUB_RUN_ATTEMPT"]
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
    if goos == "linux":
        kind = subprocess.check_output(["stat", "-f", "-c", "%T", "."], text=True).strip()
    else:
        disk = subprocess.check_output(["diskutil", "info", "-plist", "/"])
        kind = plistlib.loads(disk)["FilesystemType"]
    print(json.dumps(dict(source=info["GITHUB_SHA"], tree=tree, job=info["GITHUB_JOB"],
                          attempt=attempt, run="https://github.com/orivstelq/logmantle/actions/runs/"
                          +run+"/attempts/"+attempt, filesystem=kind, procs=info.get("GOMAXPROCS"),
                          step_sha256=hashlib.sha256(script.read_bytes()).hexdigest(),
                          tools={p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                 for p in sorted(Path("scripts").glob("*.py"))})), flush=True)
    paths = []
    for path in [".", temp, os.getenv("TMPDIR", "/tmp"), cache, modules, Path.home()]:
        root = Path(path).resolve()
        while not root.exists():
            root = root.parent
        if root not in paths:
            paths.append(root)
    # A dedicated ephemeral VM, one guarded foreground step at a time.
    # Keep the owner policy unchanged in other processes, including its tests.
    guard.FLOOR = 2_000_000_000
    with Path(__file__).open("rb") as reservation:
        guard.reserve(reservation)
        try:
            return guard.supervise(
                paths, 5_000_000_000, 500_000_000,
                ["bash", "--noprofile", "--norc", "-eo", "pipefail", str(script)],
                record=lambda **kw: print(kw, flush=True) if "free" not in kw else None)
        finally:
            print({"end_free": min(shutil.disk_usage(p).free for p in paths)}, flush=True)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (guard.Pause, OSError, ValueError, subprocess.SubprocessError) as error:
        print("hosted qualification paused", error, file=sys.stderr)
        sys.exit(77)
