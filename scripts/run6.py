"""Execute one serialized native shard. There is no promotion path here."""
import json
import os
from pathlib import Path
import platform
import runpy
import shutil
import subprocess
import sys
import tempfile

from plan6 import contract, digest, git, plan, require, rows
from trial_evidence import emit


def report(kind, **values):
    print(kind, json.dumps(values, sort_keys=True, allow_nan=False), flush=True)


def host():
    def read(*args):
        return subprocess.check_output(args, text=True).strip()
    version, system, arch = read("go", "env", "GOVERSION", "GOOS", "GOARCH").split()
    if system == "linux":
        cpu = next(x.split(":", 1)[1].strip() for x in Path("/proc/cpuinfo").read_text().splitlines()
                   if x.startswith("model name"))
        ram = int(Path("/proc/meminfo").read_text().split()[1])*1024
    else:
        cpu = read("sysctl", "-n", "machdep.cpu.brand_string")
        ram = int(read("sysctl", "-n", "hw.memsize"))
    return dict(cpu=cpu, ram=ram, go=version, platform=system+"/"+arch, kernel=platform.release(),
                image=os.environ["ImageVersion"], free=shutil.disk_usage(".").free,
                procs=int(os.environ["GOMAXPROCS"]))


def build(root, cells):
    wanted = {r["arm"]+"-voter" for r in cells.values()} | {
        r["driver"]+"-driver" for r in cells.values()}
    hashes = {}
    for name in sorted(wanted):
        arm, tool = name.split("-")
        target = root/name
        if arm == "sequence":
            d = runpy.run_path("scripts/hosted-diagnostics.py")
            spec = d["overlay"](root, "peer", "internal/peer", "route", "transport.go", [
                ("wire.RegisterPeerServer(t.server, t)",
                 "wire.RegisterPeerServer(t.server, t)\n\tregisterSequence(t)"),
                ("client := wire.NewPeerClient(r.conn)",
                 "client := &linkSequence{ctx: ctx, conn: r.conn}")])
            d["build"](root, name, spec)
        else:
            cwd = Path.cwd()
            env = os.environ.copy()
            flags = ["-trimpath", "-buildvcs=false"]
            if arm != "c6":
                revision, tree = plan["sources"][arm]
                require(git("rev-parse", revision+"^{tree}") == tree, "historical tree")
                cwd = root/arm
                if not cwd.exists():
                    cwd.mkdir()
                    archive = root/(arm+".tar")
                    subprocess.run(["git", "archive", "-o", archive, revision], check=True)
                    subprocess.run(["tar", "-xf", archive, "-C", cwd], check=True)
            elif tool == "voter":
                flags = plan["flags"]
                env.update(CGO_ENABLED="0", GOTOOLCHAIN="local", GOAMD64="v1",
                           GOARM64="v8.0", GOFLAGS="", GOEXPERIMENT="")
            package = "./tools/benchmark" if tool == "driver" else "./cmd/logmantle"
            subprocess.run(["go", "build", *flags, "-o", target, package],
                           cwd=cwd, env=env, check=True)
        hashes[name] = digest(target)
    return hashes


def main(shard):
    cells = rows(shard)
    head = git("rev-parse", "HEAD")
    require(head == os.environ["GITHUB_SHA"], "stale checkout")
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch)
        binaries = build(root, cells)
        report("ENV6", version=6, source=head, tree=git("rev-parse", "HEAD^{tree}"),
               protocol=contract(), run=os.environ["GITHUB_RUN_ID"], shard=shard,
               attempt=os.environ["GITHUB_RUN_ATTEMPT"], host=host(), binaries=binaries)
        bad = []
        for label, cell in cells.items():
            path = root/(label+".json")
            report("BEGIN6", label=label, cell=cell)
            args = [root/(cell["driver"]+"-driver"), "-binary",
                    root/(cell["arm"]+"-voter"), *cell["args"]]
            with path.open("xb") as out:
                result = subprocess.run(args, stdout=out, stderr=subprocess.DEVNULL)
            public = emit(label, path)
            report("END6", label=label, sha=digest(path), exit=result.returncode)
            if result.returncode or not public:
                bad.append(label)
            path.unlink()
        require(not bad, str(bad))


if __name__ == "__main__":
    main(sys.argv[1])
