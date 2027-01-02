"""Inspect every public pressure arm. Do not grant qualification credit."""
import json
import os
from pathlib import Path
import tempfile

from decision6 import parse, request
from plan6 import audit, require
from trial_evidence import extract


def main():
    token = os.environ.pop("LOG_READER")
    source = "a0dbef35896a050c65b750728e57f0fc0b6b9495"
    response = request("runs/53214227598/attempts/1/jobs?per_page=100", token)
    jobs = {j["id"]: j for j in response["jobs"]}
    gaps = []
    for job in (164789852508, 164789852142):
        require(jobs[job]["head_sha"] == source and jobs[job]["status"] == "completed", "identity")
        data = request(f"jobs/{job}/logs", token, True).decode()
        blocks = data.split("Z WRAPPER6 ")[1:]
        require(len(blocks) == 8, "missing memory control")
        for i, block in enumerate(blocks):
            first, body = block.split("\n", 1)
            pos, wrapper, arm, budget = first.split()
            require(int(pos) == i and arm in ("old", "new") and budget in ("0", "48"), "order")
            label = f"turn-{i}-{arm}-{budget}"
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root/"log").write_text(body)
                try:
                    manifest = extract(root/"log", root)
                    sha, = manifest
                    require(manifest[sha]["evidence_id"] == label, "arm")
                except ValueError:
                    gaps.append([job, label])
                    print("GAP6", job, label, flush=True)
                    continue
                t = audit["load"](root/sha)
                verified = list(parse(body, "TURN6 "))
                rows = (t["Series"] or [])+[t["After"]]
                diagnostics = [v["Diagnostics"] for row in rows for v in row["Status"] if v.get("Diagnostics")]
                errors = t["Failed"] or []
                if errors:
                    for obs in [t["After"], *(t["Reconciliation"] or [])[:3]]:
                        print("DELAY6", job, label, [[v["ID"], v["Term"], v["Events"],
                              v.get("Diagnostics", {}).get("TickDelayNS"),
                              v.get("Diagnostics", {}).get("LastSlowSync")] for v in obs["Status"]])
                    print("LOOKUP6", sorted(set(tuple(f["LookupCode"]) for f in errors)))
                print("PRESSURE6", job, label, sha, json.dumps(dict(
                      calls=t["Success"], failures=len(errors), unresolved=sum(not x["ResolvedOffset"] for x in errors),
                      status_errors=sum(bool(row["Errors"]) for row in rows),
                      stage=t["ExtendedCheck"]["Stage"], gap=len(t["SampleFailures"] or []),
                      duration=t["DurationNS"]/1e9, peak=t["RSSKiB"], cold=t["ExtendedCheck"]["PeakKiB"],
                      heap=max((d["HeapInUse"] for d in diagnostics), default=0),
                      managed=max((d["ManagedBytes"] for d in diagnostics), default=0),
                      assist=max((d["AssistNS"] for d in diagnostics), default=0),
                      p95=sorted(t["LatencyNS"])[(t["Success"]*95-1)//100]/1e6 if t["Success"] else None,
                      exit=verified[0]["exit"] if len(verified) == 1 else None)), flush=True)
    require(not gaps, str(gaps))


if __name__ == "__main__":
    main()
