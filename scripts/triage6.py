"""Read the original failed attempt, including empty premeasurement statuses."""
import hashlib
import json
import os
from pathlib import Path
import tempfile

from decision6 import parse, request
from plan6 import audit, digest, require
from trial_evidence import approved, extract


def main():
    token = os.environ.pop("LOG_READER")
    investigate(token, 53204285680, "70cfd813303417ebff401310dbbae590bdcfb393",
                {164758517056, 164758517016, 164765488144})
    investigate(token, 53245213639, "33ce7434bb72ca6aae68a04474fa783b5a00e876",
                {164889858893, 164889859046})


def investigate(token, run, head, expected_jobs):
    found = set()
    jobs = request(f"runs/{run}/attempts/1/jobs?per_page=100", token)
    for job in jobs["jobs"]:
        if job["id"] not in expected_jobs:
            continue
        found.add(job["id"])
        require(job["head_sha"] == head and int(job["run_attempt"]) == 1 and
                job["conclusion"] == "failure", "identity")
        data = request(f"jobs/{job['id']}/logs", token, True)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"log").write_bytes(data)
            manifest = extract(root/"log", root)
            for item in parse(data.decode(), "END6 "):
                sha = item["sha"]
                require(manifest[sha]["evidence_id"] == item["label"], "raw ID")
                if item["exit"] == 0:
                    continue
                require(digest(root/sha) == sha, "raw bytes")
                t = audit["load"](root/sha)
                require(approved(t), "unexpected data")
                for stage, obs in (("interruption", t["After"]),
                                   ("settled", (t["Reconciliation"] or [t["After"]])[-1])):
                    print("PHASE6", item["label"], stage,
                          [[s.get(k) for k in ("ID", "Term", "Leader", "Commit", "Applied", "Events")]
                           for s in obs["Status"]])
                print("STOP6", json.dumps(dict(item, mode=t["Mode"], startup=t["Startup"],
                      warm=t["Warm"], attempts=t["Attempts"], success=t["Success"],
                      elapsed=t["DurationNS"], failures=(t["Failed"] or [])[:2],
                      samples=t["Samples"], invalid=t["InvalidOffsets"],
                      voters=[[s["ID"], s["Term"], s["Events"], s.get("Diagnostics", {}).get("LastSlowSync")]
                              for s in t["After"]["Status"]])))
                if t["Startup"]["Stage"] == "warmup" and t["WarmHistory"]:
                    print("WARM6", t["WarmHistory"][-1])
                for obs in t["Series"] or []:
                    if obs["Errors"]:
                        expected = list(hashlib.sha256(b"status request failed").digest())
                        print("OBS6", item["label"], obs["AtNS"]-obs["StartedNS"],
                              [i+1 for i, h in enumerate(obs["StatusErrors"]) if h == expected])
                for obs in (t["Reconciliation"] or [])[:2]:
                    print("STALL6", [[s["ID"], s["Term"], s["Events"],
                                      s["Diagnostics"]["LastSlowSync"]] for s in obs["Status"]])
    require(found == expected_jobs, "missing interrupted jobs")


if __name__ == "__main__":
    main()
