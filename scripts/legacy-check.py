"""Verify the released client's complete matrix against a candidate."""
import json
from pathlib import Path
import sys


def verify(report):
    data = json.loads(Path(report).read_bytes())
    if data.get("failed_trials"):
        raise ValueError("legacy client reported a failed trial")
    required = {(size, n, operation)
                for size in (128, 1024, 16384) for n in (1, 4)
                for operation in ("append", "duplicate-retry", "fetch-page-8",
                                  "checkpoint-commit", "checkpoint-read")}
    cells = data["cluster_trials"]
    if len(cells) != 6:
        raise ValueError("incomplete workload")
    for cell in cells:
        if len(cell["results"]) != 5 or cell["sigkill_to_readiness_ms"] <= 0:
            raise ValueError("missing legacy operation or failover")
        for r in cell["results"]:
            key = (cell["payload_bytes"], cell["concurrency"], r["operation"])
            if (key not in required or (r["payload_bytes"], r["concurrency"]) != key[:2]
                    or r["attempts"] != 128 or r["successes"] != 128
                    or r["error_count"] or r["ambiguous_count"]):
                raise ValueError("invalid legacy result")
            required.remove(key)
    if required:
        raise ValueError("missing legacy operation")
    print("v1.0.0 client: 3840 successful operations and six verified failovers")


if __name__ == "__main__":
    verify(sys.argv[1])
