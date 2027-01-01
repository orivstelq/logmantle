# Resuming the v2.0.0 qualification

Keep PR 3 in draft while any prepublication gate in [the matrix](cycle-5.json)
is open. Read [the protocol](CYCLE-5-PROTOCOL.md) before running any job.
The version inside a binary describes a build. Check the corresponding
tag and release independently before treating it as a published release.

## Checkpoint and evidence

Use the GitHub integration to read the current pull request, base and
head trees, protections, checks, approvals, active jobs, releases and
Pages history. Compare with the last recorded identities before advancing.
A fresh attempt must retain the earlier results. Do not rerun an unchanged
failed campaign. Never push credentials, personal records or raw private
trials. Public qualification uses generated data in disposable groups.

The following read-only examples describe GitHub requests for an
authorized remote environment with existing authentication.

```sh
repo=orivstelq/logmantle
gh api "repos/$repo/pulls/3" --jq '[.draft,.base.sha,.head.sha]'
sha=$(gh api "repos/$repo/pulls/3" --jq .head.sha)
gh api "repos/$repo/git/commits/$sha" --jq .tree.sha
gh api "repos/$repo/actions/runs?head_sha=$sha" --jq '.workflow_runs[] | [.id,.run_attempt,.event,.conclusion]'
gh api "repos/$repo/actions/runs/$RUN/attempts/$ATTEMPT/jobs?per_page=100" --jq '.jobs[] | [.id,.name,.conclusion,.html_url]'
```

Resolve RUN, ATTEMPT and JOB from the response, including failed jobs.
Verify the job belongs to that exact run and attempt. Use the GitHub
job log reader on each numeric JOB. Preserve the original log separately.
Inside an authorized standard runner, in a new output directory, recover
the public trial members with

```sh
python3 -B scripts/trial_evidence.py "$LOG" "$EMPTY_OUTPUT"
```

The extractor checks each ordered part, encoded SHA-256, gzip stream,
length and original SHA-256. Compare the resulting manifest with the
expected IDs and terminal records. Refuse missing, withheld, duplicated
or expired inputs. Logs have limited retention. An index alone cannot
replace the records. The timing job measures the omitted 60 ms setting, with explicit
50 and 100 ms controls at every phase. This adds 80 controls outside
the reference plan. The raw log audit retrieves each job independently
with read-only access and validates the exact attempt. Inline controls also retain their
original limits. Failing controls remain visible. Never treat a green
dependency as a substitute for examining the trial evidence.

## Reference evidence kit

No host is authorized by these examples. Hosted timings cannot certify
the designated machine. Use this recipe to reconstruct a frozen plan
from existing authorized inputs. New reference execution would require
a permitted eligible environment. Keep the designated host idle, native
Darwin arm64, on AC at nominal temperature. Record its hardware identity,
volume identity, free space, pressure and continuous eligibility. Enforce
the original host guard, GOMAXPROCS=3 and Go 1.27.5. Never reuse results
across source, build flag, workload, storage or host changes.

Use the exact voter revisions and trees in `scripts/hosted-matrix.py`,
including the checkout HEAD for c5. In a fresh archive of each source
build its voter and both designated drivers as in the matrix script.
Keep release-flag builds in their own identity and repeat on the release
candidate. The kit directory contains v1-voter, c1-voter through c5-voter,
c2-driver and c5-driver. MACHINE_DIGEST is the verified SHA-256 of the
separate machine record. Use an empty evidence namespace per attempt.

```sh
freeze=$(python3 -B scripts/reference-plan.py "$KIT" "$MACHINE_DIGEST")
python3 -B scripts/evaluate-candidate.py "$KIT" "$freeze"
```

Between those steps, independently approve the digest and collect exactly
the ordered commands in commands.jsonl from the kit directory. The list
includes 1,044 original comparisons on six arms, 120 unscored supplemental
rows, 55 timing trials, nine window trials, the large case and the hour.
Retain separate control, paired transport, archival and diagnostic records.
Do not aggregate the two drivers. Keep one file per raw SHA-256 with the
digest as its name. Store observations.json as a JSON list of per-ID rows
with the actual source, tree, binary, driver, checker, protocol, machine,
traits, ordered states, exit, timed_out, elapsed_ns and raw digest. Record
interruptions even though they cannot pass. Never create an observation
by copying a requested condition. Verify signatures and provenance outside
the trial checker. Its successful exit only validates its trial scope.

A missing historical input, missing independent device measurement or
failed binding limit keeps release blocked. At 16 KiB the current cap
allows 1,920 total requests including warmup. More hardware throughput
cannot resolve the measured-count contradiction. Keep every early stop.
Only a genuine uninterrupted 30 seconds before exhaustion can qualify
under the original alternative. A different count or capacity needs an
explicit prospective protocol decision and new evidence. Never substitute
the 512-call study.

For Cycle 4 use its original binary and explicit packed flag. For Cycle 5
use the fresh default. On both packed comparisons verify two arrays of
three positive manifest generations in each raw result. Check each
voter advances between the two observations. Cycle 4 omits the status
bit, so neither a zero decoded by a newer client nor the command line
alone proves the format. Preserve failed earlier rows and keep the
small manifest preflight outside the full plan.

After independent clearance, follow normal review,
merge-tree verification, main CI, tag conflict checks, draft asset
verification, public installation and rollback checks and Pages validation
in that order.
