# Logmantle v2.0.0-dev

This local development archive is on hold for qualification. The
checksums, dependency inventory and notes apply only to this build.
Keep the archive and its SHA-256 sidecar together. Verify the sidecar
against a trusted copy before extracting to a new directory.

```sh
./logmantle version
./logmantle config validate --file logmantle.toml
./logmantle sim --scenario snapshot-catchup --seed 42
./logmantle demo --once --discard
./logmantle lab
```

Open the private launcher, then follow LAB.md. Stop the lab with Ctrl+C.
The actual cluster console remains read-only. Never give a lab production
credentials. The sample voter configurations require your own authorities
and an empty data location for a genuinely new group.

V2-ENGINE.md defines the recovery point and the v1 migration boundary.
Do not open LMM2 with a v1 executable. Fence writers before cutover.
Rollback after new writes requires reconciliation and a verified backup
compatible with the target version in fresh directories. Reusing a lost
voter identity can compromise voting safety.

The default retained payload ceiling is 32 MiB per voter. Experimental
packed groups can opt into an extended 128 MiB ceiling before creating
any voters. See V2-ENGINE.md for format and count restrictions. Never
toggle storage modes on an existing directory. The snapshot encoder
can stall the owner at large windows. Do not rely on a runtime heap
limit to bound process RSS. No fixed throughput or recovery SLA is
provided. Receipt equality uses length and SHA-256. An unknown write
can still commit. Keep the same producer and sequence until resolved.
