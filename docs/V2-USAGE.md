# Logmantle v2.0.0

Use the archive for your native platform. Compare the archive SHA-256
with a trusted release record and its sidecar before extraction. Extract
into an empty directory. Run the following commands from that directory.

```sh
./logmantle version
./logmantle config validate --file logmantle.toml
./logmantle sim --scenario snapshot-catchup --seed 42
./logmantle demo --once --discard
./logmantle lab
```

Expect `logmantle v2.0.0`. The lab creates a disposable three-voter
group. Keep the launcher private. Follow LAB.md, then stop with Ctrl+C.
For your own group, provision separate peer and client trust roots
and check all addresses, identities and storage in CONFIGURATION.md.
The examples require credentials before voter startup.

A fresh group uses packed LMM5 storage, a 32 MiB retained payload
ceiling, up to eight queued appends per owner turn and a 60 ms Raft tick. No expiry
policy is enabled by default. Extended storage needs both explicit
options and consistent configuration across all three voters. Read
V2-ENGINE.md before changing settings. Startup can recognize an
existing inline group. Never convert by changing a flag in place.

Fence all three v1 voters and use the verified offline migration
procedure in V2-ENGINE.md. Restore into fresh directories with a new
identity. Keep the original group fenced and intact. After new writes,
reconcile offsets, producer receipts and checkpoints before rollback.
Never point an older binary at newer data. An ambiguous RPC can still
commit. Resolve it with the original producer, sequence and bytes.
For the previous scheduling behavior, set append_batch_size = 1 and
tick_ms = 100 under [runtime] on all voters before restart. Keep the
same data format. Verify the active values in status diagnostics.
No throughput, memory or failover bound is guaranteed for your host.
