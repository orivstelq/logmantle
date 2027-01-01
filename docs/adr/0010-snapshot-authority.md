# 0010. Bound the recovery image and keep one WAL

Choose a segmented WAL and one immutable applied snapshot. The snapshot
substitutes for a committed prefix. Its retained payloads support bounded
memory reads. Rebuild the index and replay the remaining committed suffix
at startup. A fresh group can import a verified v1 prefix.

| Design | Cost and failure boundary |
| --- | --- |
| One WAL and full snapshots | One manifest transition and one decoder. Snapshot CPU, temporary space and rewrite cost scale with the configured live set. |
| WAL and mutable event projection | Cheap range reads, but duplicate writes and independent torn tails require a reconstruction cursor and coordinated recovery. |
| WAL and immutable event files | Can share large retained sets across generations. Adds pin tracking, cross-file checksums, transfer negotiation and migration complexity. |

Keep the existing live set bounded. This favors the first design. Reconsider
immutable files if snapshot cost dominates. Append only after the published
extent. Use copy on write for conflicts. Sync files and new names, sync a
staged manifest, rename, sync the directory, then collect unreferenced
files. On restart validate the selected generation and stabilize the directory
before collection. Transfers use immutable memory, never paths subject to GC.
