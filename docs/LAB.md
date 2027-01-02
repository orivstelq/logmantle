# Disposable voter lab

Run `./logmantle lab` from the extracted archive. To build from source
with Go 1.27.5, run
`go build -o bin/logmantle ./cmd/logmantle` and `bin/logmantle lab`.
Use the private launcher on a trusted machine. Keep it private. The lab
allocates fresh storage, ephemeral certificates, nine service addresses
and six directional loopback links. It accepts no cluster arguments.
The real console and the original demo do not register lab controls.

1. Choose a follower and confirm **Kill voter**. The child process exits.
   Its files remain. Append nine events with the two remaining voters.
   The lab has an eight-entry compaction threshold.
2. Restart that voter. Check the first readable offset, snapshot anchor
   and received bytes after its applied index converges. A heartbeat or
   a matched log index alone cannot establish application.
3. Try **Isolate voter** or **Delay 75 ms**. Each changes only the chosen
   voter's lab links and replaces earlier link settings. Delay applies
   to each forwarded write in both directions, so RPC delays can vary.
   **Heal all links** restores connectivity. If quorum is still missing,
   restart stopped voters and wait for the read probe.
4. **Discard reply** submits a fixed synthetic sequence and withholds
   the result from the interface. **Reconcile and retry** first reads its
   receipt on a quorum. An identical retry must return the original offset.
   Advance retention explicitly to two events and try again. The reader
   checkpoint stays at two. A gap requires deliberate consumer recovery.
5. Export up to 128 evidence rows. The versioned log includes relative
   elapsed milliseconds and a synthetic workload seed. Network scheduling
   and election times vary. Importing a timeline never executes its actions.
   The cluster table remains live while the imported table is labeled.
   The Failures view instead uses deterministic logical time.

There is no reset endpoint. Ctrl+C stops owned children and removes only
the fresh lab directory. A new invocation creates a new identity set.
If the controller itself is forcibly killed, automatic cleanup is not
guaranteed. Never repurpose this data as a real cluster. Do not point
external clients at the disposable services.

### Reading the compaction table

Compare WAL and image bytes at the same voter. The first is the current
manifest's referenced WAL length. The second is the selected application
image. Reused and rewritten bytes accumulate across successful local
compactions until restart. A shared suffix can be counted as reused at
several cuts. Rewrites already enter the WAL counter. An incoming install
has its own count. A zero after restart does not establish a quiet interval.

The managed memory estimate subtracts released heap from the Go runtime's
system bytes. Stack and in-use heap overlap this estimate. The console
samples voters separately. Use synchronized operating-system samples for
the cluster RSS gate. A missing voter or unavailable counter leaves a gap.
