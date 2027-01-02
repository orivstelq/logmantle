# Replay a fault

The v2 suite has 25 scenarios. Run `receipt-capacity`, `retention` and
`snapshot-recovery` individually to inspect the new histories. Use
`LOGMANTLE_CAMPAIGN_SEEDS=128 go test -count=1 -run '^TestTurnoverCampaign$' ./internal/consensus`
for a separate deterministic check against a full retained-window history.
See the [qualification record](V2-QUALIFICATION.md) for scope.

```sh
logmantle sim --scenario all --seed 42
logmantle sim --scenario lost-reply --seed 42 --json
logmantle sim --scenario healthy --seed 42 --max-steps 4 --json
```

The last command intentionally fails the scheduler bound. See
`failure.reproduce` for an exact command. A nonzero exit means
the run did not pass. A checker timeout or history bound is
inconclusive. A stopped run may leave the checker unstarted.

The version 1 JSON report records the scenario, seed, limit,
number of completed steps, ordered trace, client history, final
voters and checks. Each frame ends at its inclusive `through`
trace sequence. Nodes report running state, last known leader,
term, durable last and commit indexes, application, event count
and outstanding operations. Equal network group numbers permit
delivery between running voters. Inactive voters retain the
last application observation. The first durable observation of
a committed event records its step, offset, Raft index and
Base64 bytes. A receipt may be lost even after this step.

The scheduler controls campaigns, delays and message order.
The filesystem models synchronized data and directory entries.
A process interruption preserves kernel-visible changes. Power
loss preserves only modeled durable state. These scenarios do
not measure real election timing or hardware flush behavior.
The capacity fixture seeds stopped logs using 64-byte segments
to reach the segment reserve quickly. The consensus tests also
exercise the entry reserve with a full-sized index.

Porcupine checks up to 24 operations with at most eight
uncertain writes and a one-second time limit. An uncertain
write may take effect up to the end of the history. The
reference model tracks the latest producer receipt and each
principal's checkpoint separately. These bounded runs cannot
prove linearizability for arbitrary executions.

The public demo uses three seed-42 recordings. Recreate each
with the CLI and compare it byte for byte. The regression
TestBundledRecordings does this during normal Go testing.

```sh
for name in healthy leader-before-quorum lost-reply; do
  logmantle sim --scenario "$name" --seed 42 --json |
    cmp - "cmd/logmantle/web/demo/$name.json" || exit 1
done
```

Run `make integration` for real loopback network and process
faults. The separate Compose test stops and kills containers.
Neither experiment removes power from a physical disk.
