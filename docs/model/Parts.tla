----------------------------- MODULE Parts -----------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Last
VARIABLES chosen, visible, files, owner, stage, selected, up
vars == <<chosen, visible, files, owner, stage, selected, up>>
\* Consecutive descriptors share one immutable part. Zero means no lease.
Gen == 1..Last
Readers == 1..3
Refs(g) == IF g = 0 THEN {} ELSE {g, g+1}
Held == UNION {Refs(owner[r]) : r \in Readers}
Empty == [r \in Readers |-> 0]
Init == /\ chosen = 1 /\ visible = 1 /\ files = Refs(1) /\ owner = Empty
        /\ stage = 0 /\ selected = FALSE /\ up = TRUE
Stable == chosen = visible
Acquire(r) == /\ up /\ Stable /\ owner[r] = 0
              /\ owner' = [owner EXCEPT ![r] = visible]
              /\ UNCHANGED <<visible, chosen, files, stage, selected, up>>
Release(r) == /\ up /\ owner[r] # 0
              /\ owner' = [owner EXCEPT ![r] = 0]
              /\ UNCHANGED <<visible, chosen, files, stage, selected, up>>
Prepare == /\ up /\ Stable /\ stage = 0 /\ chosen < Last
           /\ stage' = chosen + 1 /\ files' = files \cup Refs(stage')
           /\ UNCHANGED <<owner, chosen, visible, selected, up>>
Select == /\ up /\ stage # 0 /\ ~selected /\ selected' = TRUE
          /\ UNCHANGED <<owner, chosen, visible, files, stage, up>>
Ignore == /\ up /\ stage # 0 /\ ~selected /\ stage' = 0
          /\ UNCHANGED <<owner, chosen, visible, files, selected, up>>
Rename == /\ up /\ selected /\ visible' = stage /\ stage' = 0 /\ selected' = FALSE
          /\ UNCHANGED <<owner, chosen, files, up>>
SyncDir == /\ up /\ ~Stable /\ chosen' = visible
           /\ UNCHANGED <<owner, visible, files, stage, selected, up>>
GC == /\ up /\ Stable /\ stage = 0 /\ files # (Refs(chosen) \cup Held)
      /\ files' = Refs(chosen) \cup Held
      /\ UNCHANGED <<owner, chosen, visible, stage, selected, up>>
Crash == /\ up /\ up' = FALSE /\ owner' = Empty /\ selected' = FALSE /\ stage' = 0
         /\ visible' \in {visible, chosen} /\ chosen' = visible' /\ UNCHANGED files
Recover == /\ ~up /\ up' = TRUE /\ UNCHANGED <<owner, chosen, visible, files, stage, selected>>
Next == Prepare \/ Select \/ Ignore \/ Rename \/ SyncDir \/ Crash \/ Recover \/ GC
        \/ (\E r \in Readers : Acquire(r) \/ Release(r))
Safe == /\ chosen \in Gen /\ visible \in Gen /\ owner \in [Readers -> 0..Last]
        /\ visible >= chosen /\ visible <= chosen+1
        /\ (Refs(visible) \cup Refs(chosen) \cup Refs(stage) \cup Held) \subseteq files
        /\ (selected => (stage = chosen+1 /\ Stable))
        /\ (~up => (owner = Empty /\ Stable /\ stage = 0))
        /\ Cardinality(files) <= Last+1
=============================================================================
