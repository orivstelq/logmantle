-------------------------- MODULE Publication --------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Max
VARIABLES log, applied, ack, staged, sealed, files, manifest, gcReady, up
vars == <<log, applied, ack, staged, sealed, files, manifest, gcReady, up>>
\* Offset i represents a unique payload i. Each mutation commits one event.
Offsets == 1..Max
EventSet(lo,hi) == {<<i,i>> : i \in lo..hi}
Image(g,hi,lo) == [gen |-> g, base |-> hi, first |-> lo, events |-> EventSet(lo,hi)]
Zero == Image(0,0,1)
Init == /\ log=0 /\ applied=0 /\ ack=0 /\ files={Zero}
        /\ staged=Zero /\ sealed=FALSE /\ manifest=Zero /\ gcReady=TRUE /\ up=TRUE
Commit == /\ up /\ log<Max /\ log'=log+1
          /\ UNCHANGED <<applied,ack,staged,sealed,files,manifest,gcReady,up>>
Apply == /\ up /\ applied<log /\ applied'=applied+1 /\ ack'=applied'
         /\ UNCHANGED <<log,staged,sealed,files,manifest,gcReady,up>>
Stage == /\ up /\ staged=Zero /\ applied>manifest.base /\ gcReady
         /\ files={manifest}
         /\ \E lo \in manifest.first..(applied+1):
                staged'=Image(manifest.gen+1,applied,lo)
         /\ UNCHANGED <<log,applied,ack,sealed,files,manifest,gcReady,up>>
Seal == /\ up /\ staged#Zero /\ ~sealed
        /\ files'=files \cup {staged} /\ sealed'=TRUE
        /\ UNCHANGED <<log,applied,ack,staged,manifest,gcReady,up>>
Publish == /\ up /\ sealed /\ manifest'=staged /\ gcReady'=FALSE
           /\ sealed'=FALSE /\ staged'=Zero
           /\ UNCHANGED <<log,applied,ack,files,up>>
SyncDir == /\ up /\ ~gcReady /\ gcReady'=TRUE
           /\ UNCHANGED <<log,applied,ack,files,manifest,staged,sealed,up>>
GC == /\ up /\ gcReady /\ staged=Zero /\ files# {manifest}
      /\ files'={manifest}
      /\ UNCHANGED <<log,applied,ack,manifest,gcReady,up,staged,sealed>>
Crash == /\ up /\ up'=FALSE /\ staged'=Zero /\ sealed'=FALSE
         /\ manifest' \in (IF gcReady THEN {manifest} ELSE files)
         /\ gcReady'=FALSE /\ applied'=manifest'.base
         /\ UNCHANGED <<log,ack,files>>
Restart == /\ ~up /\ up'=TRUE /\ applied'=log /\ gcReady'=TRUE
           /\ UNCHANGED <<log,ack,files,manifest,staged,sealed>>
Next == Commit \/ Apply \/ Stage \/ Seal \/ Publish \/ SyncDir \/ GC \/ Crash \/ Restart
Recoverable == manifest.events \cup EventSet(manifest.base+1,log)
Safe == /\ manifest \in files /\ manifest.base<=applied /\ applied<=log
        /\ EventSet(manifest.first,ack) \subseteq Recoverable
        /\ Recoverable=EventSet(manifest.first,log)
        /\ manifest.events=EventSet(manifest.first,manifest.base)
        /\ Cardinality(files)<=2 /\ ack<=log
=============================================================================
