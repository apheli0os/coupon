---- MODULE ClaimPermitWait ----
EXTENDS Naturals, FiniteSets

Requests == 1..4
Maximum == 2
MaxWaiting == 1
Ticks == 2
VARIABLES phase, left, sends, limit, healthy
vars == <<phase, left, sends, limit, healthy>>
Held == {i \in Requests : phase[i] \in {"reserved","forwarded"}}
Waiting == {i \in Requests : phase[i] = "wait"}
Available == Cardinality(Held) < limit
Init ==
  /\ phase = [i \in Requests |-> "new"]
  /\ left = [i \in Requests |-> 0]
  /\ sends = [i \in Requests |-> 0]
  /\ limit = Maximum
  /\ healthy = TRUE

Arrive(i) ==
  /\ phase[i] = "new"
  /\ LET wait == ~Available /\ healthy /\ Cardinality(Waiting) < MaxWaiting
     IN /\ phase' = [phase EXCEPT ![i] = IF Available THEN "reserved" ELSE IF wait THEN "wait" ELSE "done"]
        /\ left' = [left EXCEPT ![i] = IF wait THEN Ticks ELSE 0]
  /\ UNCHANGED <<limit, healthy, sends>>

Retry(i) ==
  /\ i \in Waiting
  /\ phase' = [phase EXCEPT ![i] = IF ~healthy \/ left[i] = 0 THEN "done"
                                  ELSE IF Available THEN "reserved" ELSE "wait"]
  /\ left' = [left EXCEPT ![i] = IF @ > 0 THEN @ - 1 ELSE 0]
  /\ UNCHANGED <<limit, healthy, sends>>

Forward(i) ==
  /\ phase[i] = "reserved"
  /\ phase' = [phase EXCEPT ![i] = "forwarded"]
  /\ sends' = [sends EXCEPT ![i] = @ + 1]
  /\ UNCHANGED <<limit, healthy, left>>

Close(i) ==
  /\ phase[i] \in {"wait","reserved","forwarded"}
  /\ phase' = [phase EXCEPT ![i] = "done"]
  /\ UNCHANGED <<limit, healthy, left, sends>>

Feedback ==
  /\ limit' \in 1..Maximum /\ healthy' \in BOOLEAN
  /\ UNCHANGED <<phase, left, sends>>

Handle(i) == Arrive(i) \/ Retry(i) \/ Forward(i) \/ Close(i)
Next == Feedback \/ \E i \in Requests : Handle(i)
Spec == Init /\ [][Next]_vars /\ \A i \in Requests : WF_vars(Handle(i))
Bounded ==
  /\ Cardinality(Held) <= Maximum /\ Cardinality(Waiting) <= MaxWaiting
  /\ \A i \in Requests : sends[i] <= 1 /\ left[i] <= Ticks
OnlyWithPermit == [][\A i \in Requests :
  /\ (sends'[i] > sends[i] => i \in Held)
  /\ (i \in Held' \ Held => Available)
  /\ (i \in Waiting /\ i \in Held' => healthy /\ left[i] > 0)
  /\ (i \in Waiting /\ i \in Waiting' /\ phase' # phase => left'[i] <= left[i])
  /\ (phase[i] = "done" => phase'[i] = "done")]_vars
Drained == <>(\A i \in Requests : phase[i] = "done")
====
