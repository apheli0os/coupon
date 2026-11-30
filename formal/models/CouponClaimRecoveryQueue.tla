---- MODULE CouponClaimRecoveryQueue ----
EXTENDS Naturals, Sequences, FiniteSets

Ids == {1, 2, 3}
VARIABLES queue, readable, granted, delayed
vars == <<queue, readable, granted, delayed>>
Pending == {queue[j] : j \in 1..Len(queue)}
Without(id) == SelectSeq(queue, LAMBDA item : item # id)

Init ==
  /\ queue = <<1, 2, 3>>
  /\ readable = {3} /\ granted = {} /\ delayed = {}

Scan ==
  /\ Len(queue) > 0
  /\ LET id == Head(queue) IN
       IF id \in readable
       THEN /\ granted' = granted \cup {id}
            /\ queue' = Tail(queue) /\ UNCHANGED delayed
       ELSE /\ queue' = Append(Tail(queue), id)
            /\ delayed' = delayed \cup {id} /\ UNCHANGED granted
  /\ UNCHANGED readable

Repair(id) ==
  /\ id \in Pending \ readable
  /\ readable' = readable \cup {id}
  /\ UNCHANGED <<queue, granted, delayed>>

FinishElsewhere(id) ==
  /\ id \in Pending \cap readable
  /\ queue' = Without(id) /\ granted' = granted \cup {id}
  /\ UNCHANGED <<readable, delayed>>

LateRetry(id) ==
  /\ id \in delayed
  /\ delayed' = delayed \ {id}
  /\ UNCHANGED <<queue, readable, granted>>

Next == Scan \/ (\E id \in Ids : Repair(id) \/ FinishElsewhere(id) \/ LateRetry(id))
Spec == Init /\ [][Next]_vars /\ WF_vars(Scan)
NoLostClaims == Pending = Ids \ granted /\ Cardinality(Pending) = Len(queue)
NoPhantomGrants == granted \subseteq readable
ReadableEventuallyGranted == \A id \in Ids : (id \in readable) ~> (id \in granted)
====
