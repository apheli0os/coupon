---- MODULE WorkerSlotLease ----
EXTENDS Naturals
Workers == 1..3
Slots == 1..2
VARIABLES owner, ttl, local, valid
vars == <<owner, ttl, local, valid>>
Init ==
  /\ owner = [s \in Slots |-> 0] /\ ttl = [s \in Slots |-> 0]
  /\ local = [w \in Workers |-> 0] /\ valid = [w \in Workers |-> 0]
Acquire(w, s) ==
  /\ valid[w] = 0 /\ ttl[s] = 0
  /\ owner' = [owner EXCEPT ![s] = w]
  /\ ttl' = [ttl EXCEPT ![s] = 4]
  /\ local' = [local EXCEPT ![w] = s]
  /\ valid' = [valid EXCEPT ![w] = 2]
Renew(w) ==
  /\ local[w] \in Slots /\ owner[local[w]] = w /\ ttl[local[w]] > 0
  /\ ttl' = [ttl EXCEPT ![local[w]] = 4] /\ valid' = [valid EXCEPT ![w] = 2]
  /\ UNCHANGED <<owner, local>>
Tick ==
  /\ ttl' = [s \in Slots |-> IF ttl[s] = 0 THEN 0 ELSE ttl[s] - 1]
  /\ valid' = [w \in Workers |-> IF valid[w] = 0 THEN 0 ELSE valid[w] - 1]
  /\ UNCHANGED <<owner, local>>
Next == Tick \/ (\E w \in Workers : Renew(w) \/ (\E s \in Slots : Acquire(w,s)))
Spec == Init /\ [][Next]_vars
ActiveLeaseOwned == \A w \in Workers : valid[w] > 0 => owner[local[w]] = w /\ ttl[local[w]] > valid[w]
UniqueSlot == \A a,b \in Workers : (a # b /\ valid[a] > 0 /\ valid[b] > 0) => local[a] # local[b]
====
