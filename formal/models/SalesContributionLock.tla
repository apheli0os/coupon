---- MODULE SalesContributionLock ----
EXTENDS Integers
Activities == 1..2
Actions == {"create", "replay", "cancel"}
VARIABLES owner, captured, quantity, sold, applied
vars == <<owner, captured, quantity, sold, applied>>
Init ==
    /\ owner = [a \in Activities |-> "free"]
    /\ captured = [a \in Activities |-> -1]
    /\ quantity = captured
    /\ sold = [a \in Activities |-> 0] /\ applied = {}
LockActivity(a, action) ==
    /\ owner[a] = "free" /\ <<a,action>> \notin applied
    /\ owner' = [owner EXCEPT ![a] = action]
    /\ captured' = [captured EXCEPT ![a] = quantity[a]]
    /\ UNCHANGED <<quantity, sold, applied>>
Commit(a) ==
    /\ owner[a] # "free"
    /\ LET delta == IF owner[a] = "cancel"
                    THEN IF captured[a] = 1 THEN -1 ELSE 0
                    ELSE IF captured[a] = -1 THEN 1 ELSE 0
           updated == IF owner[a] = "cancel" THEN 0 ELSE IF captured[a] = -1 THEN 1 ELSE captured[a]
       IN /\ quantity' = [quantity EXCEPT ![a] = updated]
          /\ sold' = [sold EXCEPT ![a] = @ + delta]
    /\ applied' = applied \cup {<<a,owner[a]>>}
    /\ owner' = [owner EXCEPT ![a] = "free"]
    /\ UNCHANGED captured
Advance == \E a \in Activities : Commit(a) \/ (\E action \in Actions : LockActivity(a, action))
Done == applied = Activities \X Actions
Spec == Init /\ [][Advance \/ (Done /\ UNCHANGED vars)]_vars /\ WF_vars(Advance)
ReadAfterLock == \A a \in Activities : owner[a] # "free" => captured[a] = quantity[a]
IndependentWrites == \A a \in Activities : owner[a] # "free" => ENABLED Commit(a)
SalesMatch == \A a \in Activities : sold[a] = IF quantity[a] = 1 THEN 1 ELSE 0
NoResurrection == \A a \in Activities : <<a,"cancel">> \in applied => quantity[a] = 0
Progress == <> Done
====
