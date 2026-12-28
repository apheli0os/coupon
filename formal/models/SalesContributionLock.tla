---- MODULE SalesContributionLock ----
EXTENDS Integers
Activities == 1..2
Actions == {"create", "replay", "cancel"}
VARIABLES owner, captured, quantity, sold, applied, proposed, reread
vars == <<owner, captured, quantity, sold, applied, proposed, reread>>
Init ==
    /\ owner = [a \in Activities |-> "free"]
    /\ captured = [a \in Activities |-> -1]
    /\ quantity = captured
    /\ sold = [a \in Activities |-> 0] /\ applied = {}
    /\ proposed = {} /\ reread = {}
LockActivity(a, action) ==
    /\ owner[a] = "free" /\ <<a,action>> \notin applied
    /\ owner' = [owner EXCEPT ![a] = action]
    /\ captured' = [captured EXCEPT ![a] = quantity[a]]
    /\ UNCHANGED <<quantity, sold, applied>>
Start(a, action) ==
    /\ LockActivity(a, action)
    /\ IF action # "cancel" /\ <<a,action>> \notin reread
       THEN proposed' \in {proposed, proposed \cup {a}}
       ELSE UNCHANGED proposed
    /\ UNCHANGED reread
Retry(a) ==
    /\ a \in proposed
    /\ proposed' = proposed \ {a}
    /\ reread' = reread \cup {<<a,owner[a]>>}
    /\ owner' = [owner EXCEPT ![a] = "free"]
    /\ captured' = [captured EXCEPT ![a] = -1]
    /\ UNCHANGED <<quantity, sold, applied>>
Commit(a) ==
    /\ (a \in proposed => captured[a] = -1)
    /\ proposed' = proposed \ {a}
    /\ reread' = reread \ {<<a,owner[a]>>}
    /\ owner[a] # "free"
    /\ LET delta == IF owner[a] = "cancel"
                    THEN IF captured[a] = 1 THEN -1 ELSE 0
                    ELSE IF captured[a] = -1 THEN 1 ELSE 0
           updated == IF owner[a] = "cancel" THEN 0 ELSE IF captured[a] = -1 THEN 1 ELSE captured[a]
       IN /\ quantity' = [quantity EXCEPT ![a] = updated]
          /\ sold' = [sold EXCEPT ![a] = @ + delta]
    /\ applied' = applied \cup {<<a,owner[a]>>}
    /\ owner' = [owner EXCEPT ![a] = "free"]
    /\ captured' = [captured EXCEPT ![a] = -1]
Advance == \E a \in Activities : Commit(a) \/ Retry(a) \/ (\E action \in Actions : Start(a, action))
Done == applied = Activities \X Actions
Spec == Init /\ [][Advance \/ (Done /\ UNCHANGED vars)]_vars /\ WF_vars(Advance)
ReadAfterLock == \A a \in Activities : owner[a] # "free" => captured[a] = quantity[a]
IndependentWrites == \A a \in Activities : owner[a] # "free" => ENABLED (Commit(a) \/ Retry(a))
StrictInsert == \A a \in proposed : owner[a] \in {"create", "replay"} /\ <<a,owner[a]>> \notin reread
RollbackBeforeRetry == [][(\E a \in Activities : Retry(a)) => UNCHANGED <<sold, quantity, applied>>]_vars
DuplicateCannotCommit == \A a \in proposed : quantity[a] # -1 => ~ENABLED Commit(a)
SalesMatch == \A a \in Activities : sold[a] = IF quantity[a] = 1 THEN 1 ELSE 0
NoResurrection == \A a \in Activities : <<a,"cancel">> \in applied => quantity[a] = 0
Progress == <> Done
====
