---- MODULE KafkaDurableClose ----
EXTENDS Naturals, FiniteSets

Orders == {"a","b"}
Total == 3
VARIABLES pending, inBucket, closed, snapshot, sqlClosed, late, credited, available
vars == <<pending, inBucket, closed, snapshot, sqlClosed, late, credited, available>>

Init ==
    /\ pending = Orders /\ inBucket = Total - Cardinality(Orders)
    /\ closed = FALSE /\ snapshot = 0 /\ sqlClosed = FALSE
    /\ late = {} /\ credited = {} /\ available = 0

Cancel(o) ==
    /\ o \in pending
    /\ pending' = pending \ {o}
    /\ IF closed THEN
           /\ late' = late \cup {o} /\ UNCHANGED inBucket
       ELSE
           /\ inBucket' = inBucket + 1 /\ UNCHANGED late
    /\ UNCHANGED <<closed, snapshot, sqlClosed, credited, available>>

CloseRedis ==
    /\ ~closed
    /\ closed' = TRUE /\ snapshot' = inBucket /\ inBucket' = 0
    /\ UNCHANGED <<pending, sqlClosed, late, credited, available>>

CloseSQL ==
    /\ closed /\ ~sqlClosed
    /\ sqlClosed' = TRUE /\ available' = available + snapshot
    /\ UNCHANGED <<pending, inBucket, closed, snapshot, late, credited>>

ReturnSKU(o) ==
    /\ sqlClosed /\ o \in late \ credited
    /\ credited' = credited \cup {o}
    /\ available' = available + 1
    /\ UNCHANGED <<pending, inBucket, closed, snapshot, sqlClosed, late>>

Next == CloseRedis \/ CloseSQL \/ \E o \in Orders: Cancel(o) \/ ReturnSKU(o)
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(CloseSQL)
    /\ \A o \in Orders: WF_vars(ReturnSKU(o))

Conserved ==
    /\ (closed => inBucket = 0)
    /\ (sqlClosed => closed)
    /\ credited \subseteq late
    /\ pending \cap late = {}
    /\ available + inBucket + Cardinality(pending) + Cardinality(late \ credited)
        + (IF closed /\ ~sqlClosed THEN snapshot ELSE 0) = Total

EventuallyReturned == closed ~> (sqlClosed /\ credited = late)
====
