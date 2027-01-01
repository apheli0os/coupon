---- MODULE KafkaDurableClose ----
EXTENDS Naturals, FiniteSets

Orders == {"paid", "first", "second"}
Total == 4
VARIABLES pending, cancelled, confirmed, inBucket, closed, snapshot,
          sqlClosed, late, credited, available, observed, valid
vars == <<pending, cancelled, confirmed, inBucket, closed, snapshot,
          sqlClosed, late, credited, available, observed, valid>>

Init ==
    /\ pending = Orders /\ inBucket = Total - Cardinality(Orders)
    /\ closed = FALSE /\ snapshot = 0 /\ sqlClosed = FALSE
    /\ late = {} /\ credited = {} /\ available = 0
    /\ cancelled = {} /\ confirmed = {} /\ observed = 0 /\ valid = FALSE

PublishCancel(o) ==
    /\ o \in Orders \ (cancelled \cup {"paid"})
    /\ cancelled' = cancelled \cup {o}
    /\ UNCHANGED <<pending, confirmed, inBucket, closed, snapshot, sqlClosed,
                   late, credited, available, observed, valid>>

ConsumeCancel(o) ==
    /\ o \in cancelled \cap pending
    /\ pending' = pending \ {o}
    /\ IF closed THEN
           /\ late' = late \cup {o} /\ UNCHANGED inBucket
       ELSE
           /\ inBucket' = inBucket + 1 /\ UNCHANGED late
    /\ UNCHANGED <<closed, snapshot, sqlClosed, credited, available,
                   cancelled, confirmed, observed, valid>>

Confirm(o) ==
    /\ o \in cancelled \ (pending \cup confirmed)
    /\ o \notin late \/ o \in credited
    /\ confirmed' = confirmed \cup {o}
    /\ UNCHANGED <<pending, cancelled, inBucket, closed, snapshot, sqlClosed,
                   late, credited, available, observed, valid>>

CloseRedis ==
    /\ ~closed
    /\ closed' = TRUE /\ snapshot' = inBucket /\ inBucket' = 0
    /\ observed' = inBucket /\ valid' = TRUE
    /\ UNCHANGED <<pending, sqlClosed, late, credited, available, cancelled, confirmed>>

ReadStale ==
    /\ closed /\ ~sqlClosed /\ valid /\ observed = snapshot
    /\ observed' \in 0..Total
    /\ observed' # snapshot
    /\ valid' \in BOOLEAN
    /\ UNCHANGED <<pending, inBucket, closed, snapshot, sqlClosed, late,
                   credited, available, cancelled, confirmed>>

Reconcile ==
    /\ closed /\ ~sqlClosed /\ (~valid \/ observed # snapshot)
    /\ observed' = snapshot /\ valid' = TRUE
    /\ UNCHANGED <<pending, inBucket, closed, snapshot, sqlClosed, late,
                   credited, available, cancelled, confirmed>>

CloseSQL ==
    /\ closed /\ ~sqlClosed /\ valid
    /\ observed = snapshot
    /\ observed + Cardinality(Orders \ confirmed) = Total
    /\ sqlClosed' = TRUE /\ available' = available + observed
    /\ UNCHANGED <<pending, inBucket, closed, snapshot, late, credited,
                   cancelled, confirmed, observed, valid>>

ReturnSKU(o) ==
    /\ sqlClosed /\ o \in late \ credited
    /\ credited' = credited \cup {o}
    /\ available' = available + 1
    /\ UNCHANGED <<pending, inBucket, closed, snapshot, sqlClosed, late,
                   cancelled, confirmed, observed, valid>>

Next == CloseRedis \/ ReadStale \/ Reconcile \/ CloseSQL
        \/ \E o \in Orders: PublishCancel(o) \/ ConsumeCancel(o) \/ Confirm(o) \/ ReturnSKU(o)
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Reconcile)
    /\ SF_vars(CloseSQL)
    /\ \A o \in Orders: WF_vars(ConsumeCancel(o)) /\ WF_vars(Confirm(o)) /\ WF_vars(ReturnSKU(o))

Conserved ==
    /\ "paid" \in pending
    /\ (closed => inBucket = 0)
    /\ (sqlClosed => closed)
    /\ credited \subseteq late
    /\ pending \cap late = {}
    /\ confirmed \subseteq cancelled \ (pending \cup (late \ credited))
    /\ available + inBucket + Cardinality(pending) + Cardinality(late \ credited)
        + (IF closed /\ ~sqlClosed THEN snapshot ELSE 0) = Total

EventuallyReturned == closed ~> (sqlClosed /\ credited = late)
ReturnsConfirmed == \A o \in Orders: (o \in cancelled) ~> (o \in confirmed)
====
