---- MODULE CouponAdmissionRetry ----
EXTENDS Naturals, FiniteSets

Keys == 1..4
Shards == {{1, 3}, {2, 4}}
VARIABLES todo, reading, ready, failed, rejected, created, unknown, attempts, mode
vars == <<todo, reading, ready, failed, rejected, created, unknown, attempts, mode>>

Init ==
    /\ todo = Keys /\ reading = Shards /\ ready = {} /\ failed = {}
    /\ rejected = {} /\ created = {} /\ unknown = {} /\ attempts = 0 /\ mode = "read"

Read(group, ok) ==
    /\ mode = "read" /\ group \in reading
    /\ reading' = reading \ {group}
    /\ ready' = IF ok THEN ready \cup (group \cap todo) ELSE ready
    /\ failed' = IF ok THEN failed ELSE failed \cup (group \cap todo)
    /\ todo' = IF ok THEN todo ELSE todo \ group
    /\ UNCHANGED <<rejected, created, unknown, attempts, mode>>

Join ==
    /\ mode = "read" /\ reading = {}
    /\ mode' = IF todo = {} THEN "done" ELSE "batch"
    /\ UNCHANGED <<todo, reading, ready, failed, rejected, created, unknown, attempts>>

Refuse(k) ==
    /\ mode = "batch" /\ k \in todo
    /\ todo' = todo \ {k} /\ rejected' = rejected \cup {k}
    /\ attempts' = attempts + 1
    /\ mode' = IF todo' = {} THEN "done"
               ELSE IF attempts' = 1 /\ Cardinality(todo') > 1 THEN "read" ELSE "single"
    /\ reading' = IF mode' = "read" THEN Shards ELSE {}
    /\ ready' = {}
    /\ UNCHANGED <<failed, created, unknown>>

Complete ==
    /\ mode \in {"batch", "single"}
    /\ mode' = "done" /\ todo' = {}
    /\ created' \in SUBSET todo
    /\ unknown' = todo \ created'
    /\ UNCHANGED <<reading, ready, failed, rejected, attempts>>

Next == Join \/ Complete \/ (\E k \in Keys : Refuse(k))
        \/ (\E group \in Shards, ok \in BOOLEAN : Read(group, ok))
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
Bounded == attempts <= 2 /\ (mode = "batch" => attempts < 2)
JoinBeforeLock == mode = "batch" => (ready = todo /\ reading = {})
Disjoint ==
    /\ Keys = todo \cup failed \cup rejected \cup created \cup unknown
    /\ Cardinality(Keys) = Cardinality(todo) + Cardinality(failed) + Cardinality(rejected)
                         + Cardinality(created) + Cardinality(unknown)
RollbackBeforeRetry == [][attempts' > attempts => UNCHANGED <<created, unknown>>]_vars
NeverRetryUnknown == [][unknown # {} => UNCHANGED vars]_vars
Drains == <>(mode = "done")
====
