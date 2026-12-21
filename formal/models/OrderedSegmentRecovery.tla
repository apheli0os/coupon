---- MODULE OrderedSegmentRecovery ----
EXTENDS Naturals

VARIABLES size, limit, cuts, cursor, durable, confirmed, splitEnd, singleEnd, retried
vars == <<size, limit, cuts, cursor, durable, confirmed, splitEnd, singleEnd, retried>>

Init ==
    /\ size \in {1, 16, 17, 31, 32, 33, 39, 48, 63, 64, 65}
    /\ limit \in {16, 32}
    /\ cuts \in CASE size = 16 -> {{}, {4,8,12}, {1,2,15}}
                  [] size = 39 -> {{}, {3,33}, {16,17,32}}
                  [] size = 65 -> {{}, {1,32,64}}
                  [] OTHER -> {{}}
    /\ cursor = 0 /\ durable = 0 /\ confirmed = 0
    /\ splitEnd = 0 /\ singleEnd = 0 /\ retried = FALSE

Min(a,b) == IF a < b THEN a ELSE b
LimitEnd == IF cursor < singleEnd THEN cursor + 1
            ELSE IF cursor < splitEnd THEN Min(cursor + 16, splitEnd)
            ELSE Min(cursor + limit, size)
PossibleEnds == {LimitEnd} \cup {n \in cuts : cursor < n /\ n < LimitEnd}
End == CHOOSE n \in PossibleEnds: \A other \in PossibleEnds: n <= other

Decline ==
    /\ End > cursor + 1
    /\ IF End > cursor + 16
          THEN /\ splitEnd' = End /\ UNCHANGED singleEnd
          ELSE /\ singleEnd' = End /\ UNCHANGED splitEnd
    /\ UNCHANGED <<size, limit, cuts, cursor, durable, confirmed, retried>>

Finish ==
    /\ cursor < size
    /\ cursor = durable \/ End = cursor + 1
    /\ cursor' = End
    /\ durable' = IF cursor = durable THEN End ELSE durable
    /\ confirmed' = End
    /\ splitEnd' = IF End >= splitEnd THEN 0 ELSE splitEnd
    /\ singleEnd' = IF End >= singleEnd THEN 0 ELSE singleEnd
    /\ UNCHANGED <<size, limit, cuts, retried>>

RetryFromHead ==
    /\ cursor < size /\ ~retried
    /\ retried' = TRUE
    /\ durable' \in IF cursor = durable THEN {durable, End} ELSE {durable}
    /\ splitEnd' = 0 /\ singleEnd' = 0
    /\ UNCHANGED <<size, limit, cuts, cursor, confirmed>>

Next == Decline \/ Finish \/ RetryFromHead \/ (cursor = size /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Decline \/ Finish)

PrefixSafe ==
    /\ confirmed <= cursor /\ cursor <= durable /\ durable <= size
    /\ End <= size /\ End <= cursor + limit
    /\ (cursor < size => End > cursor)
    /\ (\A boundary \in cuts: cursor < boundary => End <= boundary)
    /\ (cursor < splitEnd => End <= splitEnd /\ End <= cursor + 16)
    /\ (cursor < singleEnd => End = cursor + 1)

RetryPreservesFirstUnconfirmed ==
    [][~retried /\ retried' => /\ cursor' = cursor /\ confirmed' = confirmed
                               /\ splitEnd' = 0 /\ singleEnd' = 0]_vars
AtomicNewWrites == [][durable' # durable => cursor = durable /\ durable' = End]_vars
NoSkippedRecords == [][cursor' # cursor => cursor' = End /\ durable' >= End]_vars
ReplayOneByOne == [][cursor < durable /\ cursor' > cursor => cursor' = cursor + 1 /\ durable' = durable]_vars
Drains == <>(cursor = size)
====
