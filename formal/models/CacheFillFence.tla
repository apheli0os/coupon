---- MODULE CacheFillFence ----
EXTENDS Naturals, FiniteSets

Readers == {1, 2}
VARIABLES source, redis, ticket, nextTicket, captured, loaded, rejected, fallback, wallet
cache == <<source, redis, ticket, nextTicket, captured, loaded, rejected>>
vars == <<cache, fallback, wallet>>
Init ==
    /\ wallet \in BOOLEAN
    /\ source = 1 /\ redis = 0 /\ ticket = 0 /\ nextTicket = 1
    /\ captured = [i \in Readers |-> 0] /\ loaded = [i \in Readers |-> 0]
    /\ rejected = {} /\ fallback = {}
Reserve(i) ==
    /\ redis = 0 /\ captured[i] = 0 /\ i \notin fallback
    /\ (ticket # 0 \/ nextTicket <= 4)
    /\ ticket' = IF ticket = 0 THEN nextTicket ELSE ticket
    /\ nextTicket' = IF ticket = 0 THEN nextTicket + 1 ELSE nextTicket
    /\ captured' = [captured EXCEPT ![i] = ticket']
    /\ UNCHANGED <<source, redis, loaded, rejected>>
Load(i) ==
    /\ captured[i] # 0 /\ loaded[i] = 0
    /\ loaded' = [loaded EXCEPT ![i] = source]
    /\ UNCHANGED <<source, redis, ticket, nextTicket, captured, rejected>>
Finish(i) ==
    /\ loaded[i] # 0
    /\ IF ticket = captured[i] /\ redis = 0
       THEN /\ redis' = loaded[i] /\ ticket' \in {0, ticket} /\ UNCHANGED rejected
       ELSE /\ rejected' = rejected \cup {i} /\ UNCHANGED <<redis, ticket>>
    /\ loaded' = [loaded EXCEPT ![i] = 0]
    /\ captured' = [captured EXCEPT ![i] = 0]
    /\ UNCHANGED <<source, nextTicket>>
Invalidate ==
    /\ source < 3 /\ source' = source + 1 /\ redis' = 0
    /\ ticket' \in IF nextTicket <= 4 /\ (~wallet \/ ticket # 0) THEN {0, nextTicket} ELSE {0}
    /\ nextTicket' = IF ticket' = 0 THEN nextTicket ELSE nextTicket + 1
    /\ UNCHANGED <<captured, loaded, rejected>>
Expire ==
    /\ (ticket # 0 \/ redis # 0)
    /\ ticket' \in {0, ticket} /\ redis' \in {0, redis}
    /\ ticket' = 0 \/ redis' = 0
    /\ UNCHANGED <<source, nextTicket, captured, loaded, rejected>>
Bypass(i) ==
    /\ captured[i] = 0 /\ i \notin fallback /\ Cardinality(fallback) < 1
    /\ fallback' = fallback \cup {i} /\ UNCHANGED cache
ReturnWithoutCaching(i) ==
    /\ i \in fallback /\ fallback' = fallback \ {i} /\ UNCHANGED cache
FailWrite(i) ==
    /\ loaded[i] # 0
    /\ loaded' = [loaded EXCEPT ![i] = 0] /\ captured' = [captured EXCEPT ![i] = 0]
    /\ UNCHANGED <<source, redis, ticket, nextTicket, rejected>>
Next == /\ UNCHANGED wallet
        /\ \/ (Invalidate \/ Expire \/ \E i \in Readers : Reserve(i) \/ Load(i) \/ Finish(i) \/ FailWrite(i))
              /\ UNCHANGED fallback
           \/ \E i \in Readers : Bypass(i) \/ ReturnWithoutCaching(i)
Spec == Init /\ [][Next]_vars
NoLateOverwrite == redis = 0 \/ redis = source
NoReusedTicket == \A i \in Readers : captured[i] < nextTicket
BoundedBypass == Cardinality(fallback) <= 1 /\ \A i \in fallback : captured[i] = 0 /\ loaded[i] = 0
RejectedNeverStores == [][\A i \in Readers : Finish(i) /\ ticket # captured[i] => UNCHANGED redis]_vars
NoColdInvalidationWrite == [][wallet /\ ticket = 0 /\ source' # source => ticket' = 0 /\ UNCHANGED nextTicket]_vars
InvalidateRevokesReader == [][source' # source /\ ticket # 0 => ticket' # ticket /\ redis' = 0]_vars
====
