---- MODULE OrderEventMasks ----
EXTENDS Naturals

VARIABLES snapshot, confirmed, pending, target, busy, owner, original, phase
vars == <<snapshot, confirmed, pending, target, busy, owner, original, phase>>
Bits == {1,2,4}
Has(mask, bit) == (mask \div bit) % 2 = 1
Members(mask) == {b \in Bits : Has(mask, b)}
Encode(s) == (IF 1 \in s THEN 1 ELSE 0) + (IF 2 \in s THEN 2 ELSE 0) + (IF 4 \in s THEN 4 ELSE 0)
Intersection(a, b) == Encode(Members(a) \cap Members(b))
Init ==
    /\ snapshot \in 1..5
    /\ confirmed \in SUBSET Members(snapshot)
    /\ pending \in 0..5
    /\ busy \in BOOLEAN /\ owner \in {"exact","otherBuyer","otherCase"}
    /\ original = pending /\ target = 0 /\ phase = "before"
Lock ==
    /\ phase = "before"
    /\ target' = IF ~busy /\ owner = "exact" THEN Intersection(pending, Encode(confirmed)) ELSE 0
    /\ phase' = "locked"
    /\ UNCHANGED <<snapshot, confirmed, pending, busy, owner, original>>
Clear == pending - Intersection(pending, target)
Commit ==
    /\ phase = "locked" /\ pending' = Clear /\ phase' = "committed"
    /\ UNCHANGED <<snapshot, confirmed, target, busy, owner, original>>
Rollback ==
    /\ phase = "locked" /\ phase' = "failed"
    /\ UNCHANGED <<snapshot, confirmed, pending, target, busy, owner, original>>
Replay ==
    /\ phase = "committed" /\ pending' = Clear /\ phase' = "replayed"
    /\ UNCHANGED <<snapshot, confirmed, target, busy, owner, original>>
Next == Lock \/ Commit \/ Rollback \/ Replay \/ (phase \in {"failed","replayed"} /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
ExactRemoval ==
    Members(pending) = IF phase \in {"committed","replayed"} /\ ~busy /\ owner = "exact"
                       THEN Members(original) \ confirmed ELSE Members(original)
NoPhantomAck == (busy \/ owner # "exact" \/ phase = "failed") => pending = original
NoLostNewEvent == Members(original) \ Members(snapshot) \subseteq Members(pending)
Bounded == pending \in 0..5 /\ Members(target) \subseteq confirmed
SafeReplay == [][Replay => UNCHANGED pending]_vars
====
