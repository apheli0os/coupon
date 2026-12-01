---- MODULE ActivityAdmission ----
EXTENDS Naturals, FiniteSets
CONSTANTS Slots, Waiters
Requests == 1..6
Keys == 0..1
Key(r) == r % 2
VARIABLES phase, mode, lastReceipt
vars == <<phase, mode, lastReceipt>>
Init == /\ phase = [r \in Requests |-> "idle"] /\ mode \in {"protected", "localRaw"} /\ lastReceipt = 0
Running(k) == {r \in Requests : Key(r) = k /\ phase[r] = "running"}
Waiting(k) == {r \in Requests : Key(r) = k /\ phase[r] = "waiting"}
Occupancy(k) == Cardinality(Running(k)) + Cardinality(Waiting(k))
Move(r, next) == /\ phase' = [phase EXCEPT ![r] = next] /\ UNCHANGED <<mode, lastReceipt>>
Enter(r) == /\ phase[r] = "idle"
            /\ (mode = "localRaw" \/ (Waiting(Key(r)) = {} /\ Cardinality(Running(Key(r))) < Slots))
            /\ Move(r, "running")
Queue(r) == /\ mode = "protected" /\ phase[r] = "idle" /\ Occupancy(Key(r)) < Slots + Waiters
            /\ (Waiting(Key(r)) # {} \/ Cardinality(Running(Key(r))) = Slots)
            /\ Move(r, "waiting")
Grant(r) == /\ phase[r] = "waiting" /\ Cardinality(Running(Key(r))) < Slots /\ Move(r, "running")
Refuse(r) == /\ mode = "protected" /\ phase[r] = "idle" /\ Occupancy(Key(r)) = Slots + Waiters
             /\ Move(r, "retryable")
Timeout(r) == /\ phase[r] = "waiting" /\ Move(r, "retryable")
Finish(r) == /\ phase[r] = "running" /\ Move(r, "committed")
Fail(r) == /\ phase[r] = "running" /\ Move(r, "retryable")
Retry(r) == /\ phase[r] = "retryable" /\ Move(r, "idle")
Lookup(r) == /\ phase[r] = "committed" /\ lastReceipt' = r /\ UNCHANGED <<phase, mode>>
Next == \E r \in Requests : Enter(r) \/ Queue(r) \/ Grant(r) \/ Refuse(r) \/ Timeout(r) \/ Finish(r)
                          \/ Fail(r) \/ Retry(r) \/ Lookup(r)
Spec == Init /\ [][Next]_vars
Bounded == mode = "protected" => \A k \in Keys : Cardinality(Running(k)) <= Slots /\ Occupancy(k) <= Slots + Waiters
IndependentActivity == \A r \in Requests : (phase[r] = "idle" /\ Occupancy(Key(r)) = 0) => ENABLED Enter(r)
RawAdmits == mode = "localRaw" => \A r \in Requests : phase[r] = "idle" => ENABLED Enter(r)
ReceiptAvailable == \A r \in Requests : phase[r] = "committed" => ENABLED Lookup(r)
OriginalReceipt == lastReceipt = 0 \/ lastReceipt \in {r \in Requests : phase[r] = "committed"}
====
