---- MODULE PostingQuarantine ----
EXTENDS Naturals
Neighbours == 1..2
Partitions == 1..2
VARIABLES evidence, ledger, persisted, offset, adjacent, due, fetching
delivery == <<evidence, ledger, persisted, offset, adjacent, due>>
vars == <<delivery, fetching>>
Init == /\ evidence \in {"ok","conflict","invalid"}
        /\ fetching \in BOOLEAN
        /\ ledger = 0 /\ persisted = FALSE /\ offset = {} /\ adjacent = [i \in Neighbours |-> 0] /\ due = TRUE
RejectQueue == /\ due /\ UNCHANGED vars
Send == /\ due /\ due' = FALSE /\ UNCHANGED <<evidence,ledger,persisted,offset,adjacent>>
Retry == /\ ~due /\ ledger = 0 /\ due' = TRUE /\ UNCHANGED <<evidence,ledger,persisted,offset,adjacent>>
Post == /\ evidence = "ok" /\ ledger = 0 /\ ledger' = 1 /\ due' = FALSE
        /\ UNCHANGED <<evidence,persisted,offset,adjacent>>
Isolate == /\ evidence # "ok" /\ ~persisted /\ persisted' = TRUE
           /\ UNCHANGED <<evidence,ledger,offset,adjacent,due>>
Pending == {i \in Neighbours : adjacent[i] = 0}
NextRow ==
    \E i \in Pending :
        /\ adjacent' = [adjacent EXCEPT ![i] = @ + 1]
        /\ UNCHANGED <<evidence,ledger,persisted,offset,due>>
ReplayLockedBatch ==
    /\ evidence = "ok"
    /\ adjacent' = [i \in Neighbours |-> IF i \in Pending THEN adjacent[i] + 1 ELSE adjacent[i]]
    /\ ledger' = IF ledger = 0 THEN ledger + 1 ELSE ledger
    /\ due' = FALSE
    /\ UNCHANGED <<evidence,persisted,offset>>
QuarantineFailure ==
    /\ evidence # "ok" /\ ~persisted /\ Pending = {}
    /\ UNCHANGED vars
ReplayUnconfirmedPoll ==
    /\ offset # Partitions /\ evidence # "ok"
    /\ adjacent' = [i \in Neighbours |-> IF i \in Pending THEN adjacent[i] + 1 ELSE adjacent[i]]
    /\ UNCHANGED <<evidence,ledger,persisted,offset,due>>
Commit == /\ Pending = {} /\ (persisted \/ ledger = 1)
          /\ \E p \in Partitions \ offset : offset' = offset \cup {p}
          /\ UNCHANGED <<evidence,ledger,persisted,adjacent,due>>
Repair == /\ persisted /\ evidence = "conflict" /\ evidence' = "ok"
          /\ UNCHANGED <<ledger,persisted,offset,adjacent,due>>
DeliveryStep == QuarantineFailure \/ ReplayUnconfirmedPoll \/ RejectQueue \/ Send \/ Retry \/ Post \/ ReplayLockedBatch \/ Isolate \/ NextRow \/ Commit \/ Repair
ReceivePoll == fetching /\ fetching' = FALSE /\ UNCHANGED delivery
AfterReceive(action) == ~fetching /\ UNCHANGED fetching /\ action
Next == ReceivePoll \/ AfterReceive(DeliveryStep)
Spec == Init /\ [][Next]_vars /\ WF_vars(ReceivePoll)
        /\ WF_vars(AfterReceive(Post)) /\ WF_vars(AfterReceive(Isolate))
        /\ WF_vars(AfterReceive(NextRow)) /\ WF_vars(AfterReceive(Commit))
NoCommitWhileFetching == fetching => offset = {} /\ ledger = 0 /\ ~persisted /\ Pending = Neighbours
EvidenceRequired == offset # {} => Pending = {} /\ (persisted \/ ledger = 1)
AtMostOnePosting == \A i \in Neighbours : adjacent[i] \in 0..1
CommittedPostingsStayFinal ==
    [][/\ (ledger = 1 => ledger' = 1)
       /\ (\A i \in Neighbours : adjacent[i] = 1 => adjacent'[i] = 1)]_vars
NoFalsePayment == ledger \in 0..1 /\ (ledger = 1 => evidence = "ok" /\ ~due)
NoPartitionStarvation == <>(offset = Partitions)
HealthyRowsCanFinish == (evidence # "ok" /\ ~persisted) ~> (Pending = {})
UnacknowledgedPollRetainsEvidence ==
    [][(QuarantineFailure \/ ReplayUnconfirmedPoll) => UNCHANGED <<offset, persisted, ledger>>]_vars
RepairCanPost == evidence = "ok" ~> ledger = 1
====
