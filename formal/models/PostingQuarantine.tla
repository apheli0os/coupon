---- MODULE PostingQuarantine ----
EXTENDS Naturals
VARIABLES evidence, ledger, persisted, offset, adjacent, due
vars == <<evidence, ledger, persisted, offset, adjacent, due>>
Init == /\ evidence \in {"ok","conflict","invalid"}
        /\ ledger = 0 /\ persisted = FALSE /\ offset = FALSE /\ adjacent = FALSE /\ due = TRUE
RejectQueue == /\ due /\ UNCHANGED vars
Send == /\ due /\ due' = FALSE /\ UNCHANGED <<evidence,ledger,persisted,offset,adjacent>>
Retry == /\ ~due /\ ledger = 0 /\ due' = TRUE /\ UNCHANGED <<evidence,ledger,persisted,offset,adjacent>>
Post == /\ evidence = "ok" /\ ledger = 0 /\ ledger' = 1 /\ due' = FALSE
        /\ UNCHANGED <<evidence,persisted,offset,adjacent>>
Isolate == /\ evidence # "ok" /\ ~persisted /\ persisted' = TRUE
           /\ UNCHANGED <<evidence,ledger,offset,adjacent,due>>
NextRow == /\ ~adjacent /\ adjacent' = TRUE /\ UNCHANGED <<evidence,ledger,persisted,offset,due>>
Commit == /\ adjacent /\ ~offset /\ (persisted \/ ledger = 1) /\ offset' = TRUE
          /\ UNCHANGED <<evidence,ledger,persisted,adjacent,due>>
Repair == /\ persisted /\ evidence = "conflict" /\ evidence' = "ok"
          /\ UNCHANGED <<ledger,persisted,offset,adjacent,due>>
Next == RejectQueue \/ Send \/ Retry \/ Post \/ Isolate \/ NextRow \/ Commit \/ Repair
Spec == Init /\ [][Next]_vars /\ WF_vars(Post) /\ WF_vars(Isolate) /\ WF_vars(NextRow) /\ WF_vars(Commit)
EvidenceRequired == offset => adjacent /\ (persisted \/ ledger = 1)
NoFalsePayment == ledger \in 0..1 /\ (ledger = 1 => evidence = "ok" /\ ~due)
NoPartitionStarvation == <>offset
RepairCanPost == evidence = "ok" ~> ledger = 1
====
