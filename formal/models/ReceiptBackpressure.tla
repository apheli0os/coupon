---- MODULE ReceiptBackpressure ----
EXTENDS Naturals
VARIABLES kafkaHealth, receiptHealth, accepted, serving, policy, queued, reply
vars == <<kafkaHealth, receiptHealth, accepted, serving, policy, queued, reply>>

Init == /\ kafkaHealth = 0 /\ receiptHealth = 0 /\ accepted = FALSE /\ serving = TRUE
        /\ policy \in {"protected", "localRaw"}
        /\ queued = FALSE /\ reply = "NONE"

Streak(previous, good) == IF ~good THEN 0 ELSE IF previous < 3 THEN previous + 1 ELSE 3
ObserveKafka(good) == /\ kafkaHealth' = Streak(kafkaHealth, good)
                      /\ UNCHANGED <<receiptHealth, accepted, serving, policy, queued, reply>>
ObserveReceipt(good) == /\ receiptHealth' = Streak(receiptHealth, good)
                        /\ UNCHANGED <<kafkaHealth, accepted, serving, policy, queued, reply>>
Toggle == /\ serving' = ~serving
          /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, policy, queued, reply>>

Permitted == serving /\ (policy = "localRaw" \/ (kafkaHealth = 3 /\ receiptHealth = 3))
Queue == /\ ~queued /\ Permitted /\ queued' = TRUE /\ reply' = "NONE"
         /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy>>
FastFail == /\ ~queued /\ ~Permitted /\ ~accepted /\ reply' = "BUSY_BEFORE_LOCK"
            /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued>>
ReplayWithoutLock == /\ ~queued /\ ~Permitted /\ accepted /\ reply' = "REPLAY"
                     /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued>>
DecideUnderLock == /\ queued /\ queued' = FALSE
                   /\ reply' = IF accepted THEN "REPLAY" ELSE IF Permitted THEN "ACCEPTED" ELSE "BUSY_AFTER_LOCK"
                   /\ accepted' = (accepted \/ Permitted)
                   /\ UNCHANGED <<kafkaHealth, receiptHealth, serving, policy>>

Next == Toggle \/ Queue \/ FastFail \/ ReplayWithoutLock \/ DecideUnderLock
        \/ \E healthy \in BOOLEAN : ObserveKafka(healthy) \/ ObserveReceipt(healthy)
Spec == Init /\ [][Next]_vars
LookupRequiresReceipt == reply \in {"REPLAY", "ACCEPTED"} => accepted
FreshForNew == [][(policy = "protected" /\ ~accepted /\ accepted') => (kafkaHealth = 3 /\ receiptHealth = 3)]_vars
DrainAlwaysCloses == [][(~accepted /\ accepted') => serving]_vars
RawCanMeasure == (policy = "localRaw" /\ serving /\ ~queued) => ENABLED Queue
ClosedGateSkipsLock == (~queued /\ ~Permitted) => ~ENABLED Queue
ClosedGateAllowsReplay == (~queued /\ ~Permitted /\ accepted) => ENABLED ReplayWithoutLock
QueuedReplaySurvivesGateClosure == [][(queued /\ accepted /\ ~queued') => reply' = "REPLAY"]_vars
====
