---- MODULE ReceiptBackpressure ----
EXTENDS Naturals
VARIABLES kafkaHealth, receiptHealth, accepted, replayed, serving, policy
vars == <<kafkaHealth, receiptHealth, accepted, replayed, serving, policy>>
Init == /\ kafkaHealth = 0 /\ receiptHealth = 0 /\ accepted = FALSE /\ replayed = FALSE /\ serving = TRUE
        /\ policy \in {"protected", "localRaw"}
Streak(previous, good) == IF ~good THEN 0 ELSE IF previous < 3 THEN previous + 1 ELSE 3
ObserveKafka(good) == /\ kafkaHealth' = Streak(kafkaHealth, good)
                      /\ UNCHANGED <<receiptHealth, accepted, replayed, serving, policy>>
ObserveReceipt(good) == /\ receiptHealth' = Streak(receiptHealth, good)
                        /\ UNCHANGED <<kafkaHealth, accepted, replayed, serving, policy>>
Accept == /\ serving /\ ~accepted /\ (policy = "localRaw" \/ (kafkaHealth = 3 /\ receiptHealth = 3))
          /\ accepted' = TRUE /\ UNCHANGED <<kafkaHealth, receiptHealth, replayed, serving, policy>>
Lookup == /\ accepted /\ replayed' = TRUE /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy>>
Toggle == /\ serving' = ~serving /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, replayed, policy>>
Next == Toggle \/ Accept \/ Lookup \/ \E healthy \in BOOLEAN : ObserveKafka(healthy) \/ ObserveReceipt(healthy)
Spec == Init /\ [][Next]_vars
LookupRequiresReceipt == replayed => accepted
FreshForNew == [][(policy = "protected" /\ ~accepted /\ accepted') => (kafkaHealth = 3 /\ receiptHealth = 3)]_vars
DrainAlwaysCloses == [][(~accepted /\ accepted') => serving]_vars
RawCanMeasure == (policy = "localRaw" /\ serving /\ ~accepted) => ENABLED Accept
====
