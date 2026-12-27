---- MODULE MessageOrigin ----
EXTENDS Naturals

Ids == {1, 2}
Sources == {"first", "second", "legacy"}
VARIABLES snapshot, sender, header, batch, worker, copied, sampled, links, parent
vars == <<snapshot, sender, header, batch, worker, copied, sampled, links, parent>>

Init ==
    /\ snapshot = [i \in Ids |-> IF i = 1 THEN "first" ELSE "second"]
    /\ sender = "legacy" /\ worker = "none" /\ batch = {}
    /\ header = [i \in Ids |-> "none"] /\ copied = {}
    /\ sampled = {} /\ links = {} /\ parent = "none"

Normalize(raw, fresh) == IF raw \in Sources THEN raw ELSE fresh
ValidatedOrigin ==
    \A i \in Ids :
        /\ Normalize(snapshot[i], sender) = snapshot[i]
        /\ Normalize("invalid", snapshot[i]) = snapshot[i]
        /\ snapshot[i] \in Sources

SwitchSender ==
    /\ sender' \in Sources
    /\ UNCHANGED <<snapshot, header, worker, batch, copied, sampled, links, parent>>

Copy(i) ==
    /\ copied' = copied \cup {i}
    /\ UNCHANGED <<snapshot, sender, header, batch, worker, sampled, links, parent>>

Publish(i) ==
    /\ i \in copied
    /\ header' = [header EXCEPT ![i] = IF @ = "none" THEN snapshot[i] ELSE @]
    /\ IF header[i] = "none" THEN sampled' \in {sampled, sampled \cup {i}}
       ELSE UNCHANGED sampled
    /\ UNCHANGED <<snapshot, sender, batch, worker, copied, links, parent>>

Begin(b) ==
    /\ worker = "none" /\ b # {}
    /\ \A i \in b : header[i] # "none"
    /\ batch' = b
    /\ links' = b \cap sampled
    /\ parent' = "none"
    /\ worker' = IF b = Ids THEN "batch" ELSE header[CHOOSE i \in b : TRUE]
    /\ UNCHANGED <<snapshot, sender, header, copied, sampled>>

Release ==
    /\ worker # "none" /\ worker' = "none" /\ batch' = {}
    /\ links' = {} /\ parent' = "none"
    /\ UNCHANGED <<snapshot, sender, header, copied, sampled>>

Next == SwitchSender \/ Release \/ (\E i \in Ids : Copy(i) \/ Publish(i)) \/ (\E b \in SUBSET Ids : Begin(b))
Spec == Init /\ [][Next]_vars
RetainOrigin == \A i \in Ids : header[i] = "none" \/ header[i] = snapshot[i]
MixedBatchDoesNotBorrowAnIndividual == batch = Ids => worker = "batch"
EmptyWorker == batch = {} <=> worker = "none"
OnlyCurrentSources == links = batch \cap sampled /\ parent = "none"
SamplingCannotBlockDelivery ==
    \A b \in SUBSET Ids : (worker = "none" /\ b # {} /\ \A i \in b : header[i] # "none") => ENABLED Begin(b)
====
