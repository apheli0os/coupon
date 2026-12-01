----------------------- MODULE OrderSnapshotExport -----------------------
EXTENDS Naturals, Sequences

Rows == {1, 2}
Readers == {1, 2}
Owner == 1
VARIABLES db, view, state, file, received, leased, probe
storage == <<db, view, state, file, received, leased>>
vars == <<storage, probe>>

Init == /\ db = [r \in Rows |-> 0]
        /\ view = db
        /\ state = "new" /\ probe = "idle"
        /\ file = <<>>
        /\ received = [r \in Readers |-> <<>>] /\ leased = FALSE

Mutate == \E r \in Rows :
            /\ db' = [db EXCEPT ![r] = 1 - @]
            /\ UNCHANGED <<view, state, file, received, leased>>

Begin == /\ state = "new"
         /\ view' = db
         /\ state' = "writing" /\ leased' = TRUE
         /\ UNCHANGED <<db, file, received>>

Write == /\ state = "writing" /\ leased
         /\ Len(file) < 2
         /\ file' = Append(file, view[Len(file) + 1])
         /\ UNCHANGED <<db, view, state, received, leased>>

Publish == /\ state = "writing" /\ leased
           /\ Len(file) = 2
           /\ state' = "ready" /\ leased' = FALSE
           /\ UNCHANGED <<db, view, file, received>>

Fail == /\ state = "writing" /\ leased
        /\ state' = "failing" /\ leased' = FALSE
        /\ UNCHANGED <<db, view, received, file>>

Interrupt == /\ state = "writing" /\ leased
             /\ leased' = FALSE
             /\ UNCHANGED <<db, view, state, file, received>>

Reap == /\ state = "writing" /\ ~leased
        /\ state' = "failing"
        /\ UNCHANGED <<db, view, file, received, leased>>

RemovePart == /\ state = "failing" /\ state' = "failed" /\ file' = <<>>
              /\ UNCHANGED <<db, view, received, leased>>

Poll == /\ UNCHANGED storage
        /\ \/ /\ probe = "idle" /\ state = "writing" /\ probe' = "checkPart"
           \/ /\ probe = "checkPart"
              /\ probe' = IF state \in {"writing", "ready", "failing"} THEN "idle" ELSE "recheckFailed"
           \/ /\ probe = "recheckFailed"
              /\ probe' = IF state = "failed" THEN "idle" ELSE "missing"

ReadChunk == /\ state = "ready"
             /\ \E r \in Readers: /\ r = Owner /\ Len(received[r]) < 2
                                  /\ received' = [received EXCEPT ![r] = Append(@, file[Len(@) + 1])]
             /\ UNCHANGED <<db, view, state, file, leased>>

Expire == /\ state \in {"ready", "failed"}
          /\ state' = "expired"
          /\ file' = <<>>
          /\ UNCHANGED <<db, view, received, leased>>

Maintain == Mutate \/ Begin \/ Write \/ Publish \/ Fail \/ Interrupt \/ Reap \/ RemovePart \/ ReadChunk \/ Expire
Next == (Maintain /\ UNCHANGED probe) \/ Poll
Spec == Init /\ [][Next]_vars /\ WF_vars(Reap /\ UNCHANGED probe) /\ WF_vars(RemovePart /\ UNCHANGED probe)
KnownExportVisible == probe = "missing" => state = "expired"
CompleteOnPublish == state = "ready" => file = <<view[1], view[2]>>
NoPartialDownload == Len(received[Owner]) > 0 => state \in {"ready", "expired"}
ConsistentDownload == \A i \in 1..Len(received[Owner]) : received[Owner][i] = view[i]
OwnerIsolation == \A r \in Readers \ {Owner}: received[r] = <<>>
FailedOnAbandon == (state = "writing" /\ ~leased) ~> (state \in {"failed", "expired"})
=============================================================================
