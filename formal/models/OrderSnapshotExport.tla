----------------------- MODULE OrderSnapshotExport -----------------------
EXTENDS Naturals, Sequences

Rows == {1, 2}
Readers == {1, 2}
Owner == 1
VARIABLES db, view, state, file, received, leased
vars == <<db, view, state, file, received, leased>>

Init == /\ db = [r \in Rows |-> 0]
        /\ view = db
        /\ state = "new"
        /\ file = <<>>
        /\ received = [r \in Readers |-> <<>>] /\ leased = FALSE

Mutate == \E r \in Rows, status \in {0, 1, 2, 3} :
            /\ db' = [db EXCEPT ![r] = status]
            /\ UNCHANGED <<view, state, file, received, leased>>

PendingSnapshotPreserved ==
    \A r \in Rows : (r <= Len(file) /\ view[r] = 3) => file[r] = 3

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
        /\ state' = "failed" /\ leased' = FALSE
        /\ file' = <<>>
        /\ UNCHANGED <<db, view, received>>

Interrupt == /\ state = "writing" /\ leased
             /\ leased' = FALSE
             /\ UNCHANGED <<db, view, state, file, received>>

Reap == /\ state = "writing" /\ ~leased
        /\ state' = "failed" /\ file' = <<>>
        /\ UNCHANGED <<db, view, received, leased>>

ReadChunk == /\ state = "ready"
             /\ \E r \in Readers: /\ r = Owner /\ Len(received[r]) < 2
                                  /\ received' = [received EXCEPT ![r] = Append(@, file[Len(@) + 1])]
             /\ UNCHANGED <<db, view, state, file, leased>>

Expire == /\ state \in {"ready", "failed"}
          /\ state' = "expired"
          /\ file' = <<>>
          /\ UNCHANGED <<db, view, received, leased>>

Next == Mutate \/ Begin \/ Write \/ Publish \/ Fail \/ Interrupt \/ Reap \/ ReadChunk \/ Expire
Spec == Init /\ [][Next]_vars /\ WF_vars(Reap)
CompleteOnPublish == state = "ready" => file = <<view[1], view[2]>>
NoPartialDownload == Len(received[Owner]) > 0 => state \in {"ready", "expired"}
ConsistentDownload == \A i \in 1..Len(received[Owner]) : received[Owner][i] = view[i]
OwnerIsolation == \A r \in Readers \ {Owner}: received[r] = <<>>
FailedOnAbandon == (state = "writing" /\ ~leased) ~> (state \in {"failed", "expired"})
=============================================================================
