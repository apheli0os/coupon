---- MODULE AdmissionDispatchProbe ----
EXTENDS Naturals

Workers == {1, 2}
VARIABLES stage, due, owner, sent, sql
vars == <<stage, due, owner, sent, sql>>

Init ==
  /\ stage = [w \in Workers |-> "idle"] /\ due \in BOOLEAN
  /\ owner = 0 /\ sent = FALSE /\ sql \in BOOLEAN

Poll(w, available) ==
  /\ stage[w] = "idle"
  /\ stage' = [stage EXCEPT ![w] = IF sql \/ (available /\ due) THEN "scan" ELSE "idle"]
  /\ UNCHANGED <<due, owner, sent, sql>>

Arrive ==
  /\ ~due /\ owner = 0 /\ ~sent /\ due' = TRUE
  /\ UNCHANGED <<stage, owner, sent, sql>>

Scan(w, commit) ==
  /\ stage[w] = "scan"
  /\ IF due /\ owner = 0 /\ commit
     THEN /\ owner' = w /\ due' = FALSE
          /\ stage' = [stage EXCEPT ![w] = "leased"]
     ELSE /\ stage' = [stage EXCEPT ![w] = "idle"]
          /\ UNCHANGED <<due, owner>>
  /\ UNCHANGED <<sent, sql>>

Finish(w, delivered) ==
  /\ stage[w] = "leased" /\ owner = w
  /\ stage' = [stage EXCEPT ![w] = "idle"] /\ owner' = 0
  /\ sent' = delivered /\ due' = ~delivered
  /\ UNCHANGED sql

Next ==
  \/ Arrive
  \/ \E w \in Workers, ok \in BOOLEAN : Poll(w, ok) \/ Scan(w, ok) \/ Finish(w, ok)

Spec == Init /\ [][Next]_vars
        /\ \A w \in Workers : SF_vars(Poll(w, TRUE)) /\ SF_vars(Scan(w, TRUE)) /\ SF_vars(Finish(w, TRUE))

ExclusiveLease ==
  /\ (owner # 0 => ~due /\ ~sent)
  /\ (sent => ~due /\ owner = 0)
  /\ \A w \in Workers : (owner = w) = (stage[w] = "leased")
DispatchAfterLease == [][(~sent /\ sent') => owner \in Workers]_vars
DueCannotVanish == [][(due /\ ~due') => owner' \in Workers]_vars
EventuallySent == [](due => <>sent)
====
