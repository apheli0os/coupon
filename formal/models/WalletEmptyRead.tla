---- MODULE WalletEmptyRead ----
EXTENDS Naturals, Sequences

VARIABLES granted, members, hint, state, result, primaryOnly
vars == <<granted, members, hint, state, result, primaryOnly>>
Marker == 1
Coupon == 2
Init ==
    /\ granted = FALSE /\ members = <<Marker>>
    /\ hint = TRUE /\ state = "idle" /\ result = "none"
    /\ primaryOnly \in BOOLEAN

Issue ==
    /\ ~granted
    /\ granted' = TRUE
    /\ members' \in IF primaryOnly THEN {members}
                  ELSE {<<>>, <<Coupon>>, <<Marker, Coupon>>, <<Coupon, Marker>>}
    /\ UNCHANGED <<hint, state, result>>
Evict ==
    /\ members # <<>>
    /\ members' = <<>>
    /\ UNCHANGED <<granted, hint, state, result>>
DropHint ==
    /\ hint /\ hint' = FALSE
    /\ UNCHANGED <<granted, members, state, result>>
Begin ==
    /\ state = "idle"
    /\ state' = IF hint /\ ~primaryOnly THEN "check" ELSE "normal"
    /\ UNCHANGED <<granted, members, hint, result>>
Probe ==
    /\ state = "check"
    /\ LET firstTwo == SubSeq(members, 1, IF Len(members) >= 2 THEN 2 ELSE Len(members))
       IN IF firstTwo = <<Marker>>
          THEN /\ state' = "done" /\ result' = "empty" /\ UNCHANGED hint
          ELSE /\ state' = "normal" /\ hint' = FALSE /\ UNCHANGED result
    /\ UNCHANGED <<granted, members>>
RedisUnavailable ==
    /\ state = "check"
    /\ state' = "normal"
    /\ UNCHANGED <<granted, members, hint, result>>
ReadCurrent ==
    /\ state = "normal"
    /\ state' = "done" /\ result' = IF granted THEN "coupon" ELSE "empty"
    /\ UNCHANGED <<granted, members, hint>>
Reset ==
    /\ state = "done"
    /\ state' = "idle" /\ result' = "none"
    /\ hint' = (result = "empty")
    /\ UNCHANGED <<granted, members>>
Next == /\ (Issue \/ Evict \/ DropHint \/ Begin \/ Probe \/ RedisUnavailable \/ ReadCurrent \/ Reset)
        /\ UNCHANGED primaryOnly
Spec == Init /\ [][Next]_vars
NoHiddenGrant == [][result = "none" /\ result' = "empty" => ~granted]_vars
OnlyVerifiedEmpty == [][state = "check" /\ state' = "done" => members = <<Marker>>]_vars
PrimaryReadsBypassEmpty == primaryOnly => state # "check"
====
