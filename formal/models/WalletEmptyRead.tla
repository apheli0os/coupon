---- MODULE WalletEmptyRead ----
EXTENDS Naturals, Sequences

VARIABLES granted, members, hint, state, result, primaryOnly, omitEvict, omitted
vars == <<granted, members, hint, state, result, primaryOnly, omitEvict, omitted>>
Marker == 1
Coupon == 2
Init ==
    /\ granted = FALSE /\ members = <<Marker>>
    /\ primaryOnly \in BOOLEAN
    /\ omitEvict \in IF primaryOnly THEN BOOLEAN ELSE {FALSE}
    /\ hint = ~primaryOnly
    /\ state = "idle" /\ result = "none"
    /\ omitted = FALSE

Issue ==
    /\ ~granted
    /\ granted' = TRUE
    /\ members' \in IF primaryOnly THEN {members}
                  ELSE {<<>>, <<Coupon>>, <<Marker, Coupon>>, <<Coupon, Marker>>}
    /\ UNCHANGED <<hint, state, result, omitted>>
Consume ==
    /\ granted
    /\ granted' = FALSE
    /\ hint' = FALSE
    /\ IF omitEvict
       THEN /\ UNCHANGED members
            /\ omitted' = TRUE
       ELSE /\ members' = <<>>
            /\ UNCHANGED omitted
    /\ UNCHANGED <<state, result>>
StrongEvict ==
    /\ members # <<>> \/ hint
    /\ members' = <<>>
    /\ hint' = FALSE
    /\ UNCHANGED <<granted, state, result, omitted>>
Evict ==
    /\ members # <<>>
    /\ hint' = FALSE
    /\ IF omitEvict
       THEN /\ UNCHANGED members
            /\ omitted' = TRUE
       ELSE /\ members' = <<>>
            /\ UNCHANGED omitted
    /\ UNCHANGED <<granted, state, result>>
DropHint ==
    /\ hint /\ hint' = FALSE
    /\ UNCHANGED <<granted, members, state, result, omitted>>
Begin ==
    /\ state = "idle"
    /\ state' = IF hint /\ ~primaryOnly THEN "check" ELSE "normal"
    /\ UNCHANGED <<granted, members, hint, result, omitted>>
Probe ==
    /\ state = "check"
    /\ LET firstTwo == SubSeq(members, 1, IF Len(members) >= 2 THEN 2 ELSE Len(members))
       IN IF firstTwo = <<Marker>>
          THEN /\ state' = "done" /\ result' = "empty" /\ UNCHANGED hint
          ELSE /\ state' = "normal" /\ hint' = FALSE /\ UNCHANGED result
    /\ UNCHANGED <<granted, members, omitted>>
RedisUnavailable ==
    /\ state = "check"
    /\ state' = "normal"
    /\ UNCHANGED <<granted, members, hint, result, omitted>>
ReadCurrent ==
    /\ state = "normal"
    /\ state' = "done" /\ result' = IF granted THEN "coupon" ELSE "empty"
    /\ UNCHANGED <<granted, members, hint, omitted>>
Reset ==
    /\ state = "done"
    /\ state' = "idle" /\ result' = "none"
    /\ hint' = (~primaryOnly /\ result = "empty")
    /\ UNCHANGED <<granted, members, omitted>>
Next == /\ (Issue \/ Consume \/ StrongEvict \/ Evict \/ DropHint \/ Begin \/ Probe \/ RedisUnavailable \/ ReadCurrent \/ Reset)
        /\ UNCHANGED <<primaryOnly, omitEvict>>
Spec == Init /\ [][Next]_vars
NoHiddenGrant == [][result = "none" /\ result' = "empty" => ~granted]_vars
NoStaleCoupon == [][result = "none" /\ result' = "coupon" => granted]_vars
OnlyVerifiedEmpty == [][state = "check" /\ state' = "done" => members = <<Marker>>]_vars
PrimaryReadsBypassEmpty == primaryOnly => state # "check"
PrimaryNeverCachesHint == primaryOnly => ~hint
OmitRequiresPrimary == omitEvict => primaryOnly
OmittedOnlyWhenEnabled == omitted => (primaryOnly /\ omitEvict)
====
