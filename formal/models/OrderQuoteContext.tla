---- MODULE OrderQuoteContext ----
EXTENDS Naturals
VARIABLES evidence, format, session, state, wallet, price, source, shown, bound, paid, phase
vars == <<evidence, format, session, state, wallet, price, source, shown, bound, paid, phase>>
Init ==
    /\ evidence \in {"verified", "wrongOrder", "wrongUser", "invalid", "expired", "absent"}
    /\ format \in {"jwt", "compact"}
    /\ session \in {"owner", "other"}
    /\ state \in {"open", "closed"}
    /\ wallet \in {"available", "used"}
    /\ price = 1 /\ source = "none" /\ shown = 0 /\ bound = 0 /\ paid = 0 /\ phase = "quote"
ResultContext(status, present, released) ==
    IF status = "open" /\ present /\ ~released THEN evidence ELSE "absent"
ResultScope ==
    \A status \in {"open", "paid", "closed", "debited"}, present \in BOOLEAN, released \in BOOLEAN :
        /\ (status # "open" \/ ~present \/ released) => ResultContext(status, present, released) = "absent"
        /\ (status = "open" /\ present /\ ~released) => ResultContext(status, present, released) = evidence
FormatNeutrality ==
    /\ format \in {"jwt", "compact"}
    /\ (source = "snapshot" => evidence = "verified" /\ session = "owner")
Quote ==
    /\ phase = "quote"
    /\ source' = IF evidence = "verified" /\ session = "owner" THEN "snapshot" ELSE "lookup"
    /\ shown' = IF session = "owner" /\ wallet = "available"
                THEN (IF source' = "snapshot" THEN 1 ELSE price) ELSE 0
    /\ phase' = IF shown' = 0 THEN "done" ELSE "bind"
    /\ UNCHANGED <<evidence, format, session, state, wallet, price, bound, paid>>
Reprice ==
    /\ phase \in {"quote", "bind"} /\ price = 1 /\ price' = 2
    /\ UNCHANGED <<evidence, format, session, state, wallet, source, shown, bound, paid, phase>>
Close ==
    /\ phase # "done" /\ state = "open" /\ state' = "closed"
    /\ UNCHANGED <<evidence, format, session, wallet, price, source, shown, bound, paid, phase>>
UseElsewhere ==
    /\ phase \in {"quote", "bind"} /\ wallet = "available" /\ wallet' = "used"
    /\ UNCHANGED <<evidence, format, session, state, price, source, shown, bound, paid, phase>>
Bind ==
    /\ phase = "bind"
    /\ bound' = IF session = "owner" /\ state = "open" /\ wallet = "available" THEN price ELSE 0
    /\ wallet' = IF bound' > 0 THEN "locked" ELSE wallet
    /\ phase' = IF bound' = 0 THEN "done" ELSE "confirm"
    /\ UNCHANGED <<evidence, format, session, state, price, source, shown, paid>>
Confirm ==
    /\ phase = "confirm"
    /\ paid' = IF session = "owner" /\ state = "open" /\ wallet = "locked"
                   /\ shown = bound /\ bound = price THEN bound ELSE 0
    /\ phase' = "done"
    /\ UNCHANGED <<evidence, format, session, state, wallet, price, source, shown, bound>>
Decide == Quote \/ Bind \/ Confirm
Next == Decide \/ Reprice \/ Close \/ UseElsewhere \/ (phase = "done" /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Decide)
PrivateQuote == session # "owner" => shown = 0 /\ bound = 0 /\ paid = 0
VerifiedSource == source = "snapshot" => evidence = "verified" /\ session = "owner"
Fallback == phase # "quote" /\ evidence # "verified" => source = "lookup"
NoQuoteMutation == [][Quote => UNCHANGED <<state, wallet, bound, paid>>]_vars
CurrentBinding == [][bound' > bound => wallet = "available" /\ state = "open" /\ bound' = price]_vars
ConfirmedPrice == paid > 0 => paid = shown /\ paid = bound /\ paid = price /\ state = "open" /\ wallet = "locked"
Done == <>(phase = "done")
====
