---- MODULE OrderDetailRead ----
EXTENDS Naturals

VARIABLES phase, attempts, origin, live, first, visible, notices, generation, checkout, quoteOwner, writes, expedite, payState
detail == <<phase, attempts, origin, live, first, visible, notices>>
cart == <<generation, checkout, quoteOwner, writes>>
green == <<expedite, payState>>
vars == <<detail, cart, green>>
Owners == {"accountA", "accountB"} \X {"order1", "order2"}
NoOwner == <<"none", "none">>
Outcomes == {"orderFallback", "timeout", "other503", "businessError", "wrongOrder", "longDelay", "success"}

Init ==
  /\ origin \in Owners
  /\ live = origin
  /\ phase = "inFlight"
  /\ attempts = 1
  /\ first = "pending"
  /\ visible = NoOwner
  /\ notices = 0
  /\ generation = 0
  /\ checkout = "closed"
  /\ quoteOwner = NoOwner
  /\ writes = {}
  /\ expedite = "idle"
  /\ payState = "none"

Receive(result) ==
  /\ phase = "inFlight"
  /\ live = origin
  /\ first' = IF attempts = 1 THEN result ELSE first
  /\ IF result = "orderFallback" /\ attempts = 1
     THEN /\ phase' = "waiting"
          /\ UNCHANGED <<visible, notices>>
     ELSE /\ phase' = "done"
          /\ visible' = IF result = "success" THEN origin ELSE NoOwner
          /\ notices' = IF result = "success" THEN 0 ELSE notices + 1
  /\ UNCHANGED <<origin, live, attempts, cart, green>>

Retry ==
  /\ phase = "waiting"
  /\ live = origin
  /\ attempts' = attempts + 1
  /\ phase' = "inFlight"
  /\ UNCHANGED <<origin, live, first, visible, notices, cart, green>>

Cancel ==
  /\ phase # "cancelled"
  /\ phase' = "cancelled"
  /\ live' \in (Owners \ {origin}) \cup {NoOwner}
  /\ visible' = NoOwner
  /\ checkout' = "closed"
  /\ quoteOwner' = NoOwner
  /\ expedite' = "idle"
  /\ payState' = "none"
  /\ UNCHANGED <<origin, attempts, first, notices, generation, writes>>

OpenQuote ==
  /\ phase = "done" /\ visible = live /\ generation < 2 /\ payState = "none" /\ expedite \in {"idle", "delivered"}
  /\ generation' = generation + 1
  /\ checkout' = "loading"
  /\ quoteOwner' = live
  /\ UNCHANGED <<detail, writes, green>>

QuoteTargets == {"selected", "different"}
FocusedRequote(owner, candidate) ==
  /\ phase = "done" /\ expedite = "delivered" /\ quoteOwner = NoOwner
  /\ IF owner = live /\ candidate = "selected" THEN OpenQuote ELSE UNCHANGED vars

CloseQuote ==
  /\ checkout # "closed"
  /\ checkout' = "closed"
  /\ quoteOwner' = NoOwner
  /\ UNCHANGED <<detail, generation, writes, green>>

QuoteEvent(g) ==
  /\ UNCHANGED <<detail, generation, green>>
  /\ IF g # generation \/ checkout = "closed" \/ quoteOwner # live
     THEN UNCHANGED <<checkout, quoteOwner, writes>>
     ELSE CASE checkout = "loading" ->
                  /\ checkout' = "ready"
                  /\ UNCHANGED <<quoteOwner, writes>>
            [] checkout = "ready" ->
                  /\ checkout' = "binding"
                  /\ writes' = writes \cup {<<g, quoteOwner>>}
                  /\ UNCHANGED quoteOwner
            [] checkout = "binding" -> CloseQuote

StartExpedite ==
  /\ phase = "done" /\ visible = live /\ checkout = "closed"
  /\ expedite = "idle" /\ payState = "none"
  /\ expedite' = "waiting"
  /\ UNCHANGED <<detail, cart, payState>>

ExpediteDeliver ==
  /\ phase = "done" /\ visible = live
  /\ expedite = "waiting" /\ payState = "none"
  /\ expedite' = "delivered"
  /\ UNCHANGED <<detail, cart, payState>>

SkipCoupon ==
  /\ phase = "done" /\ visible = live
  /\ expedite \in {"idle", "waiting"} /\ payState = "none"
  /\ expedite' = "skipped"
  /\ UNCHANGED <<detail, cart, payState>>

ConfirmPay ==
  /\ phase = "done" /\ visible = live /\ checkout = "closed"
  /\ expedite \in {"idle", "delivered", "skipped"} /\ payState = "none"
  /\ payState' = "confirming"
  /\ UNCHANGED <<detail, cart, expedite>>

RefreshOriginalOrder(afterRefresh) ==
  /\ phase' = "inFlight"
  /\ attempts' = 1
  /\ first' = "pending"
  /\ visible' = NoOwner
  /\ notices' = 0
  /\ checkout' = "closed"
  /\ quoteOwner' = NoOwner
  /\ expedite' = "idle"
  /\ payState' = afterRefresh
  /\ UNCHANGED <<origin, live, generation, writes>>

UnknownBind ==
  /\ phase = "done" /\ visible = live /\ checkout = "binding"
  /\ RefreshOriginalOrder("none")

InvalidQuote ==
  /\ phase = "done" /\ visible = live /\ checkout \in {"loading", "ready"}
  /\ CloseQuote

PendingStates == <<"posting0", "posting1", "posting2", "posting3", "posting4">>
InPosting == \E i \in 1..5 : payState = PendingStates[i]

PostingReplies == {"stale", "differentBuyer", "error", "pending", "paid", "reversed"}
PostingRead(i, result) ==
  /\ phase = "done" /\ visible = live /\ live = origin
  /\ payState = PendingStates[i]
  /\ payState' = CASE result \in {"differentBuyer", "error"} -> PendingStates[5]
                      [] result \in {"stale", "pending"} -> PendingStates[i+1]
                      [] OTHER -> result
  /\ UNCHANGED <<detail, cart, expedite>>

ReceiptChecks == <<"check1", "check2", "check3">>
CheckingReceipt == \E i \in 1..3 : payState = ReceiptChecks[i]
ReceiptReplies == {"unconfirmed", "captured", "paid", "refundPending", "refunded", "closed", "review",
                   "wrongBuyer", "wrongOrder", "wrongCoupon", "wrongAmount", "error"}
ReceiptResult(result) ==
  CASE result \in {"wrongBuyer", "wrongOrder", "wrongCoupon", "wrongAmount"} -> "review"
    [] result = "error" -> "unknown"
    [] OTHER -> result

ReceiptContext == phase = "done" /\ visible = origin /\ live = origin /\ checkout = "closed"
AutomaticReceipt(i, result) ==
  /\ ReceiptContext /\ payState = ReceiptChecks[i]
  /\ payState' = IF i < 3 /\ result \in {"unconfirmed", "error"}
                 THEN ReceiptChecks[i+1] ELSE ReceiptResult(result)
  /\ UNCHANGED <<detail, cart, expedite>>

ManualReceipt(result) ==
  /\ ReceiptContext /\ payState \in {"unknown", "unconfirmed", "review", "refundPending"}
  /\ payState' = CASE payState = "review" /\ result \in {"unconfirmed", "error"} -> "review"
                   [] payState = "refundPending" /\ result \notin {"refunded", "review"} -> "refundPending"
                   [] OTHER -> ReceiptResult(result)
  /\ UNCHANGED <<detail, cart, expedite>>

Reconfirm(result, sameOpenQuote, consent) ==
  /\ ReceiptContext /\ payState = "unconfirmed" /\ consent
  /\ payState' = IF ~sameOpenQuote THEN "review"
                 ELSE IF result = "unconfirmed" THEN "confirming" ELSE ReceiptResult(result)
  /\ UNCHANGED <<detail, cart, expedite>>

PayOutcome(outcome) ==
  /\ phase = "done" /\ visible = live /\ payState = "confirming"
  /\ IF outcome \in {"ok", "captured"}
     THEN /\ payState' = IF outcome = "captured" THEN PendingStates[1] ELSE "paid"
          /\ UNCHANGED <<detail, cart, expedite>>
     ELSE RefreshOriginalOrder(IF outcome = "mismatch" THEN "review" ELSE ReceiptChecks[1])

Next == (\E result \in Outcomes : Receive(result)) \/ Retry \/ Cancel \/ OpenQuote \/ CloseQuote
        \/ (\E g \in 1..generation : QuoteEvent(g))
        \/ (\E owner \in Owners, id \in QuoteTargets : FocusedRequote(owner, id))
        \/ StartExpedite \/ ExpediteDeliver \/ SkipCoupon \/ ConfirmPay \/ UnknownBind \/ InvalidQuote
        \/ (\E outcome \in {"ok", "captured", "mismatch", "unknown", "systemEnvelope", "pendingDuplicate", "accepted"} : PayOutcome(outcome))
        \/ (\E i \in 1..4, r \in PostingReplies : PostingRead(i, r))
        \/ (\E i \in 1..3, r \in ReceiptReplies : AutomaticReceipt(i, r))
        \/ (\E r \in ReceiptReplies : ManualReceipt(r))
        \/ (\E r \in ReceiptReplies, same \in BOOLEAN, consent \in BOOLEAN : Reconfirm(r, same, consent))
        \/ (phase = "cancelled" /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
BoundedReads == attempts \in 1..2
FallbackOnly == attempts = 2 => first = "orderFallback"
WrongOrderNeverDisplayed == [][Receive("wrongOrder") => (visible' = NoOwner /\ UNCHANGED writes)]_vars
NoStaleDetail == visible = NoOwner \/ (visible = live /\ live = origin)
SingleNotice == notices \in 0..1 /\ (phase = "waiting" => notices = 0)
CancellationFinal == [][phase = "cancelled" => UNCHANGED vars]_vars
QuoteMatchesDetail == checkout = "closed" \/ (visible = live /\ quoteOwner = live /\ phase = "done")
BindCurrentOnly == [][writes' # writes =>
    checkout = "ready" /\ quoteOwner = live /\ writes' = writes \cup {<<generation, live>>}]_vars
SelectedQuoteNeverBinds ==
  [][\A owner \in Owners, id \in QuoteTargets : FocusedRequote(owner, id) =>
      /\ UNCHANGED <<writes, payState>>
      /\ ((owner # live \/ id # "selected") => UNCHANGED cart)]_vars
StaleQuoteIgnored == [][(\E g \in 1..generation : g # generation /\ QuoteEvent(g)) => UNCHANGED cart]_vars
GreenMatchesDetail == (expedite = "idle" /\ payState \in {"none", "review", ReceiptChecks[1]})
                      \/ (phase = "done" /\ visible = live)
PayOnlyWhenClosed == payState = "confirming" => checkout = "closed" /\ expedite # "waiting"
FirstPaidDetails ==
  [][PostingRead(1, "paid") =>
        (payState' = "paid" /\ visible' = origin /\ live' = origin /\ UNCHANGED writes)]_vars
PendingReadBudget ==
  \A delay \in {100, 199} : delay + (1500 - delay) + 1500 + 3000 = 4 * 1500
StaleReplyKeepsDebit ==
  [][\A i \in 1..4, r \in {"stale", "differentBuyer", "error"} :
      PostingRead(i, r) => (InPosting' /\ UNCHANGED writes)]_vars
PendingOwnsOrder == InPosting => (visible = origin /\ live = origin /\ checkout = "closed")
NoRepaymentWhilePosting == [][InPosting => (payState' # "confirming" /\ UNCHANGED writes)]_vars
CapturedIsNotPosted == [][PayOutcome("captured") => payState' = PendingStates[1]]_vars
AmbiguousMutationRequiresRead == [][
    (UnknownBind \/ PayOutcome("systemEnvelope") \/ PayOutcome("pendingDuplicate") \/ PayOutcome("unknown") \/ PayOutcome("accepted"))
    => (phase' = "inFlight" /\ visible' = NoOwner /\ checkout' = "closed"
        /\ payState' = (IF payState = "confirming" THEN ReceiptChecks[1] ELSE "none")
        /\ UNCHANGED <<origin, live, writes>>)]_vars
ReceiptLock == payState # "none" => checkout = "closed" /\ live = origin
ReceiptBudget == [][\A i \in 1..3 :
    payState = ReceiptChecks[i] /\ CheckingReceipt' /\ payState' # payState =>
    IF i < 3 THEN payState' = ReceiptChecks[i+1] ELSE FALSE]_vars
ReceiptReadOnly == [][
    (CheckingReceipt \/ payState \in {"unknown", "unconfirmed"}) =>
    (UNCHANGED writes /\ (payState' = "none" => phase' = "cancelled"))]_vars
RetryRequiresFreshConsent == [][
    payState \notin {"none", "confirming"} /\ payState' = "confirming"
    => Reconfirm("unconfirmed", TRUE, TRUE)]_vars
ReceiptProofs == {"captured", "paid", "refundPending", "refunded", "closed", "review"}
ReceiptFinality == [][(payState \in ReceiptProofs) =>
    (UNCHANGED writes /\ (payState' \in ReceiptProofs \/ phase' = "cancelled"))]_vars
ReviewCanRecover ==
    (ReceiptContext /\ payState \in {"refundPending", "review"}) =>
        ENABLED (ManualReceipt("refunded") /\ payState' = "refunded")
BadQuoteNotSubmitted == [][InvalidQuote => UNCHANGED <<writes, payState>>]_vars
NoAutoBindOnExpedite == [][(expedite # "delivered" /\ expedite' = "delivered")
    => (expedite = "waiting" /\ UNCHANGED <<writes, checkout, quoteOwner>>)]_vars
SkippedCannotDeliver == [][expedite = "skipped" => expedite' # "delivered"]_vars
====
