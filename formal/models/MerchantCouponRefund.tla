---- MODULE MerchantCouponRefund ----
EXTENDS Naturals

Orders == {1, 2}
Positions == 1..3
VARIABLES issuer, ledger, wallet, bound, scenario, dbUp, dlqUp,
          accepted, offset, handled, isolated, replay, redelivered
vars == <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp,
          accepted, offset, handled, isolated, replay, redelivered>>

First == IF issuer = 2 THEN 2 ELSE 1
Second == 3 - First
Kind == scenario.second.kind
NoCouponCases == {"no_coupon", "no_coupon_cancelled"}
MissingCases == {"missing_settlement", "cancelled_settlement"}
ContractCases == NoCouponCases \cup MissingCases \cup {"orphaned_wallet", "unexpected_active", "wrong_coupon"}
SecondCase(kind, binding, initialLedger, prerequisite) ==
    [kind |-> kind, binding |-> binding, initialLedger |-> initialLedger, prerequisite |-> prerequisite]
SecondCases ==
    {SecondCase("malformed", "bound", "new", "invalid"),
     SecondCase("conflict", "bound", "new", "active"),
     SecondCase("verified_malformed", "bound", "new", "active"),
     SecondCase("missing_settlement", "bound", "new", "empty"),
     SecondCase("cancelled_settlement", "bound", "cancelled", "empty"),
     SecondCase("unexpected_active", "none", "new", "active"),
     SecondCase("wrong_coupon", "bound", "new", "active")}
    \cup {SecondCase("no_coupon", b, "new", "empty") : b \in {"none", "omitted"}}
    \cup {SecondCase("no_coupon_cancelled", b, "cancelled", "empty") : b \in {"none", "omitted"}}
    \cup {SecondCase("orphaned_wallet", b, "new", "orphan") : b \in {"none", "omitted"}}
Active(o) == ledger[o] \in {"locked", "settled", "refunded"}
OrphanedWallet == ledger[Second] = "new" /\ bound = Second /\ wallet = "used"
SupportedEncodings == {"kafka_number", "application_decimal"}
EncodingAt(i) == CASE i = 1 -> scenario.firstEncoding
                     [] i = 2 /\ Kind \in {"malformed", "verified_malformed"} -> "invalid"
                     [] OTHER -> scenario.lastEncoding
NeedsRepair == Kind \in {"conflict", "verified_malformed"}
OrderAt(i) == CASE i = 1 -> First
                 [] i = 2 /\ (NeedsRepair \/ Kind \in ContractCases) -> Second
                 [] i = 3 /\ Kind = "malformed" /\ issuer = 0 -> Second
                 [] i = 3 -> First
                 [] OTHER -> 0
LedgerAt(i) == IF OrderAt(i) = 0 THEN "malformed" ELSE ledger[OrderAt(i)]
CouponBoundAt(i) == IF i = 2 THEN scenario.second.binding ELSE scenario.binding
CouponIdAt(i) == CASE CouponBoundAt(i) # "bound" -> 0
                      [] i = 2 /\ Kind = "wrong_coupon" -> First
                      [] OTHER -> OrderAt(i)
CleanNoCoupon(i) == /\ CouponBoundAt(i) \in {"none", "omitted"}
                    /\ ~Active(OrderAt(i)) /\ bound # OrderAt(i)
BindingConflict(i) ==
    CASE CouponBoundAt(i) = "bound" -> ~Active(OrderAt(i)) \/ CouponIdAt(i) # OrderAt(i)
      [] CouponBoundAt(i) = "none" -> ~CleanNoCoupon(i)
      [] OTHER -> ~Active(OrderAt(i)) /\ bound = OrderAt(i)
ContractConflict(i) == i = 2 /\ Kind \in ContractCases /\ BindingConflict(i)

Init ==
    /\ issuer \in {0, 1, 2}
    /\ scenario \in [second : IF issuer = 0 THEN SecondCases ELSE {SecondCase("malformed", "bound", "new", "invalid")},
                     firstEncoding : SupportedEncodings, lastEncoding : SupportedEncodings,
                     binding : {"bound", "omitted"}]
    /\ ledger = [o \in Orders |-> IF o = Second THEN scenario.second.initialLedger ELSE "new"]
    /\ wallet = "available" /\ bound = 0
    /\ dbUp \in BOOLEAN /\ dlqUp \in BOOLEAN
    /\ accepted = 0 /\ offset = 0 /\ handled = FALSE
    /\ isolated = {} /\ replay = "none" /\ redelivered = {}

Lock(o) ==
    /\ wallet = "available" /\ ledger[o] = "new"
    /\ issuer \in {0, o}
    /\ o = First \/ (ledger[First] = "refunded" /\ scenario.second.prerequisite \in {"active", "invalid"})
    /\ ledger' = [ledger EXCEPT ![o] = "locked"]
    /\ wallet' = "locked" /\ bound' = o
    /\ UNCHANGED <<issuer, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, replay, redelivered>>

DeliverPaid(o) ==
    /\ ledger[o] = "locked" /\ bound = o
    /\ ledger' = [ledger EXCEPT ![o] = "settled"]
    /\ wallet' = "used"
    /\ UNCHANGED <<issuer, bound, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, replay, redelivered>>

ExposeOrphan ==
    /\ scenario.second.prerequisite = "orphan"
    /\ ledger[First] = "refunded" /\ wallet = "available"
    /\ wallet' = "used" /\ bound' = Second
    /\ UNCHANGED <<issuer, ledger, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, replay, redelivered>>

BrokerAck(i) ==
    /\ i = accepted + 1
    /\ IF i = 2
       THEN CASE scenario.second.prerequisite = "empty" -> TRUE
              [] scenario.second.prerequisite = "orphan" -> OrphanedWallet
              [] OTHER -> LedgerAt(i) # "new"
       ELSE LedgerAt(i) # "new"
    /\ accepted' = i
    /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp, offset, handled, isolated, replay, redelivered>>

Refund(o) ==
    IF ledger[o] = "refunded"
    THEN UNCHANGED <<ledger, wallet, bound>>
    ELSE /\ ledger[o] \in {"locked", "settled"} /\ bound = o
         /\ ledger' = [ledger EXCEPT ![o] = "refunded"]
         /\ wallet' = "available" /\ bound' = 0

ApplySource ==
    /\ offset < accepted /\ ~handled /\ dbUp
    /\ EncodingAt(offset + 1) \in SupportedEncodings
    /\ offset + 1 # 2 \/ Kind \in ContractCases
    /\ ~BindingConflict(offset + 1)
    /\ IF CleanNoCoupon(offset + 1)
       THEN UNCHANGED <<ledger, wallet, bound>>
       ELSE Refund(OrderAt(offset + 1))
    /\ handled' = TRUE
    /\ UNCHANGED <<issuer, scenario, dbUp, dlqUp, accepted, offset, isolated, replay, redelivered>>

AckIsolation ==
    /\ offset = 1 /\ offset < accepted /\ ~handled /\ dlqUp
    /\ (EncodingAt(2) = "invalid" \/ (dbUp /\ (Kind = "conflict" \/ ContractConflict(2))))
    /\ isolated' = isolated \cup {2}
    /\ handled' = TRUE
    /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp, accepted, offset, replay, redelivered>>

LoseAssignment ==
    /\ handled /\ (offset + 1) \notin redelivered
    /\ handled' = FALSE /\ redelivered' = redelivered \cup {offset + 1}
    /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp, accepted, offset, isolated, replay>>

CommitOffset ==
    /\ handled /\ offset < accepted
    /\ offset' = offset + 1 /\ handled' = FALSE
    /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp, accepted, isolated, replay, redelivered>>

VerifyLedgerIdentity ==
    /\ NeedsRepair /\ 2 \in isolated /\ offset = 3 /\ replay = "none"
    /\ replay' = "verified"
    /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, redelivered>>

QueueReplay ==
    /\ replay = "verified"
    /\ replay' = "queued"
    /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, redelivered>>

ApplyReplay ==
    /\ replay = "queued" /\ dbUp
    /\ Refund(OrderAt(2))
    /\ replay' = "applied"
    /\ UNCHANGED <<issuer, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, redelivered>>

RecoverDb == /\ ~dbUp /\ dbUp' = TRUE
             /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dlqUp, accepted, offset, handled, isolated, replay, redelivered>>
RecoverDlq == /\ ~dlqUp /\ dlqUp' = TRUE
              /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, accepted, offset, handled, isolated, replay, redelivered>>

Next == \/ \E o \in Orders : Lock(o) \/ DeliverPaid(o)
        \/ ExposeOrphan
        \/ \E i \in Positions : BrokerAck(i)
        \/ ApplySource \/ AckIsolation \/ LoseAssignment \/ CommitOffset
        \/ VerifyLedgerIdentity \/ QueueReplay \/ ApplyReplay \/ RecoverDb \/ RecoverDlq

FairFlow == /\ WF_vars(RecoverDb) /\ WF_vars(RecoverDlq)
            /\ WF_vars(Lock(1)) /\ WF_vars(Lock(2))
            /\ WF_vars(ExposeOrphan)
            /\ \A i \in Positions : WF_vars(BrokerAck(i))
            /\ WF_vars(ApplySource) /\ WF_vars(AckIsolation) /\ WF_vars(CommitOffset)
            /\ WF_vars(VerifyLedgerIdentity) /\ WF_vars(QueueReplay) /\ WF_vars(ApplyReplay)

Spec == Init /\ [][Next]_vars /\ FairFlow
RightIssuer == \A o \in Orders : ledger[o] # "new" => issuer \in {0, o}
WalletMatches == /\ (bound = 0) <=> (wallet = "available")
                 /\ \A o \in Orders :
                        /\ (ledger[o] = "locked") <=> (bound = o /\ wallet = "locked")
                        /\ (ledger[o] = "settled" \/ (o = Second /\ OrphanedWallet))
                            <=> (bound = o /\ wallet = "used")
OffsetEvidence == \A i \in 1..offset :
                    i \in isolated \/ LedgerAt(i) = "refunded" \/ (i = 2 /\ Kind \in NoCouponCases /\ CleanNoCoupon(i))
ReplayEvidence == replay # "none" => /\ 2 \in isolated /\ offset = 3 /\ NeedsRepair
CompatibleEncodingsNotIsolated == \A i \in isolated : EncodingAt(i) = "invalid" \/ (i = 2 /\ Kind = "conflict") \/ ContractConflict(i)
RefundFinal == \A o \in Orders : [](ledger[o] = "refunded" => [](ledger[o] = "refunded"))
AcceptedRefundReturns == \A i \in Positions :
    (accepted >= i /\ OrderAt(i) \in Orders /\ (i # 2 \/ Kind \notin ContractCases)) ~> (LedgerAt(i) = "refunded")
ContractConflictsHaveDlqEvidence == (offset >= 2 /\ ContractConflict(2)) => 2 \in isolated
NoCouponCommitsCleanly == (Kind \in NoCouponCases) => <>(offset = 3 /\ 2 \notin isolated)
ContractConflictsIsolate == (Kind \in MissingCases \cup {"unexpected_active", "wrong_coupon"}) =>
    <>(offset = 3 /\ 2 \in isolated)
OrphanedWalletIsolates == \A binding \in {"none", "omitted"} :
    (Kind = "orphaned_wallet" /\ CouponBoundAt(2) = binding) =>
        <>(OrphanedWallet /\ offset = 3 /\ 2 \in isolated)
MalformedFlowCompletes == (Kind = "malformed") => <>(offset = 3 /\ 2 \in isolated)
ConflictWaitsForRepair == (Kind = "conflict") => <>(offset = 3 /\ 2 \in isolated /\ replay = "none")
ConflictFlowCompletes == (Kind = "conflict") => <>(offset = 3 /\ replay = "applied" /\ ledger[Second] = "refunded")
CorruptRefundFlowCompletes == (Kind = "verified_malformed") =>
    <>(2 \in isolated /\ replay = "applied" /\ ledger[Second] = "refunded")
====
