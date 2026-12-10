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
Kind == scenario.kind
SupportedEncodings == {"kafka_number", "application_decimal"}
EncodingAt(i) == CASE i = 1 -> scenario.firstEncoding
                     [] i = 2 /\ Kind # "conflict" -> "invalid"
                     [] OTHER -> scenario.lastEncoding
NeedsRepair == Kind \in {"conflict", "verified_malformed"}
OrderAt(i) == CASE i = 1 -> First
                 [] i = 2 /\ NeedsRepair -> Second
                 [] i = 3 /\ Kind = "malformed" /\ issuer = 0 -> Second
                 [] i = 3 -> First
                 [] OTHER -> 0
LedgerAt(i) == IF OrderAt(i) = 0 THEN "malformed" ELSE ledger[OrderAt(i)]

Init ==
    /\ issuer \in {0, 1, 2}
    /\ ledger = [o \in Orders |-> "new"]
    /\ wallet = "available" /\ bound = 0
    /\ scenario \in [kind : IF issuer = 0 THEN {"malformed", "conflict", "verified_malformed"} ELSE {"malformed"},
                     firstEncoding : SupportedEncodings, lastEncoding : SupportedEncodings]
    /\ dbUp \in BOOLEAN /\ dlqUp \in BOOLEAN
    /\ accepted = 0 /\ offset = 0 /\ handled = FALSE
    /\ isolated = {} /\ replay = "none" /\ redelivered = {}

Lock(o) ==
    /\ wallet = "available" /\ ledger[o] = "new"
    /\ issuer \in {0, o}
    /\ o = First \/ ledger[First] = "refunded"
    /\ ledger' = [ledger EXCEPT ![o] = "locked"]
    /\ wallet' = "locked" /\ bound' = o
    /\ UNCHANGED <<issuer, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, replay, redelivered>>

DeliverPaid(o) ==
    /\ ledger[o] = "locked" /\ bound = o
    /\ ledger' = [ledger EXCEPT ![o] = "settled"]
    /\ wallet' = "used"
    /\ UNCHANGED <<issuer, bound, scenario, dbUp, dlqUp, accepted, offset, handled, isolated, replay, redelivered>>

BrokerAck(i) ==
    /\ i = accepted + 1
    /\ LedgerAt(i) # "new"
    /\ accepted' = i
    /\ UNCHANGED <<issuer, ledger, wallet, bound, scenario, dbUp, dlqUp, offset, handled, isolated, replay, redelivered>>

Refund(o) ==
    IF ledger[o] = "refunded"
    THEN UNCHANGED <<ledger, wallet, bound>>
    ELSE /\ ledger[o] \in {"locked", "settled"} /\ bound = o
         /\ ledger' = [ledger EXCEPT ![o] = "refunded"]
         /\ wallet' = "available" /\ bound' = 0

ApplySource ==
    /\ offset < accepted /\ ~handled /\ offset + 1 # 2 /\ dbUp
    /\ EncodingAt(offset + 1) \in SupportedEncodings
    /\ Refund(OrderAt(offset + 1))
    /\ handled' = TRUE
    /\ UNCHANGED <<issuer, scenario, dbUp, dlqUp, accepted, offset, isolated, replay, redelivered>>

AckIsolation ==
    /\ offset = 1 /\ offset < accepted /\ ~handled /\ dlqUp
    /\ (EncodingAt(2) = "invalid" \/ Kind = "conflict")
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
        \/ \E i \in Positions : BrokerAck(i)
        \/ ApplySource \/ AckIsolation \/ LoseAssignment \/ CommitOffset
        \/ VerifyLedgerIdentity \/ QueueReplay \/ ApplyReplay \/ RecoverDb \/ RecoverDlq

FairFlow == /\ WF_vars(RecoverDb) /\ WF_vars(RecoverDlq)
            /\ WF_vars(Lock(1)) /\ WF_vars(Lock(2))
            /\ \A i \in Positions : WF_vars(BrokerAck(i))
            /\ WF_vars(ApplySource) /\ WF_vars(AckIsolation) /\ WF_vars(CommitOffset)
            /\ WF_vars(VerifyLedgerIdentity) /\ WF_vars(QueueReplay) /\ WF_vars(ApplyReplay)

Spec == Init /\ [][Next]_vars /\ FairFlow
RightIssuer == \A o \in Orders : ledger[o] # "new" => issuer \in {0, o}
WalletMatches == /\ (bound = 0) <=> (wallet = "available")
                 /\ \A o \in Orders :
                        /\ (ledger[o] = "locked") <=> (bound = o /\ wallet = "locked")
                        /\ (ledger[o] = "settled") <=> (bound = o /\ wallet = "used")
OffsetEvidence == \A i \in 1..offset :
                    i \in isolated \/ LedgerAt(i) = "refunded"
ReplayEvidence == replay # "none" => /\ 2 \in isolated /\ offset = 3 /\ NeedsRepair
CompatibleEncodingsNotIsolated == \A i \in isolated : EncodingAt(i) = "invalid" \/ (i = 2 /\ Kind = "conflict")
RefundFinal == \A o \in Orders : [](ledger[o] = "refunded" => [](ledger[o] = "refunded"))
AcceptedRefundReturns == \A i \in Positions :
    (accepted >= i /\ OrderAt(i) \in Orders) ~> (LedgerAt(i) = "refunded")
MalformedFlowCompletes == (Kind = "malformed") => <>(offset = 3 /\ 2 \in isolated)
ConflictWaitsForRepair == (Kind = "conflict") => <>(offset = 3 /\ 2 \in isolated /\ replay = "none")
ConflictFlowCompletes == (Kind = "conflict") => <>(offset = 3 /\ replay = "applied" /\ ledger[Second] = "refunded")
CorruptRefundFlowCompletes == (Kind = "verified_malformed") =>
    <>(2 \in isolated /\ replay = "applied" /\ ledger[Second] = "refunded")
====
