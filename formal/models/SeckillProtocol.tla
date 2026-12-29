---- MODULE SeckillProtocol ----
EXTENDS Naturals, FiniteSets

CONSTANTS TotalStock, MaxOrders, MaxPollRecords

VARIABLES
  stock,          \* Redis stock bucket (0..TotalStock)
  inUsers, buyers,
  tokens,         \* [1..MaxOrders -> "none" | "raw" | "proc" | "cons"] (per-orderId key!)
  rollbackGuard,  \* subset of 1..MaxOrders: seckill:{id}:rollback:{oid}
  orders,         \* [1..MaxOrders -> "none" | "unpaid" | "paid" | "cancelled"]
  restored,       \* [1..MaxOrders -> BOOLEAN]
  pendingSend, brokerReceived, localSoldOut,
  mqOrder, fetched,
  redeliver,      \* subset of 1..MaxOrders: already-committed order redelivered by Kafka
  mqSold,
  mqCancel,       \* subset of 1..MaxOrders: pending in seckill-cancel-topic for SoldConsumer
  soldState,
  soldCount,      \* 0..3: DB seckill_activity.sold_count
  createdOutbox, cancelOutbox, paidOutbox, paidDelivered, requestReceipts,
  nextId          \* 1..MaxOrders+1

protocolVars == <<stock, inUsers, buyers, tokens, rollbackGuard, orders, restored, pendingSend, brokerReceived, localSoldOut,
          mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>
vars == <<protocolVars, fetched, requestReceipts>>

OrderIds == 1..MaxOrders
Users == 1..2
RequestKeys == Users \X OrderIds
ActiveOrders == Cardinality({o \in 1..MaxOrders : orders[o] \in {"unpaid", "paid"}})
ActiveUsers == {buyers[o] : o \in {i \in OrderIds : orders[i] \in {"unpaid", "paid"}}}
HasOpenReservation == \E o \in 1..MaxOrders : tokens[o] \in {"raw", "proc"}
ReservedStock ==
  Cardinality({o \in 1..MaxOrders :
    (orders[o] = "none" /\ tokens[o] \in {"raw", "proc"})
    \/ (orders[o] = "cancelled" /\ o \notin rollbackGuard)})

Init ==
  /\ stock = TotalStock
  /\ inUsers = {}
  /\ buyers = [o \in OrderIds |-> 0]
  /\ tokens = [o \in 1..MaxOrders |-> "none"]
  /\ rollbackGuard = {}
  /\ orders = [o \in 1..MaxOrders |-> "none"]
  /\ restored = [o \in 1..MaxOrders |-> FALSE]
  /\ pendingSend = {}
  /\ brokerReceived = {}
  /\ localSoldOut = FALSE
  /\ mqOrder = {}
  /\ fetched = {}
  /\ redeliver = {}
  /\ mqSold = {}
  /\ mqCancel = {}
  /\ soldState = [o \in 1..MaxOrders |-> "none"]
  /\ createdOutbox = {} /\ cancelOutbox = {} /\ paidOutbox = {} /\ paidDelivered = {}
  /\ soldCount = 0
  /\ nextId = 1
  /\ requestReceipts = [k \in RequestKeys |-> 0]

\* 1. User calls seckill(): seckill.lua deducts stock + SADD users + set per-orderId token
UserBuy(user) ==
  /\ nextId <= MaxOrders
  /\ ~localSoldOut
  /\ user \notin inUsers
  /\ stock > 0
  /\ stock' = stock - 1
  /\ inUsers' = inUsers \cup {user}
  /\ buyers' = [buyers EXCEPT ![nextId] = user]
  /\ tokens' = [tokens EXCEPT ![nextId] = "raw"]
  /\ pendingSend' = pendingSend \cup {nextId}
  /\ nextId' = nextId + 1
  /\ UNCHANGED <<rollbackGuard, orders, restored, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

MarkLocalSoldOut ==
  /\ stock = 0
  /\ ~localSoldOut
  /\ localSoldOut' = TRUE
  /\ UNCHANGED <<stock, inUsers, buyers, tokens, rollbackGuard, orders, restored, pendingSend, brokerReceived,
                 mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox,
                 cancelOutbox, paidOutbox, paidDelivered>>

ReplyFor(k) ==
  IF requestReceipts[k] # 0 THEN requestReceipts[k]
  ELSE IF localSoldOut THEN 0 ELSE MaxOrders + 1

FastFailSoldOut(k) ==
  /\ ReplyFor(k) = 0
  /\ UNCHANGED vars

ReplayRequest(k) ==
  /\ ReplyFor(k) \in OrderIds
  /\ UNCHANGED vars

NextRequestKey(k) ==
  /\ requestReceipts[k] = 0
  /\ \A prior \in 1..(k[2] - 1) : requestReceipts[<<k[1], prior>>] # 0
  /\ nextId = 1 => k[1] = 1

InvalidateLocalSoldOut ==
  /\ localSoldOut
  /\ localSoldOut' = FALSE
  /\ UNCHANGED <<stock, inUsers, buyers, tokens, rollbackGuard, orders, restored, pendingSend, brokerReceived,
                 mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox,
                 cancelOutbox, paidOutbox, paidDelivered>>

ReceiveAtBroker(oid) ==
  mqOrder' = IF oid \in brokerReceived THEN mqOrder ELSE mqOrder \cup {oid}

BrokerReceivesBeforeCallback(oid) ==
  /\ oid \in pendingSend \ brokerReceived
  /\ ReceiveAtBroker(oid)
  /\ brokerReceived' = brokerReceived \cup {oid}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, redeliver, mqSold, mqCancel,
                 soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

KafkaSendAck(oid) ==
  /\ oid \in pendingSend
  /\ ReceiveAtBroker(oid)
  /\ brokerReceived' = brokerReceived \ {oid}
  /\ pendingSend' = pendingSend \ {oid}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, redeliver, mqSold, mqCancel,
                 soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

FailPendingSend(oid) ==
  /\ oid \in pendingSend
  /\ pendingSend' = pendingSend \ {oid}
  /\ IF tokens[oid] = "raw"
     THEN /\ tokens' = [tokens EXCEPT ![oid] = "sendFailed"]
          /\ rollbackGuard' = rollbackGuard \cup {oid}
          /\ inUsers' = inUsers \ {buyers[oid]}
          /\ stock' = stock + 1
     ELSE UNCHANGED <<stock, inUsers, tokens, rollbackGuard>>
  /\ UNCHANGED <<orders, restored, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

KafkaTimeoutAfterBroker(oid) ==
  /\ ReceiveAtBroker(oid)
  /\ brokerReceived' = brokerReceived \ {oid}
  /\ FailPendingSend(oid)

KafkaFailureBeforeBroker(oid) ==
  /\ oid \notin brokerReceived
  /\ FailPendingSend(oid)
  /\ UNCHANGED <<mqOrder, brokerReceived>>

ProducerCrashBeforeSend(oid) ==
  /\ oid \in pendingSend \ brokerReceived
  /\ pendingSend' = pendingSend \ {oid}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ReleaseDueReservation(oid) ==
  /\ tokens[oid] = "raw"
  /\ tokens' = [tokens EXCEPT ![oid] = "expired"]
  /\ stock' = stock + 1
  /\ inUsers' = inUsers \ {buyers[oid]}
  /\ rollbackGuard' = rollbackGuard \cup {oid}
  /\ UNCHANGED <<orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ArchiveRelease(oid) ==
  /\ tokens[oid] \in {"sendFailed", "expired"}
  /\ tokens' = [tokens EXCEPT ![oid] = IF @ = "expired" THEN "archivedExpired" ELSE "archivedSendFailed"]
  /\ UNCHANGED <<stock, inUsers, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

BatchOwnership(candidates, inserted, exactPriorMatches) ==
  IF Cardinality(inserted) = Cardinality(candidates)
  THEN candidates
  ELSE inserted \cup exactPriorMatches

BatchOwnershipMatchesRows ==
  \A candidates \in SUBSET OrderIds :
    \A inserted \in SUBSET candidates :
      \A exactPriorMatches \in SUBSET (candidates \ inserted) :
        BatchOwnership(candidates, inserted, exactPriorMatches) = inserted \cup exactPriorMatches

BatchConsumeInsertIgnore(batch) ==
  /\ batch # {}
  /\ batch \subseteq fetched
  /\ \A o \in batch : tokens[o] # "raw"
  /\ LET claimed == {o \in batch : tokens[o] = "proc"}
         exactPriorMatches == {o \in batch : orders[o] # "none"}
         eligible == {o \in claimed \ exactPriorMatches : buyers[o] \notin ActiveUsers}
     IN /\ mqOrder' = mqOrder \ (batch \ (claimed \cup exactPriorMatches))
        /\ \E winners \in SUBSET eligible :
             /\ \A buyer \in {buyers[o] : o \in eligible} :
                  Cardinality({o \in winners : buyers[o] = buyer}) = 1
             /\ LET owned == BatchOwnership(claimed \cup exactPriorMatches, winners, exactPriorMatches)
                IN orders' = [o \in OrderIds |-> IF o \in owned \ exactPriorMatches THEN "unpaid" ELSE orders[o]]
             /\ createdOutbox' = createdOutbox \cup winners
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, restored, pendingSend, redeliver, mqCancel, soldState, soldCount, nextId, mqSold, cancelOutbox, paidOutbox, paidDelivered>>

CommitHandledOffsets(batch) ==
  /\ batch # {}
  /\ batch \subseteq {o \in fetched : orders[o] # "none"}
  /\ mqOrder' = mqOrder \ batch
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

BatchConsumeClaim(batch) ==
  /\ batch # {}
  /\ batch \subseteq fetched
  /\ \A o \in batch : tokens[o] = "raw"
  /\ tokens' = [o \in OrderIds |-> IF o \in batch THEN "proc" ELSE tokens[o]]
  /\ UNCHANGED <<stock, inUsers, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

DropProcessingDelivery(oid) ==
  /\ tokens[oid] = "proc"
  /\ orders[oid] = "none"
  /\ oid \in mqOrder
  /\ mqOrder' = mqOrder \ {oid}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ReplayProcessing(oid) ==
  /\ tokens[oid] = "proc"
  /\ orders[oid] = "none"
  /\ oid \notin mqOrder
  /\ mqOrder' = mqOrder \cup {oid}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

PersistedReceipts == {<<o, buyers[o]>> : o \in {oid \in OrderIds : orders[oid] # "none"}}

ReceiptOrderView(user, order) ==
  IF <<order, user>> \in PersistedReceipts
  THEN <<order, user, orders[order], restored[order]>>
  ELSE <<>>

ReceiptViewMatchesOwner ==
  \A k \in RequestKeys :
    LET o == requestReceipts[k] IN
      IF o = 0 THEN TRUE ELSE
        /\ ReceiptOrderView(k[1], o) =
             IF orders[o] = "none" THEN <<>> ELSE <<o, k[1], orders[o], restored[o]>>
        /\ \A other \in Users \ {k[1]} : ReceiptOrderView(other, o) = <<>>
        /\ restored[o] => orders[o] = "cancelled"

BatchCompleteReservations(batch) ==
  /\ batch # {}
  /\ \A o \in batch : tokens[o] = "proc" /\ <<o, buyers[o]>> \in PersistedReceipts
  /\ tokens' = [o \in OrderIds |-> IF o \in batch THEN "cons" ELSE tokens[o]]
  /\ UNCHANGED <<stock, inUsers, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

\* 3c. Kafka at-least-once redelivery of an already-inserted order
KafkaRedeliver(oid) ==
  /\ orders[oid] # "none"
  /\ tokens[oid] = "proc"
  /\ oid \notin redeliver
  /\ redeliver' = redeliver \cup {oid}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

OrderConsumeRedeliver(oid) ==
  /\ oid \in redeliver
  /\ orders[oid] # "none"
  /\ IF tokens[oid] = "proc"
     THEN tokens' = [tokens EXCEPT ![oid] = "cons"]
     ELSE UNCHANGED tokens
  /\ redeliver' = redeliver \ {oid}
  /\ UNCHANGED <<stock, inUsers, rollbackGuard, orders, restored, pendingSend, mqOrder, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

\* 4. User pays order
PayOrder(oid) ==
  /\ orders[oid] = "unpaid"
  /\ paidOutbox' = paidOutbox \cup {oid}
  /\ orders' = [orders EXCEPT ![oid] = "paid"]
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidDelivered>>

\* 5. User or Timeout Job cancels unpaid order (DB commit: status=2, stock_restored=0)
CancelOrder(oid) ==
  /\ orders[oid] = "unpaid"
  /\ orders' = [orders EXCEPT ![oid] = "cancelled"]
  /\ cancelOutbox' = cancelOutbox \cup {oid}
  /\ restored' = [restored EXCEPT ![oid] = FALSE]
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, paidOutbox, paidDelivered>>

RestoreStockSuccess(oid) ==
  /\ orders[oid] = "cancelled"
  /\ ~restored[oid]
  /\ IF oid \notin rollbackGuard
     THEN /\ rollbackGuard' = rollbackGuard \cup {oid}
          /\ tokens' = [tokens EXCEPT ![oid] = "none"]
          /\ IF buyers[oid] \in inUsers
             THEN /\ inUsers' = inUsers \ {buyers[oid]}
                  /\ stock' = stock + 1
             ELSE UNCHANGED <<inUsers, stock>>
     ELSE UNCHANGED <<rollbackGuard, tokens, inUsers, stock>>
  /\ restored' = [restored EXCEPT ![oid] = TRUE]
  /\ UNCHANGED <<orders, pendingSend, mqOrder, redeliver, mqSold, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered, mqCancel>>

\* 6b. Cancel restore crashes AFTER Lua rollback, BEFORE markStockRestored
RestoreStockCrashBeforeDb ==
  \E oid \in 1..MaxOrders :
    /\ orders[oid] = "cancelled"
    /\ ~restored[oid]
    /\ oid \notin rollbackGuard
    /\ rollbackGuard' = rollbackGuard \cup {oid}
    /\ tokens' = [tokens EXCEPT ![oid] = "none"]
    /\ IF buyers[oid] \in inUsers
       THEN /\ inUsers' = inUsers \ {buyers[oid]}
            /\ stock' = stock + 1
       ELSE UNCHANGED <<inUsers, stock>>
    /\ UNCHANGED <<orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

SoldConsume(oid) ==
  /\ oid \in mqSold
  /\ mqSold' = mqSold \ {oid}
  /\ IF soldState[oid] = "none"
     THEN /\ soldState' = [soldState EXCEPT ![oid] = "sold"]
          /\ soldCount' = soldCount + 1
     ELSE UNCHANGED <<soldState, soldCount>>
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqCancel, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

CancelSoldConsume(oid) ==
  /\ oid \in mqCancel
  /\ mqCancel' = mqCancel \ {oid}
  /\ IF soldState[oid] = "sold"
     THEN /\ soldState' = [soldState EXCEPT ![oid] = "cancelled"]
          /\ soldCount' = IF soldCount > 0 THEN soldCount - 1 ELSE 0
     ELSE IF soldState[oid] = "none"
     THEN /\ soldState' = [soldState EXCEPT ![oid] = "cancelled"]
          /\ UNCHANGED soldCount
     ELSE UNCHANGED <<soldState, soldCount>>
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

RelayCreated(oid) ==
  /\ oid \in createdOutbox
  /\ mqSold' = IF soldState[oid] = "none" THEN mqSold \cup {oid} ELSE mqSold
  /\ createdOutbox' \in {createdOutbox, createdOutbox \ {oid}}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqCancel, soldState, soldCount, nextId, cancelOutbox, paidOutbox, paidDelivered>>

RelayCancel(oid) ==
  /\ oid \in cancelOutbox
  /\ mqCancel' = IF soldState[oid] # "cancelled" THEN mqCancel \cup {oid} ELSE mqCancel
  /\ cancelOutbox' \in {cancelOutbox, cancelOutbox \ {oid}}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, soldState, soldCount, nextId, createdOutbox, paidOutbox, paidDelivered>>

RelayPaid(oid) ==
  /\ oid \in paidOutbox
  /\ paidDelivered' = paidDelivered \cup {oid}
  /\ paidOutbox' \in {paidOutbox, paidOutbox \ {oid}}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox>>

Done ==
  /\ createdOutbox = {} /\ cancelOutbox = {} /\ paidOutbox = {}
  /\ pendingSend = {}
  /\ ~HasOpenReservation
  /\ mqOrder = {}
  /\ redeliver = {}
  /\ mqSold = {}
  /\ mqCancel = {}
  /\ ~\E oid \in 1..MaxOrders : orders[oid] = "cancelled" /\ ~restored[oid]
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold,
                 mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ProtocolStepWithoutBroker ==
  \/ \E oid \in OrderIds : KafkaFailureBeforeBroker(oid)
  \/ \E oid \in OrderIds : ProducerCrashBeforeSend(oid)
  \/ \E oid \in 1..MaxOrders : ReleaseDueReservation(oid)
  \/ \E oid \in 1..MaxOrders : ArchiveRelease(oid)
  \/ \E batch \in SUBSET fetched : BatchConsumeClaim(batch) \/ BatchConsumeInsertIgnore(batch)
  \/ \E batch \in SUBSET mqOrder : CommitHandledOffsets(batch)
  \/ \E oid \in 1..MaxOrders : DropProcessingDelivery(oid)
  \/ \E oid \in 1..MaxOrders : ReplayProcessing(oid)
  \/ \E batch \in SUBSET {o \in OrderIds : tokens[o] = "proc" /\ orders[o] # "none"} :
       BatchCompleteReservations(batch)
  \/ \E oid \in 1..MaxOrders : KafkaRedeliver(oid)
  \/ \E oid \in 1..MaxOrders : OrderConsumeRedeliver(oid)
  \/ \E oid \in 1..MaxOrders : PayOrder(oid)
  \/ \E oid \in 1..MaxOrders : CancelOrder(oid)
  \/ \E oid \in 1..MaxOrders : RestoreStockSuccess(oid)
  \/ RestoreStockCrashBeforeDb
  \/ \E oid \in 1..MaxOrders : SoldConsume(oid)
  \/ \E oid \in 1..MaxOrders : CancelSoldConsume(oid)
  \/ \E oid \in 1..MaxOrders : RelayCreated(oid) \/ RelayCancel(oid) \/ RelayPaid(oid)
  \/ Done

ProtocolStep ==
  \/ \E oid \in OrderIds : BrokerReceivesBeforeCallback(oid) \/ KafkaSendAck(oid) \/ KafkaTimeoutAfterBroker(oid)
  \/ /\ ProtocolStepWithoutBroker
     /\ UNCHANGED brokerReceived

FetchPoll(batch) ==
  /\ fetched = {}
  /\ batch # {} /\ batch \subseteq mqOrder /\ Cardinality(batch) <= MaxPollRecords
  /\ fetched' = batch
  /\ UNCHANGED <<protocolVars, requestReceipts>>

AbandonPoll ==
  /\ fetched # {}
  /\ fetched' = {}
  /\ UNCHANGED <<protocolVars, requestReceipts>>

Next ==
  \/ \E k \in RequestKeys :
       /\ NextRequestKey(k)
       /\ UserBuy(k[1])
       /\ requestReceipts' = [requestReceipts EXCEPT ![k] = nextId]
       /\ UNCHANGED <<fetched, brokerReceived, localSoldOut>>
  \/ \E k \in RequestKeys : ReplayRequest(k) \/ FastFailSoldOut(k)
  \/ /\ MarkLocalSoldOut \/ InvalidateLocalSoldOut
     /\ UNCHANGED <<fetched, requestReceipts>>
  \/ /\ ProtocolStep
     /\ fetched' = fetched \cap mqOrder'
     /\ UNCHANGED <<buyers, requestReceipts>>
     /\ IF \E oid \in OrderIds : (oid \in pendingSend \ pendingSend' /\ tokens'[oid] = "sendFailed"
                                 /\ tokens[oid] = "raw")
            \/ (orders[oid] = "cancelled" /\ oid \in rollbackGuard' \ rollbackGuard)
        THEN localSoldOut' = FALSE
        ELSE UNCHANGED localSoldOut
  \/ \E batch \in SUBSET mqOrder : FetchPoll(batch)
  \/ AbandonPoll

DistinctRequestReceipts ==
  LET booked == {k \in RequestKeys : requestReceipts[k] # 0}
  IN /\ Cardinality(booked) = nextId - 1
     /\ {requestReceipts[k] : k \in booked} = 1..(nextId - 1)
     /\ \A k \in booked : buyers[requestReceipts[k]] = k[1]
ReplayReturnsOriginalReceipt ==
  \A k \in RequestKeys :
    /\ requestReceipts[k] # 0 => ReplyFor(k) = requestReceipts[k]
    /\ ReplyFor(k) = 0 => localSoldOut /\ requestReceipts[k] = 0

TypeOK ==
  /\ stock \in 0..TotalStock
  /\ inUsers \subseteq Users
  /\ buyers \in [OrderIds -> Users \cup {0}]
  /\ tokens \in [OrderIds -> {"none", "raw", "proc", "cons", "sendFailed", "expired", "archivedExpired", "archivedSendFailed"}]
  /\ orders \in [OrderIds -> {"none", "unpaid", "paid", "cancelled"}]
  /\ restored \in [OrderIds -> BOOLEAN]
  /\ soldState \in [OrderIds -> {"none", "sold", "cancelled"}]
  /\ soldCount \in 0..MaxOrders
  /\ nextId \in 1..(MaxOrders + 1)
  /\ pendingSend \subseteq 1..(nextId - 1)
  /\ brokerReceived \subseteq pendingSend
  /\ localSoldOut \in BOOLEAN
  /\ requestReceipts \in [RequestKeys -> 0..MaxOrders]
  /\ \A s \in {rollbackGuard, mqOrder, fetched, redeliver, mqSold, mqCancel, createdOutbox,
                cancelOutbox, paidOutbox, paidDelivered} : s \subseteq OrderIds

SoldOutCacheConsistent ==
  localSoldOut /\ stock > 0 => \E oid \in OrderIds : tokens[oid] \in {"expired", "archivedExpired"}

FetchedOffsetsRetained == fetched \subseteq mqOrder
PollSizeBounded == Cardinality(fetched) <= MaxPollRecords
PendingReservationHasNoOrder == \A o \in 1..MaxOrders : tokens[o] = "raw" => orders[o] = "none"
ReleasedReceiptNeverBecomesOrder == \A o \in 1..MaxOrders :
  tokens[o] \in {"sendFailed", "expired", "archivedExpired", "archivedSendFailed"} => (orders[o] = "none" /\ o \in rollbackGuard)

\* ===== Invariants =====

\* 1. Never oversell
NoOversell == ActiveOrders <= TotalStock
StockConservedWithReservations == stock + ActiveOrders + ReservedStock = TotalStock

\* 2. When system reaches quiescent state, Redis stock + active orders == TotalStock (no phantom stock leak!)
StockConservedAtRest ==
  (pendingSend = {} /\ mqOrder = {} /\ ~HasOpenReservation /\ ~\E o \in 1..MaxOrders : orders[o] = "cancelled" /\ ~restored[o])
    => (stock + ActiveOrders = TotalStock /\ inUsers = ActiveUsers)

\* 3. At rest, DB sold_count equals actual active (unpaid + paid) orders
SoldCountAccurateAtRest ==
  (createdOutbox = {} /\ cancelOutbox = {} /\ pendingSend = {} /\ mqOrder = {} /\ mqSold = {} /\ mqCancel = {} /\ ~\E o \in 1..MaxOrders : orders[o] = "cancelled" /\ ~restored[o])
    => (soldCount = ActiveOrders)

SoldProjectionAtomic == soldCount = Cardinality({o \in 1..MaxOrders : soldState[o] = "sold"})
ReservationCommittedAfterInsert == \A o \in 1..MaxOrders : tokens[o] = "cons" => orders[o] # "none"
ConflictingReceiptRemainsUnconsumed == \A o \in 1..MaxOrders :
  orders[o] = "none" /\ buyers[o] \in ActiveUsers => tokens[o] # "cons"
CreatedEventDurable == \A o \in 1..MaxOrders : orders[o] # "none" =>
  o \in createdOutbox \cup mqSold \/ soldState[o] # "none"
PaidEventDurable == \A o \in 1..MaxOrders : orders[o] = "paid" => o \in paidOutbox \cup paidDelivered

====
