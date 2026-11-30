---- MODULE SeckillProtocol ----
EXTENDS Naturals, FiniteSets

CONSTANTS TotalStock, MaxOrders

VARIABLES
  stock,          \* Redis stock bucket (0..TotalStock)
  inUsers,        \* BOOLEAN: userId in seckill:{id}:users Set
  tokens,         \* [1..MaxOrders -> "none" | "raw" | "proc" | "cons"] (per-orderId key!)
  rollbackGuard,  \* subset of 1..MaxOrders: seckill:{id}:rollback:{oid}
  orders,         \* [1..MaxOrders -> "none" | "unpaid" | "paid" | "cancelled"]
  restored,       \* [1..MaxOrders -> BOOLEAN]
  pendingSend,    \* 0..MaxOrders (producer in-flight after Lua deduct)
  mqOrder, fetched,
  redeliver,      \* subset of 1..MaxOrders: already-committed order redelivered by Kafka
  mqSold,
  mqCancel,       \* subset of 1..MaxOrders: pending in seckill-cancel-topic for SoldConsumer
  soldState,
  soldCount,      \* 0..3: DB seckill_activity.sold_count
  createdOutbox, cancelOutbox, paidOutbox, paidDelivered, requestReceipts, lastReply,
  nextId          \* 1..MaxOrders+1

protocolVars == <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend,
          mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ActiveOrders == Cardinality({o \in 1..MaxOrders : orders[o] \in {"unpaid", "paid"}})
HasActiveOrder == \E o \in 1..MaxOrders : orders[o] \in {"unpaid", "paid"}
HasOpenReservation == \E o \in 1..MaxOrders : tokens[o] \in {"raw", "proc"}
ReservedStock ==
  Cardinality({o \in 1..MaxOrders :
    (orders[o] = "none" /\ tokens[o] \in {"raw", "proc"})
    \/ (orders[o] = "cancelled" /\ o \notin rollbackGuard)})

Init ==
  /\ stock = TotalStock
  /\ inUsers = FALSE
  /\ tokens = [o \in 1..MaxOrders |-> "none"]
  /\ rollbackGuard = {}
  /\ orders = [o \in 1..MaxOrders |-> "none"]
  /\ restored = [o \in 1..MaxOrders |-> FALSE]
  /\ pendingSend = 0
  /\ mqOrder = {}
  /\ fetched = {}
  /\ redeliver = {}
  /\ mqSold = {}
  /\ mqCancel = {}
  /\ soldState = [o \in 1..MaxOrders |-> "none"]
  /\ createdOutbox = {} /\ cancelOutbox = {} /\ paidOutbox = {} /\ paidDelivered = {}
  /\ soldCount = 0
  /\ nextId = 1
  /\ requestReceipts = [k \in 1..MaxOrders |-> 0]
  /\ lastReply = <<0, 0>>

\* 1. User calls seckill(): seckill.lua deducts stock + SADD users + set per-orderId token
UserBuy ==
  /\ pendingSend = 0
  /\ nextId <= MaxOrders
  /\ ~inUsers
  /\ stock > 0
  /\ stock' = stock - 1
  /\ inUsers' = TRUE
  /\ tokens' = [tokens EXCEPT ![nextId] = "raw"]
  /\ pendingSend' = nextId
  /\ nextId' = nextId + 1
  /\ UNCHANGED <<rollbackGuard, orders, restored, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

KafkaSendAck ==
  /\ pendingSend # 0
  /\ mqOrder' = mqOrder \cup {pendingSend}
  /\ pendingSend' = 0
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

\* 2b. Kafka send times out AFTER broker already received message -> producer runs seckill_rollback.lua (with rollbackGuard)
KafkaTimeoutAfterBroker ==
  /\ pendingSend # 0
  /\ LET oid == pendingSend IN
     /\ mqOrder' = mqOrder \cup {oid}
     /\ pendingSend' = 0
     /\ IF tokens[oid] = "raw"
        THEN /\ tokens' = [tokens EXCEPT ![oid] = "sendFailed"]
             /\ IF oid \notin rollbackGuard
                THEN /\ rollbackGuard' = rollbackGuard \cup {oid}
                     /\ IF inUsers
                        THEN /\ inUsers' = FALSE
                             /\ stock' = stock + 1
                        ELSE UNCHANGED <<inUsers, stock>>
                ELSE UNCHANGED <<rollbackGuard, inUsers, stock>>
        ELSE UNCHANGED <<stock, inUsers, tokens, rollbackGuard>>
  /\ UNCHANGED <<orders, restored, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ProducerCrashBeforeSend ==
  /\ pendingSend # 0
  /\ pendingSend' = 0
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ReleaseDueReservation(oid) ==
  /\ tokens[oid] = "raw"
  /\ tokens' = [tokens EXCEPT ![oid] = "expired"]
  /\ stock' = stock + 1
  /\ inUsers' = FALSE
  /\ rollbackGuard' = rollbackGuard \cup {oid}
  /\ UNCHANGED <<orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

ArchiveRelease(oid) ==
  /\ tokens[oid] \in {"sendFailed", "expired"}
  /\ tokens' = [tokens EXCEPT ![oid] = IF @ = "expired" THEN "archivedExpired" ELSE "archivedSendFailed"]
  /\ UNCHANGED <<stock, inUsers, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

OrderConsumeCommit(oid) ==
  /\ oid \in fetched
  /\ orders[oid] = "none"
  /\ tokens[oid] # "raw"
  /\ IF tokens[oid] = "proc"
     THEN /\ ~HasActiveOrder
          /\ UNCHANGED mqOrder
          /\ orders' = [orders EXCEPT ![oid] = "unpaid"]
          /\ createdOutbox' = createdOutbox \cup {oid}
     ELSE /\ mqOrder' = mqOrder \ {oid}
          /\ UNCHANGED <<orders, createdOutbox>>
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, restored, pendingSend, redeliver, mqCancel, soldState, soldCount, nextId, mqSold, cancelOutbox, paidOutbox, paidDelivered>>

CommitHandledOffsets(batch) ==
  /\ batch # {}
  /\ batch \subseteq {o \in fetched : orders[o] # "none"}
  /\ mqOrder' = mqOrder \ batch
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

OrderConsumeClaim(oid) ==
  /\ oid \in fetched
  /\ tokens[oid] = "raw"
  /\ tokens' = [tokens EXCEPT ![oid] = "proc"]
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

CompleteReservation(oid) ==
  /\ tokens[oid] = "proc"
  /\ orders[oid] # "none"
  /\ tokens' = [tokens EXCEPT ![oid] = "cons"]
  /\ UNCHANGED <<stock, inUsers, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox, paidOutbox, paidDelivered>>

\* 3c. Kafka at-least-once redelivery of an already-inserted order
KafkaRedeliver(oid) ==
  /\ orders[oid] # "none"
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
          /\ IF inUsers
             THEN /\ inUsers' = FALSE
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
    /\ IF inUsers
       THEN /\ inUsers' = FALSE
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
  /\ mqSold' = mqSold \cup {oid}
  /\ createdOutbox' \in {createdOutbox, createdOutbox \ {oid}}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqCancel, soldState, soldCount, nextId, cancelOutbox, paidOutbox, paidDelivered>>

RelayCancel(oid) ==
  /\ oid \in cancelOutbox
  /\ mqCancel' = mqCancel \cup {oid}
  /\ cancelOutbox' \in {cancelOutbox, cancelOutbox \ {oid}}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, soldState, soldCount, nextId, createdOutbox, paidOutbox, paidDelivered>>

RelayPaid(oid) ==
  /\ oid \in paidOutbox
  /\ paidDelivered' = paidDelivered \cup {oid}
  /\ paidOutbox' \in {paidOutbox, paidOutbox \ {oid}}
  /\ UNCHANGED <<stock, inUsers, tokens, rollbackGuard, orders, restored, pendingSend, mqOrder, redeliver, mqSold, mqCancel, soldState, soldCount, nextId, createdOutbox, cancelOutbox>>

Done ==
  /\ createdOutbox = {} /\ cancelOutbox = {} /\ paidOutbox = {}
  /\ pendingSend = 0
  /\ ~HasOpenReservation
  /\ mqOrder = {}
  /\ redeliver = {}
  /\ mqSold = {}
  /\ mqCancel = {}
  /\ ~\E oid \in 1..MaxOrders : orders[oid] = "cancelled" /\ ~restored[oid]
  /\ UNCHANGED protocolVars

ProtocolStep ==
  \/ KafkaSendAck
  \/ KafkaTimeoutAfterBroker
  \/ ProducerCrashBeforeSend
  \/ \E oid \in 1..MaxOrders : ReleaseDueReservation(oid)
  \/ \E oid \in 1..MaxOrders : ArchiveRelease(oid)
  \/ \E oid \in 1..MaxOrders : OrderConsumeClaim(oid)
  \/ \E oid \in 1..MaxOrders : OrderConsumeCommit(oid)
  \/ \E batch \in SUBSET mqOrder : CommitHandledOffsets(batch)
  \/ \E oid \in 1..MaxOrders : DropProcessingDelivery(oid)
  \/ \E oid \in 1..MaxOrders : ReplayProcessing(oid)
  \/ \E oid \in 1..MaxOrders : CompleteReservation(oid)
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

Next ==
  \/ \E k \in 1..MaxOrders :
       /\ requestReceipts[k] = 0
       /\ UserBuy
       /\ requestReceipts' = [requestReceipts EXCEPT ![k] = nextId]
       /\ UNCHANGED <<fetched, lastReply>>
  \/ \E k \in 1..MaxOrders :
       /\ requestReceipts[k] # 0
       /\ lastReply' = <<k, requestReceipts[k]>>
       /\ UNCHANGED <<protocolVars, fetched, requestReceipts>>
  \/ /\ ProtocolStep
     /\ fetched' = fetched \cap mqOrder'
     /\ UNCHANGED <<requestReceipts, lastReply>>
  \/ /\ fetched = {}
     /\ fetched' \in (SUBSET mqOrder) \ {{}}
     /\ UNCHANGED <<protocolVars, requestReceipts, lastReply>>
  \/ /\ fetched # {}
     /\ fetched' = {}
     /\ UNCHANGED <<protocolVars, requestReceipts, lastReply>>

DistinctRequestReceipts ==
  LET booked == {k \in 1..MaxOrders : requestReceipts[k] # 0}
  IN /\ Cardinality(booked) = nextId - 1
     /\ {requestReceipts[k] : k \in booked} = 1..(nextId - 1)
ReplayReturnsOriginalReceipt ==
  IF lastReply[1] = 0 THEN lastReply[2] = 0
  ELSE lastReply[2] = requestReceipts[lastReply[1]]

FetchedOffsetsRetained == fetched \subseteq mqOrder
PendingReservationHasNoOrder == \A o \in 1..MaxOrders : tokens[o] = "raw" => orders[o] = "none"
ReleasedReceiptNeverBecomesOrder == \A o \in 1..MaxOrders :
  tokens[o] \in {"sendFailed", "expired", "archivedExpired", "archivedSendFailed"} => (orders[o] = "none" /\ o \in rollbackGuard)

\* ===== Invariants =====

\* 1. Never oversell
NoOversell == ActiveOrders <= TotalStock
StockConservedWithReservations == stock + ActiveOrders + ReservedStock = TotalStock

\* 2. When system reaches quiescent state, Redis stock + active orders == TotalStock (no phantom stock leak!)
StockConservedAtRest ==
  (pendingSend = 0 /\ mqOrder = {} /\ ~HasOpenReservation /\ ~\E o \in 1..MaxOrders : orders[o] = "cancelled" /\ ~restored[o])
    => (stock + ActiveOrders = TotalStock /\ (inUsers <=> ActiveOrders > 0))

\* 3. At rest, DB sold_count equals actual active (unpaid + paid) orders
SoldCountAccurateAtRest ==
  (createdOutbox = {} /\ cancelOutbox = {} /\ pendingSend = 0 /\ mqOrder = {} /\ mqSold = {} /\ mqCancel = {} /\ ~\E o \in 1..MaxOrders : orders[o] = "cancelled" /\ ~restored[o])
    => (soldCount = ActiveOrders)

SoldProjectionAtomic == soldCount = Cardinality({o \in 1..MaxOrders : soldState[o] = "sold"})
ReservationCommittedAfterInsert == \A o \in 1..MaxOrders : tokens[o] = "cons" => orders[o] # "none"
ConflictingReceiptRemainsUnconsumed == \A o \in 1..MaxOrders :
  orders[o] = "none" /\ ActiveOrders > 0 => tokens[o] # "cons"
CreatedEventDurable == \A o \in 1..MaxOrders : orders[o] # "none" =>
  o \in createdOutbox \cup mqSold \/ soldState[o] # "none"
PaidEventDurable == \A o \in 1..MaxOrders : orders[o] = "paid" => o \in paidOutbox \cup paidDelivered

====
