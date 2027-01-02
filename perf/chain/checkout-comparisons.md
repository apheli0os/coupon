# Checkout experiments on isolated runners

Dispatch one mode of Checkout performance per job. Each runs on a standard GitHub-hosted Ubuntu machine with isolated synthetic buyers, MySQL, Redis and a three-broker Kafka cluster. The driver has its own CPU. Results include the measured revision and processor assignment. Each mode uses four creation partitions per activity on an eight-partition topic.

| Mode | Controlled workload | Evidence |
| --- | --- | --- |
| `component-wallet-capacity` | Claim a new coupon, bind it and pay with gateway protections and order-owner reads enabled. After a canary and warmup, double the arrival rate from 10 to at most 320 buyers/s for 30 seconds per step. | Report the last reconciled step and the first stop reason separately. Measure captures, posting, redemption, inventory, effective concurrency, queue lag and CPU. |
| `component-event-batch` | Run the protected checkout twice on the same machine with fresh stacks at 10 and 20 buyers/s. Compare 25 ms relay wakeup against 75 ms with mixed acknowledgment and fast sales insertion enabled. | Compare only matching successful populations. Count nonempty committed relay updates, affected rows, successful sales listener batches, input messages and database commits separately. Listener messages include replays. The paired change measures the bundle, so it cannot attribute a gain to any one option. |
| `component-activity-collision` | Publish two activities together and pay without coupons through the order and seckill services directly. Compare identical and disjoint partition sets in alternating order at 10, 20 and 40 buyers/s per activity for 20 seconds. | Verify the actual broker partitions, offsets, consumer lag and both ledgers. Treat these as checkout experiments without a gateway. They do not change production placement. |

Follow-up modes isolate different causes.

* `component-event-ack` runs the mixed acknowledgment writer first and the control second on one host. Both arms use a 25 ms wake delay and regular sales insertion. Check mixed rounds and matched rates before comparing per-order commits and CPU.
* `component-event-idle` compares the original compatibility consumer fetch settings with a 1 byte threshold and 500 ms maximum wait. Check that both older order topics stay empty while the active order topic advances. Results do not establish performance under live legacy traffic.
* `component-activity-reverse` reverses the dual-activity order. After the two lower levels it runs six simultaneous activities at 10 buyers/s each. Five activities sharing a starting partition plus one on the other half of the topic are compared with an even split. The second round reverses these placements. The last dual-activity level runs only when the smaller levels qualify. Inspect the six-activity boundary for incomplete rounds even when the job succeeds.

* `component-event-created` compares reuse of a confirmed order creation send with ordinary retry. Reuse runs first. Check successful sends, skipped acknowledgments, reused results and database acknowledgments against unique orders. Sales listener activity is measured independently.
* `component-event-intake` compares earlier and ordinary admission control on a protected checkout, up to 40 buyers/s. Earlier admission control runs first. A lower payment rejection count alone cannot establish a gain. Compare confirmed payments per planned buyer, rejected intake requests, asymmetric coupon and order outcomes, payment rejections, locked coupons, drain and expiry. Count paired rejections separately from requests that return to healthy admission with a live deferral. Saturated stages remain ineligible.

* `component-event-jit` starts with the C1-only smoke profile and then runs Java 17 default tiered compilation. Both arms add four 100-buyer cohorts at 5/s and one 300-buyer cohort at 10/s before the measured rates. Keep these conditioning cohorts separate from measurements and stop on failed arrivals or protection. Check live JVM flags for all four applications. Compiler CPU samples only include threads present at both boundaries.

The last three experiments use the same idle compatibility fetch options in both arms. Each arm starts a fresh stack and waits for unpaid releases when needed. Stop escalation on overload or incomplete reconciliation. For the compiler experiment only, a reconciled first arm with no qualified tier permits a diagnostic run on the second fresh stack. The comparison still fails without a common qualified tier. Inspect the aggregate artifact even when a step fails. HTTP traffic includes repeated queries. Payment throughput counts confirmed debits and is reported separately from merchant settlement. Short runs on different hosts cannot establish a sustained capacity ratio.

The added application measurements are bounded counters. The three modes require no schema migration or production flag change. To roll back a comparison, stop dispatching that mode and restore the preceding workflow and measurement code together.

## Finding CPU hotspots during protected checkout

Select `component-event-cpu` to sample one baseline with live claims, order creation, coupon binding, payment and merchant posting. The four Java services use the same compatibility consumer settings as the intake comparison. The runner stops increasing load on the first failed stage and never goes above 40 buyers/s. Reconcile payments, coupon unlocks and inventory before using the observations.

Compare method and allocation samples within the middle window of each probe. Execution samples show where a JVM spends time on CPU. They do not measure network latency or the cost of a database commit. Use service CPU time per paid buyer and request counts to prioritize changes. Treat overload samples as diagnostic only. Recording has overhead, so verify a proposed change on a separate run without profiling. Only aggregate counts leave the runner.

## Coupon consumer fetch settings

`component-event-coupon-fetch` and `component-event-coupon-reverse` run the same protected checkout on two fresh stacks in opposite orders, with profiling off. Only the coupon application's inherited Kafka fetch settings change from 16 KiB and 30 ms to one byte and 500 ms. A single available record can satisfy the low threshold immediately. The Redis wallet listener keeps its explicit 4 KiB and 8 ms settings. The paid-order, cancellation, refund and older issuance listeners may change batch sizes under load.

Compare fetch counts per second for both idle issuance groups, the active wallet and paid-order groups. Require matching assignments, nondecreasing counters, reduced idle traffic and a common qualified rate. Check service CPU per payment, coupon redemption, latency, merchant backlog and natural expiry before considering any deployment change. The experiment uses live claims on the Redis wallet path and cannot establish performance under active legacy issuance or refunds. It does not change production defaults.

## Single-order capture in a complete checkout

Run `component-event-debit` and `component-event-debit-reverse` on a hosted runner. Each run compares the existing locking path against 100% guarded capture on successive fresh stacks. Both keep the gateway, live coupon issuance, asynchronous merchant posting, 1 byte / 500 ms coupon consumer defaults and explicit wallet listener overrides. Probe 10, 20, 40 and at most 80 buyers/s. Continue only after the preceding stage meets all original checks.

The guarded path updates only an owned, open, unexpired order matching the confirmed amount and coupon. A second statement inside the transaction checks the deadline again after acquiring the row and inserts the charge. Failed or ambiguous attempts retain the original locked verification and replay rules. The candidate checks require the existing MySQL deadline race, conflicting charge, payment confirmation and broker delivery tests. No database migration or production rollout is involved.

Inspect `debit_path`, client strategy counters, commit counts and the number of order table reads per successful buyer. The SQL digest includes background reads. Compare only equal fully reconciled populations. Retain failed tiers for diagnosis, including delayed releases and unknown client outcomes. Stop dispatching these modes to return to the previous comparison set.

## Wallet grant listener

`component-event-wallet-fetch` and `component-event-wallet-reverse` isolate the active wallet listener on the protected checkout. Both arms use 1 byte / 500 ms for inherited coupon consumers, the original locked debit path, the same number of partitions and no Java profiling. The control uses the wallet defaults of 4096 bytes and 8 ms. The other arm uses 1 byte and 500 ms. A short wait can be useful for batch formation on a busy issuance stream. A small byte threshold can return one record promptly on a sparse stream.

Check idle and live fetch rates, wallet insert statements per grant, redemption and payment latency on matching tiers. Keep the combined checkout result separate from standalone issuance capacity. Remove `mall.coupon.redis-wallet.fetch-min-bytes` and `mall.coupon.redis-wallet.fetch-max-wait-ms` overrides on restart to restore the original wallet policy. This comparison changes no offsets or group identifiers.

## Intake recovery under payment pressure

`component-event-hold` and `component-event-hold-reverse` compare ordinary intake recovery with `mall.gateway.payment-priority.hold-recovery=true`. Both arms keep payment priority enforced, early intake off, 1 byte / 500 ms inherited coupon polling, original wallet polling and locked single-order capture. The trial holds back only time-based intake restoration after an urgent payment cut while at least 80% of payment slots are in use. Existing payment limits and read routes are unchanged. Remove the override to return to ordinary recovery.

Use `payment_recovery` in each stage. Intake counters use the same packed payment limit and occupancy that determined the percentage. They count evaluations before buyer decision reuse, not individual buyers or actual denials. Urgent cuts count control windows and classify errors first, then a majority of very slow successes, then sustained tail pressure. A reserve denial can persist beyond the window that triggered the cut. Independently scraped concurrency and share gauges cannot establish the value used for an individual decision. No observed hold means the comparison has no evidence of a policy effect. Require improvement in completed buyer outcomes as well as payment protection.

## Receipt submit guard

`component-event-submit` and `component-event-submit-reverse` compare the Redis submit lock with an in-process set for synchronous V2 receipt payments. Both use the same buyer, method and request digest. Only the annotated method opts in, and only when `mall.submit.local-inflight=true` on the order server. Removing this option restores the default shared lock. A request on another replica can enter concurrently. The order lock, confirmation checks, unique charge and durable posting task remain mandatory. A second caller can see the previously captured result. Verify the two-transaction race in the hosted order integration suite before interpreting capacity.

For clean probes, require one admission under the selected guard and one signed payment observation per completed buyer. The two gateway detail pairs must sum to their respective parent timers. Redis decision time includes client scheduling and quota evaluation. Upstream time includes connection acquisition, service execution and receiving response headers. Compare both arm orders at matched clean rates, including gateway rejections, debit and posting counts, payment entry and unlock time, service CPU, stock return and coupon settlement. A locally faster unlock alone does not qualify a higher throughput tier.

## Direct wallet index cost

`component-event-index` and `component-event-index-reverse` keep the original Redis submit guard. Both run in an isolated Redis wallet trial where the wallet reads MySQL directly. The treatment sets `mall.coupon.redis-wallet.omit-unused-index-eviction=true` to skip optional unused-list invalidations after lock and settlement. Explicit confirmations for issue and refund still execute. Removing the flag restores ordinary eviction. Do not mix this trial with clients using a shared wallet index.

Use the lock cleanup timer and the wallet eviction counters together. Omitted users count targets within each call, so a user can contribute both at lock and at redemption. A batch can cover multiple users in one command. No inference about command counts follows from this metric alone. Keep the same amount, ownership, stock, payment and release checks for both arms.

## Same-host placement and compatibility consumers

`component-event-share` and `component-event-share-reverse` keep the four application JVMs, Redis and MySQL on three logical CPUs. The driver keeps its fourth CPU. In the shared arm only, all three Kafka brokers can also run on that CPU. Compare the observed process masks, per-CPU utilization, broker CPU time, driver launch delay, missed launches, in-flight saturation, drain and accounting. Report this as a resource placement experiment. A result on four eligible broker CPUs cannot establish throughput with a three-CPU server budget.

`component-event-compat` and `component-event-compat-reverse` keep the three service CPUs fixed. The compact arm sets `mall.order.kafka.compatibility-workers=1` for each of the two older order topics. The default follows the usual listener concurrency. The live order group must keep all eight consumers and each older group must cover all eight partitions. Check the empty compatibility offsets, group fetch rates and the live order and merchant outcomes. The forward workflow also reassigns each compatibility listener over a real, single-partition test backlog and checks committed offsets. This does not prove mixed traffic capacity. Restore normal listener concurrency before routing regular traffic to the older topics.

## Order creation and offset commits

Run `component-event-order-fetch` and its `-reverse` counterpart to compare the existing consumer settings with a 4,096 byte minimum fetch and an 80 ms maximum wait on the durable order listener. Run `component-event-order-offset` and its `-reverse` counterpart for grouped synchronous offset commits using the existing count of two records and 100 ms time setting. A busy or stalled consumer can take longer than the 100 ms check interval. Both comparisons preserve ordered per-partition delivery, the four activity partitions, eight consumers, group identity, payment checks and transaction durability. They do not change application defaults.

Inspect `creation_cost` for actual records fetched, listener sizes, successful batched rows, JDBC commits in the creation path and Kafka offset commit calls. These counts can differ. Compare time to listener, listener to order commit, buyer readiness, paid throughput and P99 at common passing rates. Offset counts come from deltas around each stage, so a commit can cross a sampling boundary. Verify `group_positions` against all eight final log ends. An uncommitted partition is only acceptable when its log is empty. This checks a clean drain. Restart replay requires separate fault evidence.

Count listener arrivals from the application's per-record timers. Validate those independently against order creation commits and final orders. The Kafka exporter may omit some unlabelled-by-topic consumer series after startup. Keep both boundary snapshots. Report a fetched count only when all eight assigned clients have valid totals at both boundaries. Never treat an absent counter as zero or add topic counters to client totals.

## Kafka broker compiler cost

Run `component-event-broker` and `component-event-broker-reverse` to compare normal Kafka compilation with C1 on all three brokers. Each run uses one hosted machine with isolated stacks in opposite orders across the two runs. Only the broker JVM compiler flags change. Replication, acknowledgements, protected live checkout, application compiler flags and reconciliation stay fixed. Omit these experimental overrides to restore the normal Kafka configuration.

Check `broker_compilers` against all three running processes. Read `broker_scheduler` as CPU time and runnable wait in milliseconds from surviving threads around the client run. Linux truncates thread names. Unclassified threads stay in `other`, and threads that leave between snapshots contribute no samples. Use per-process core counts for total cost. Compare CPU per paid order, payment and merchant completion rates, checkout P99 and drain at matched qualified tiers. A lower compilation cost during startup alone does not establish a sustained throughput gain.

## Activity routing and order batches

`component-event-order-one` compares four active partitions per sale with one. Its `-reverse` variant reverses execution order. Each arm starts a separate stack with new activities. Both the reservation and order services use the selected width from the start. Width affects Redis bucket traversal and allocation slots as well as Kafka routing. Keep existing activities on their original layout.

The topic retains eight partitions and eight consumers. Both arms use one coupon inventory authority, the same admission and payment settings, ordered batches and synchronous offsets. Compare verified order rows per database commit, listener wait, charge latency and successful throughput at matching clean rates. Reconcile the routed order records and all eight final group positions before interpreting results.

## Kafka order message size and compression

`component-event-order-codec` compares LZ4 and uncompressed producer batches on the seckill application. The `-reverse` variant starts uncompressed. Order and coupon producers retain their existing settings. Keep four activity partitions, three replicas, synchronous group commits, the original signing and acknowledgement policies, and the full buyer flow.

After draining, the runner checks the first batch header of each populated durable order log segment and compares partition lengths on all three brokers. Divide bytes per replica by the sum of the eight final offsets on this initially empty topic. The ratio includes warmup and any retries. Segment lengths do not measure network or physical device writes. Check costs at matched clean inputs and retain LZ4 unless the benefits warrant additional bytes.

## Gateway request headers

`component-event-headers` and its `-reverse` variant compare the original request rewrite with `mall.gateway.combine-trace-headers=true`. A clean inbound request receives a gateway-generated response trace immediately. The authentication filter propagates the same value in the existing request rewrite, including on public routes. Any inbound tracing header selects immediate cleanup. Identity, revocation, signing, quota, cookies and payment admission stay unchanged.

Verify the enabled gauge and deferred request count on each clean stage. The counter includes setup calls. Compare gateway CPU per confirmed charge and checkout latency. A deferred request may still be denied. Restore the original behavior by removing the override.

## Direct checkout token and auth verification

`component-event-crypto` and its `-reverse` variant compare the default JJWT and reflection paths with `mall.checkout.fast-crypto=true` on the gateway, order and coupon services. Direct HMAC-SHA256 compact quote contexts replace JJWT for short-lived quote proofs while retaining JWT fallback for rolling compatibility. The gateway verifies standard HMAC JWTs directly with thread-local MAC and SHA-256 instances and avoids decoding clean path segments without percent escapes. Duplicate submit checks cache resolved providers and method signatures while generating identical Redis keys.

Verify the fast-crypto gauges and direct verification counters on each clean stage. Compare per-service CPU, total CPU per confirmed payment, checkout P99, payment P99 and reconciliation across matched clean tiers. Remove the override to restore default behavior.

## Kafka polling and idle consumer reduction

`component-event-kafka-poll` and its `-reverse` variant keep `mall.checkout.fast-crypto=true` on both arms and compare default Kafka polling and idle consumer concurrency against a reduced-polling treatment: `mall.gateway.adaptive.kafka.skip-caught-up-offsets=true`, `mall.seckill.kafka-durable.skip-caught-up-lane-sync=true`, `mall.order.kafka.dlq-concurrency=1`, `mall.order.kafka.compatibility-workers=1`, `mall.seckill.kafka.cancel-concurrency=1`, and the 1 byte / 500 ms Redis wallet grant consumer fetch policy. Every active, compatibility, cancellation and dead-letter consumer group continues to cover all eight partitions.

Verify the offset-skip and fence-lane-skip gauges and counters on each clean stage. Compare three-broker Kafka CPU, application CPU per confirmed payment, checkout P99, payment P99 and full accounting conservation across matched clean tiers. Remove the overrides to restore default behavior.

## Pooled internal HTTP and direct order bind/capture checks

`component-event-order-fast` and its `-reverse` variant keep both the fast-crypto and Kafka polling reductions enabled on both arms and isolate three order-service hot-path optimizations: `mall.internal.http.pooled-client=true` (Java 17 `java.net.http.HttpClient` HTTP/1.1 persistent connection pool behind `FeignBlockingLoadBalancerClient`), `mall.order.coupon.direct-bind=true` (single-statement atomic guarded `UPDATE` with `total_amount` and `NOT EXISTS (local_channel_charge)` check, falling back to full locked classification on miss), and `mall.order.payment.cache-active-flag-check=true` (verify the single-database status-3 generated `active_flag` constraint once after startup before skipping repeated reads).

Verify the pooled client, direct bind and cached active-flag gauges and counters on each clean stage. Compare `apply-coupon` latency, `mall_internal_http:lockCoupon` latency, `seckill_order` SQL counts, per-service CPU, checkout/payment P99 and full accounting conservation across matched clean tiers. Remove the overrides to restore default behavior.

## Low-write Redis and guarded redemption reduction

`component-event-low-write` and its `-reverse` variant stack the fast-crypto, Kafka polling and order fast-path settings on both arms and isolate five redundant write/read reductions: `mall.submit.local-inflight=true` (local in-flight guard on `payWithReceipt`), `mall.order.coupon.local-inflight-submit=true` (dedicated scoped local in-flight guard on `applyCoupon`), `mall.coupon.redis-wallet.omit-unused-index-eviction=true` (skip unused ZSet invalidations under the direct-read Redis wallet trial), `mall.coupon.settlement.guarded-redemption=true` (direct guarded bulk updates on coupon redemption without prior settlement reads), and `mall.seckill.sales.fast-insert=true` (direct guarded sales update and batch contribution insert on durable admissions).

Verify local submit, scoped submit, omitted wallet eviction, guarded redemption and fast sales gauges and counters on each clean stage. Compare `bind_entry`/`bind_unlock`/`pay_entry`/`pay_unlock`, gateway `redis_decision`, coupon/seckill SQL counts, per-service CPU, checkout/payment P99 and full accounting conservation across matched clean tiers. Remove the overrides to restore default behavior.

## Lean consumer concurrency, background polling and outbox reuse

`component-event-lean-poll` and its `-reverse` variant stack the fast-crypto, Kafka polling, order fast-path and low-write settings on both arms and isolate consumer/poller convergence alongside outbox reuse and combined acknowledgments: `spring.kafka.listener.concurrency=1` on the coupon and seckill services (keeping full partition coverage across all groups while consolidating consumer threads and enlarging batch writes), `mall.order.kafka.isolated-concurrency=1`, `mall.order.payment.merchant-workers=1`, `mall.seckill.admission-poll-ms=2000`, `mall.order.outbox-poll-ms=500`, `mall.coupon.redis-wallet.recovery-ms=1000`, `mall.order.outbox-reuse-created-ack=true`, and `mall.order.outbox-combined-ack=true`.

Verify partition assignments for wallet, sales, merchant posting and coupon paid groups (`[2]`, `[16]`, `[8]`, `[8]` on treatment vs `[1, 1]`, `[4, 4, 4, 4]`, `[4, 4]`, `[4, 4]` on control) together with outbox reuse and combined-ack gauges on each clean stage. Compare three-broker Kafka CPU, `seckill_admission_receipt` and outbox SQL counts, commit counts, checkout/payment P99 and full accounting conservation across matched clean tiers. Remove the overrides to restore default behavior.

## Non-blocking async batching (outbox, redemption and sales)

`component-event-async-batch` and its `-reverse` variant keep buyer-facing concurrency fixed across both arms (`wallet [1, 1]`, `order-merchant-posting-v1 [4, 4]`, durable order `[1]*8`) while isolating batching on strictly non-blocking background paths: `mall.order.outbox-wake-delay-ms=100`, `mall.order.outbox-poll-ms=500`, `mall.order.outbox-combined-ack=true`, `mall.order.outbox-reuse-created-ack=true`, `mall.order.kafka.isolated-concurrency=1`, `mall.coupon.settlement.redemption-concurrency=1` with `100 ms / 8192 B` fetch batching, `mall.seckill.sales.concurrency=1` with `100 ms / 8192 B` fetch batching, `mall.seckill.admission-poll-ms=2000`, and `mall.coupon.redis-wallet.recovery-ms=1000`.

Verify buyer-facing assignments stay `[1, 1]` and `[4, 4]` while async `seckill-sold-counter-group` and `coupon-order-paid-group` converge to `[16]` and `[8]` with `fetch_wait_ms=100` gauges on treatment. Compare MySQL commit totals, `seckill_admission_receipt` and outbox SQL counts, three-broker Kafka CPU, checkout/payment P99 and full accounting conservation across matched clean tiers. Remove the overrides to restore default behavior.

## Lean broker polling and consumer convergence

`component-event-lean-broker` and its `-reverse` variant stack the fast-crypto, Kafka polling, order fast-path, low-write and non-blocking async-batch settings on both arms and isolate remaining Kafka broker polling overhead: `mall.order.kafka-durable.concurrency=4` (four durable order consumers covering all eight partitions with `subBatchPerPartition=true`), `spring.kafka.listener.concurrency=1` with dedicated `mall.coupon.redis-wallet.concurrency=2` on the coupon service (keeping buyer-facing `wallet [1, 1]` and `order-merchant-posting-v1 [4, 4]` fixed while halving the four idle coupon consumer groups), and 1 byte / 2,000 ms long-poll fetches on idle and low-traffic listeners (`order` compatibility/DLQ/isolated, `coupon` idle/wallet, and `seckill` cancel/isolation).

Verify buyer-facing `wallet [1, 1]`, `order-merchant-posting-v1 [4, 4]`, `coupon-order-paid-group [8]` and `seckill-sold-counter-group [16]` remain identical across arms while `order-kafka-durable-v1-group` converges from `[1]*8` to `[2, 2, 2, 2]` and idle coupon groups converge from `[4, 4]` to `[8]`. Compare three-broker Kafka CPU, idle consumer fetch rates, application CPU per paid order, checkout/payment P99 and full accounting conservation across matched clean tiers. Remove the overrides to restore default behavior.

## Merchant posting fetch

`component-event-merchant` and `component-event-merchant-reverse` vary only `mall.order.payment.merchant-fetch-wait-ms` between 0 and 64 in opposite orders. Zero inherits the original consumer settings. A positive override through 100 ms requires merged polls and a merchant batch limit above one. It requests at least 4 KiB per broker fetch until the broker wait expires. Scheduling and processing can add further delay. The bound applies to fetching, not the time to post.

Both arms retain per-buyer charge receipts, merchant status reads, two posting consumers, the 16-row transaction limit, synchronous offset commits and reconciliation after expiry. Check poll sizes, ledger inserts and commits per thousand distinct postings. Compare capture and posting tails separately. A lower commit count alone cannot establish a capacity gain. Set the wait to zero to restore inherited behavior.

## Capture under live checkout

`component-event-assist` and `component-event-assist-reverse` run guarded V2 debit for all buyers. The control uses single transactions. The other arm enables 16-row guarded capture batches with a second leader available when a full deferred prefix waits. Both retain the gateway, Redis submission guard, confirmed coupon and amount, 16-row asynchronous merchant posting, posting read and reconciliation. Neither the wallet nor order is prebuilt.

Verify the worker gauges, observed queue count, payment attempts, batches, committed rows, actual promotions and queue exit reasons in `live_capture`. Compare admitted and posted buyers, CPU cost per payment, SQL and timing at the same clean input. A batch of two is not evidence of a second leader. Zero promotions means this load cannot establish an assist effect. More than five percent queue bypass, a batch failure or interruption stops escalation in addition to existing checkout checks. Remove the experiment overrides to restore ordinary checkout.
