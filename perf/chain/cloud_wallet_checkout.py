import argparse
import os
import re
import secrets
from types import SimpleNamespace

import cloud_checkout as lab
import cloud_claims as claims
import cloud_direct_wallet as wallet
import cloud_expiry
import cloud_paths
from cloud_checkout import require


SUITE = 'component-wallet-checkout'
TRADE = 'component-wallet-trade'
P0 = 'component-wallet-p0'
TRADE_RATES = (10, 20, 40, 80, 160, 320)
P0_ARMS = ('control', 'p0')
P0_LANES = (1, 4, 8)
TOPIC_PARTITIONS = 8
ORDER_ASSIGNMENT = [1] * TOPIC_PARTITIONS
SALES_GROUP = 'seckill-sold-counter-group'
SALES_ASSIGNMENT = [4] * 4
WALLET_GROUP = 'coupon-wallet-grant-v1-group'
WALLET_ASSIGNMENT = [1, 1]
SALES_POLICIES = ('enforce', 'observe')
PROBES = ('allow', 'reject')
GATE_ROUTES = ('seckill-buy', 'seckill-read', 'coupon-claim', 'order-confirmed-pay')


def trade_schedule():
    return lab.boot_plan('smoke') + [('probe', rate, 30) for rate in TRADE_RATES]


def kafka_murmur2(data):
    length = len(data)
    multiplier = 0x5bd1e995
    state = (0x9747b28c ^ length) & 0xffffffff
    for offset in range(0, length & ~3, 4):
        word = (data[offset] | (data[offset + 1] << 8)
                | (data[offset + 2] << 16) | (data[offset + 3] << 24)) & 0xffffffff
        word = (word * multiplier) & 0xffffffff
        word = (word ^ (word >> 24)) & 0xffffffff
        word = (word * multiplier) & 0xffffffff
        state = (state * multiplier) & 0xffffffff
        state = (state ^ word) & 0xffffffff
    tail = length & 3
    base = length & ~3
    if tail == 3:
        state ^= data[base + 2] << 16
    if tail >= 2:
        state ^= data[base + 1] << 8
    if tail >= 1:
        state ^= data[base]
        state = (state * multiplier) & 0xffffffff
    state = (state ^ (state >> 13)) & 0xffffffff
    state = (state * multiplier) & 0xffffffff
    state = (state ^ (state >> 15)) & 0xffffffff
    return state


def activity_base_partition(activity_id, topic_partitions=TOPIC_PARTITIONS):
    require(re.fullmatch('[1-9][0-9]{0,18}', str(activity_id)) and topic_partitions >= 1,
            'Invalid activity partition identity')
    return (kafka_murmur2(str(activity_id).encode('utf8')) & 0x7fffffff) % topic_partitions


def expected_activity_partitions(activity_id, lanes, topic_partitions=TOPIC_PARTITIONS):
    require(lanes in P0_LANES and lanes <= topic_partitions, 'Unsupported activity partition width')
    base = activity_base_partition(activity_id, topic_partitions)
    return base, [(base + lane) % topic_partitions for lane in range(lanes)]


def verify_partition_records(rows, activity_id, first, planned, lanes, complete, topic_partitions=TOPIC_PARTITIONS):
    base, expected = expected_activity_partitions(activity_id, lanes, topic_partitions)
    expected_set = set(expected)
    counts = {partition: 0 for partition in expected}
    seen_users = set()
    seen_coords = set()
    for user_id, partition, offset, slot, bucket in rows:
        require(first <= user_id < first + planned and user_id not in seen_users,
                'Unexpected buyer in durable order records')
        seen_users.add(user_id)
        require(0 <= partition < topic_partitions and offset >= 0 and (partition, offset) not in seen_coords,
                'Duplicate or invalid Kafka coordinate in durable order records')
        seen_coords.add((partition, offset))
        lane = 0 if lanes == 1 else user_id % lanes
        target = (base + lane) % topic_partitions
        require(partition == target and partition in expected_set,
                'Order record routed to unexpected Kafka partition')
        require(slot >= 1 and (lanes == 1 or (slot - 1) % lanes == lane),
                'Order allocation slot does not match buyer partition lane')
        require(bucket >= 0 and bucket % lanes == lane,
                'Order stock bucket does not match buyer partition lane')
        counts[partition] += 1
    observed = sorted(p for p, count in counts.items() if count > 0)
    if complete:
        require(len(rows) == planned and len(observed) == min(lanes, planned),
                'Activity partitions were not fully exercised on a completed stage')
    return dict(activity_partitions=lanes, topic_partitions=topic_partitions, base_partition=base,
                expected_partitions=sorted(expected), observed_partitions=observed,
                counts_by_partition={str(p): counts[p] for p in sorted(expected)},
                verified_records=len(rows))


def require_mode():
    lab.check_host()
    require(os.getenv('SUITE') in (SUITE, TRADE, P0) and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
            and os.getenv('CHECKOUT_SECOND_STACK') == 'false' and not lab.SECOND_STACK
            and not os.getenv('CLAIM_DIRECT') and not os.getenv('CHECKOUT_ROUTE'),
            'Protected Redis wallet checkout requires its own hosted smoke stack')


def resolve_run(lanes):
    suite = os.getenv('SUITE')
    arm = os.getenv('WALLET_P0_ARM', '')
    if suite == P0:
        require(arm in P0_ARMS, 'P0 wallet checkout requires an explicit control or p0 arm')
        if arm == 'control':
            require(lanes == 1, 'P0 control arm must run on a single activity partition')
        else:
            require(lanes in P0_LANES, 'P0 treatment arms only support 1, 4, or 8 activity partitions')
        return suite, arm, True
    require(suite in (SUITE, TRADE) and lanes == 1 and arm in ('', 'control'),
            'Only the protected single-lane smoke schedule is supported')
    return suite, 'control', suite == TRADE


def read_int_metric(payload, name, *tags, message='Missing counter'):
    reading = lab.value(payload, name, *tags)
    require(reading is not None and reading >= 0 and reading.is_integer(), message)
    return int(reading)


def sales_policy_active(payload, sales_policy):
    require(sales_policy in SALES_POLICIES, 'Unsupported sales policy')
    other = 'observe' if sales_policy == 'enforce' else 'enforce'
    return (lab.value(payload, 'mall_gateway_adaptive_kafka_sales_policy', f'mode="{sales_policy}"') == 1
            and lab.value(payload, 'mall_gateway_adaptive_kafka_sales_policy', f'mode="{other}"') is None)


def partition_gauges(order_payload, seckill_payload, lanes):
    readings = dict(
        order_activity_partitions=lab.value(order_payload, 'mall_order_kafka_durable_activity_partitions'),
        order_topic_partitions=lab.value(order_payload, 'mall_order_kafka_durable_topic_partitions'),
        seckill_activity_partitions=lab.value(seckill_payload, 'mall_seckill_kafka_durable_activity_partitions'),
        seckill_topic_partitions=lab.value(seckill_payload, 'mall_seckill_kafka_durable_topic_partitions'),
    )
    matched = (readings['order_activity_partitions'] == lanes
               and readings['seckill_activity_partitions'] == lanes
               and readings['order_topic_partitions'] == TOPIC_PARTITIONS
               and readings['seckill_topic_partitions'] == TOPIC_PARTITIONS)
    return matched, {k: None if v is None else int(v) for k, v in readings.items()}


PAYMENT_RESERVE_METRIC = 'mall_gateway_payment_reserve_used_total'


def payment_reserve_evidence(delta):
    if 'payment_reserve_used' not in delta:
        return dict(delta=None, present=False, triggered=None, status='missing')
    used = delta['payment_reserve_used']
    require(type(used) is int and used >= 0, 'Invalid payment reserve delta')
    triggered = used > 0
    return dict(delta=used, present=True, triggered=triggered,
                status='triggered' if triggered else 'not_triggered')


def gateway_evidence(row, payment_priority, sales_policy, p0=False):
    delta = row['delta']
    samples = row.get('admission_samples') or []
    rejections = {route: dict(concurrency=delta[route + '_concurrency'], backlog=delta[route + '_backlog'])
                  for route in GATE_ROUTES}
    if payment_priority == 'enforce':
        for route in ('seckill-buy', 'coupon-claim'):
            rejections[route]['payment_pressure'] = delta[route + '_priority_shed']
            rejections[route]['payment_pressure_observed'] = delta[route + '_priority_observed']
        shed_total = sum(delta[route + '_priority_shed'] for route in ('seckill-buy', 'coupon-claim'))
        observed_total = sum(delta[route + '_priority_observed'] for route in ('seckill-buy', 'coupon-claim'))
        require(observed_total == 0, 'Enforced payment priority must not record shadow observations')
    else:
        for route in ('seckill-buy', 'coupon-claim'):
            rejections[route]['payment_pressure'] = 0
            rejections[route]['payment_pressure_observed'] = 0
        shed_total = 0
        observed_total = 0
    backlog_blocks = {reason: delta['blocked_' + reason] for reason in lab.BLOCK_CAUSES}
    backlog_blocks['probes_allow'] = delta['kafka_probes_allow']
    backlog_blocks['probes_reject'] = delta['kafka_probes_reject']
    if sales_policy == 'observe':
        require(backlog_blocks['sales_overdue'] == 0 and backlog_blocks['sales_uncovered'] == 0,
                'Sales observe policy must not block admission on sales lag')
    saturation = {
        'seckill-buy_route': delta['seckill-buy_saturated_route'],
        'seckill-buy_activity': delta['seckill-buy_saturated_activity'],
        'coupon-claim_route': delta['coupon-claim_saturated_route'],
        'order-confirmed-pay_route': delta['order-confirmed-pay_saturated_route'],
    }
    if 'activity_denied_local' in delta:
        saturation['seckill-buy_activity_causes'] = cloud_paths.activity_totals(row)
    shares = [sample['intake_percent'] for sample in samples if 'intake_percent' in sample]
    sales_lags = [sample['sales'] for sample in samples if isinstance(sample.get('sales'), (int, float))]
    payment_protection = dict(
        mode=payment_priority,
        min_intake_percent=min(shares) if shares else None,
        intake_shed_total=shed_total,
        intake_observed_total=observed_total,
        pay_concurrency_rejected=delta['order-confirmed-pay_concurrency'],
        pay_route_saturated=delta['order-confirmed-pay_saturated_route'],
    )
    if p0:
        reserve = payment_reserve_evidence(delta)
        payment_protection.update(
            payment_reserve_used_delta=reserve['delta'],
            payment_reserve_metric_present=reserve['present'],
            payment_reserve_triggered=reserve['triggered'],
            payment_reserve_status=reserve['status'],
            protection_triggered=(shed_total > 0) or (reserve['triggered'] is True),
        )
    return dict(
        rejections=rejections,
        backlog_blocks=backlog_blocks,
        saturation=saturation,
        result_503=row.get('result_503'),
        payment_protection=payment_protection,
        delivery_lag=dict(
            sales_policy=sales_policy,
            order_lag_peak=row.get('lag_peak'),
            sales_lag_peak=max(sales_lags) if sales_lags else None,
            order_overdue_samples=sum(sample.get('order_ready') is False for sample in samples),
            sales_overdue_samples=sum(sample.get('sales_ready') is False for sample in samples),
        ),
    )


def notification_evidence(row, trade):
    delta = row['delta']
    requests = row.get('requests') or {}
    coupon = dict(
        direct=delta['delivery_direct'],
        notified=delta['delivery_notified'],
        timeout=delta['delivery_timeout'],
        receipt_reads=requests.get('receipt', 0),
        signals={reason: delta['signal_' + reason] for reason in lab.SIGNAL_REASONS},
    )
    evidence = dict(coupon=coupon)
    if trade:
        outcomes = {key: delta['first_signal_' + key] for key in ('direct', 'signalled', 'timeout', 'skipped')}
        extended = {key: delta['first_extended_' + key] for key in ('selected', 'granted', 'timeout')}
        result_reads = requests.get('result', 0)
        require(min(outcomes.values()) >= 0
                and 0 <= extended['timeout'] <= extended['granted'] <= extended['selected'] <= result_reads
                and sum(outcomes.values()) <= extended['selected']
                and extended['timeout'] <= outcomes['timeout'],
                'Mismatched order creation notification counters')
        if row['audit_passed']:
            require(sum(outcomes.values()) == extended['selected']
                    and extended['selected'] >= row['paid'],
                    'Incomplete order creation notification coverage')
            if row['kind'] == 'probe':
                require(extended['selected'] > 0, 'Order creation notification was never exercised')
        evidence['order'] = dict(**outcomes, extended=extended, result_reads=result_reads,
                                 admission_reads=requests.get('admission', 0))
        evidence['posting'] = dict(
            direct=delta['read_direct'],
            notified=delta['read_notified'],
            timeout=delta['read_timeout'],
            payment_lookups=requests.get('payment_lookup', 0),
        )
    return evidence


def arrival_evidence(row):
    evidence = dict(
        planned=row.get('planned'),
        launched=row.get('launched'),
        paid=row.get('paid'),
        verified_payments=row.get('verified_payments'),
        posted_without_client_confirmation=row.get('posted_without_client_confirmation'),
        posted_without_capture_receipt=row.get('posted_without_capture_receipt'),
        captured_without_posting_observation=row.get('captured_without_posting_observation'),
        redis_grants=row.get('redis_grants'),
        wallet_rows=row.get('wallet_rows'),
        pending_grants=row.get('pending_grants'),
        redis_remaining=row.get('redis_remaining'),
        settlement_states=row.get('settlement_states'),
        closing_inventory=row.get('closing_inventory'),
        final_counts=row.get('final_counts'),
    )
    if 'parallel_ready' in row:
        evidence['parallel_ready'] = row['parallel_ready']
    if 'unpaid_recovery' in row:
        evidence['unpaid_recovery'] = row['unpaid_recovery']
    if 'buyer_outcomes' in row:
        evidence['buyer_outcomes'] = row['buyer_outcomes']
    return evidence


class WalletCheckout(lab.Runner):
    redis_issuance = True

    def __init__(self, stack, lanes, mode):
        require_mode()
        require(mode == 'smoke', 'Only the protected smoke base schedule is supported')
        suite, arm, trade = resolve_run(lanes)
        super().__init__(stack, lanes, mode)
        self.trade = trade
        self.arm = arm
        self.observe_evidence = True
        p0_treatment = suite == P0 and arm == 'p0'
        self.previous_quote_lookup = None
        self.data.update(
            experiment=suite,
            arm=arm,
            await_delivery=True,
            payment_priority='enforce' if p0_treatment else 'off',
            sales_policy='observe' if p0_treatment else 'enforce',
            fast_order_recheck=p0_treatment,
        )
        if self.is_trade():
            self.context_key = secrets.token_hex(32)
            self.measure_stages = True
            self.data.update(first_coupon_read_ms=400, await_posting=True, merge_merchant_poll=True,
                             focused_quote=True, quote_context=True, combined_binding=True, identity_reuse=True,
                             combined_quota=True, outbox_wake_delay_ms=25)

    def is_trade(self):
        return getattr(self, 'data', {}).get('experiment') in (TRADE, P0)

    def is_p0(self):
        return getattr(self, 'data', {}).get('experiment') == P0

    def is_p0_treatment(self):
        return self.is_p0() and getattr(self, 'data', {}).get('arm') == 'p0'

    def run(self):
        try:
            super().run()
        finally:
            stages = self.data['stages']
            if self.is_trade() and stages and all(s.get('expiry_confirmed') for s in stages):
                cloud_expiry.observe_returns(self)
                for row in stages:
                    row['buyer_outcomes'] = cloud_paths.buyer_outcomes(self.sql, row)
                    row['arrival_evidence'] = arrival_evidence(row)
                self.save()

    def schedule(self):
        return trade_schedule() if self.is_trade() else super().schedule()

    def dependencies(self):
        super().dependencies()
        cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw', 'CONFIG']
        require(lab.execute([*cli, 'SET', 'appendfsync', 'always']) == 'OK'
                and lab.execute([*cli, 'GET', 'appendfsync']).splitlines() == ['appendfsync', 'always'],
                'Redis wallet requires synchronous AOF')
        self.data['durability']['redis'] = 'AOF always'
        self.sql((lab.ROOT / 'perf/chain/redis-wallet.sql').read_text(encoding='utf8'))

    def launch(self):
        super().launch()
        seckill = lab.fetch(self.ports['seckill'], 'prometheus')
        coupon = lab.fetch(self.ports['coupon'], 'prometheus')
        self.data['observed_limits'] = {
            'buy': cloud_paths.local_rule(seckill, 'mall_seckill_local', 'qps'),
            'claim': cloud_paths.local_rule(coupon, 'mall_coupon_claim_local', 'limit'),
        }
        self.save()

    def service_environment(self, service):
        env = super().service_environment(service)
        if self.is_trade() and service in ('coupon', 'seckill'):
            env = dict(env, MALL_QUOTE_CONTEXT_KEY=self.context_key)
        if service != 'coupon':
            return env
        return env | {k: os.environ[k] for k in ('GITHUB_ACTIONS', 'RUNNER_ENVIRONMENT')} | dict(KAFKA_CONCURRENCY='2')

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if service == 'gateway':
            options += [
                '--mall.gateway.payment-priority.mode=' + self.data['payment_priority'],
                '--mall.gateway.adaptive.kafka.sales-policy=' + self.data['sales_policy'],
            ]
        if self.is_trade():
            if service in ('coupon', 'seckill'):
                options.append('--mall.checkout.quote-context.enabled=true')
            if service in ('coupon', 'seckill', 'order'):
                options.append('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true')
            if service == 'gateway':
                options += ['--mall.gateway.combined-quota.enabled=true', '--mall.gateway.identity-cache.enabled=true']
            if service == 'coupon':
                options.append('--mall.coupon.lock.combined-prefetch=true')
            if service == 'seckill':
                options += ['--mall.seckill.result.await-creation=true', '--mall.seckill.result.extended-wait-percent=100']
            if service == 'order':
                options += ['--mall.order.coupon.guarded-bind=true',
                            f"--mall.order.outbox-wake-delay-ms={self.data.get('outbox_wake_delay_ms', 25)}"]
                options[options.index('--mall.order.payment.merchant-batch-size=8')] = '--mall.order.payment.merchant-batch-size=16'
        if service == 'coupon':
            options[options.index('--spring.profiles.active=dev')] = '--spring.profiles.active=dev,redis-wallet-trial'
            options.extend(['--mall.coupon.redis-wallet.kafka=true', '--mall.coupon.redis-wallet.partitions=2'])
        return options

    def driver_environment(self):
        env = super().driver_environment()
        if self.is_trade():
            env['CHECKOUT_QUOTE_CONTEXT'] = 'true'
        if self.data.get('fast_order_recheck'):
            env['CHECKOUT_FAST_ORDER_RECHECK'] = 'true'
        keys = ('RUNNER_OS', 'RUNNER_ENVIRONMENT', 'GITHUB_EVENT_NAME')
        driver_suite = TRADE if self.is_trade() else os.environ['SUITE']
        return env | {k: os.environ[k] for k in keys} | dict(SUITE=driver_suite, CHECKOUT_REDIS_ISSUANCE='true')

    def expected_wallet_assignment(self):
        return WALLET_ASSIGNMENT

    def expected_order_assignment(self):
        return ORDER_ASSIGNMENT

    def expected_sales_assignment(self):
        return SALES_ASSIGNMENT

    def ready(self):
        if not super().ready():
            return False
        coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        order = lab.fetch(lab.PORTS['order'], 'prometheus')
        seckill = lab.fetch(lab.PORTS['seckill'], 'prometheus')
        gateway = lab.fetch(lab.PORTS['gateway'], 'prometheus')
        self.data['wallet_assignment'] = lab.assignments(coupon, WALLET_GROUP)
        self.data['order_assignment'] = lab.order_assignment(order)
        self.data['sales_assignment'] = lab.assignments(seckill, SALES_GROUP)
        matched_partitions, gauges = partition_gauges(order, seckill, self.lanes)
        self.data['partition_config'] = gauges
        expected_priority = lab.PRIORITY_MODES[self.data['payment_priority']]
        extra = dict(
            wallet_assignments=int(self.data['wallet_assignment'] == self.expected_wallet_assignment()),
            order_assignments=int(self.data['order_assignment'] == self.expected_order_assignment()),
            sales_assignments=int(self.data['sales_assignment'] == self.expected_sales_assignment()),
            partitions=int(matched_partitions),
            order_covered=lab.value(gateway, 'mall_gateway_delivery_covered', f'group="{lab.GROUP}"'),
            sales_covered=lab.value(gateway, 'mall_gateway_delivery_covered', f'group="{SALES_GROUP}"'),
            kafka_policy=lab.value(gateway, 'mall_gateway_adaptive_kafka_policy', 'mode="progressive"'),
            sales_policy=int(sales_policy_active(gateway, self.data['sales_policy'])),
            payment_priority=int(lab.value(gateway, 'mall_gateway_payment_priority_mode') == expected_priority),
        )
        self.data['guards'].update(extra)
        return all(value == 1 for value in extra.values())

    def delivery_sample(self, elapsed=None):
        gauge = lab.fetch(lab.PORTS['gateway'], 'prometheus')
        lag = lab.value(gauge, 'mall_gateway_adaptive_kafka_lag')
        sample = lab.sample_routes(gauge, elapsed) if elapsed is not None else {}
        order_ready = lab.value(gauge, 'mall_gateway_delivery_ready', f'group="{lab.GROUP}"')
        sales_ready = lab.value(gauge, 'mall_gateway_delivery_ready', f'group="{SALES_GROUP}"')
        order_covered = lab.value(gauge, 'mall_gateway_delivery_covered', f'group="{lab.GROUP}"')
        sales_covered = lab.value(gauge, 'mall_gateway_delivery_covered', f'group="{SALES_GROUP}"')
        sales_lag = lab.value(gauge, 'mall_gateway_delivery_lag', f'group="{SALES_GROUP}"')
        admitting = lab.value(gauge, 'mall_gateway_adaptive_kafka_admitting')
        require(all(v in (0, 1) for v in (order_ready, sales_ready, order_covered, sales_covered, admitting)),
                'Missing protected consumer observation')
        if elapsed is not None and self.is_trade():
            sample['last_activity_denial'] = cloud_paths.activity_snapshot(gauge)
        enforce_sales = self.data['sales_policy'] == 'enforce'
        if lag is None or lag < 0 or not order_covered or (enforce_sales and (sales_lag is None or sales_lag < 0 or not sales_covered)):
            if elapsed is not None:
                sample.update(order_covered=bool(order_covered), sales_covered=bool(sales_covered),
                              order_ready=bool(order_ready), sales_ready=bool(sales_ready),
                              admitting=bool(admitting))
            return None, sample
        if elapsed is not None:
            sample.update(
                orders=int(lag),
                sales=int(sales_lag) if sales_lag is not None and sales_lag >= 0 else None,
                order_ready=bool(order_ready),
                sales_ready=bool(sales_ready),
                order_covered=bool(order_covered),
                sales_covered=bool(sales_covered),
                admitting=bool(admitting),
            )
        return lag, sample

    def read_timers(self):
        snapshot = super().read_timers()
        if self.is_trade():
            timers = snapshot['coupon']
            previous = self.previous_quote_lookup
            name = 'mall_internal_http:mall-order-service:getOrder:200'
            if name not in timers:
                require(previous is None, 'Lost quote lookup timer')
                timers[name] = dict(count=0, sum=0)
            else:
                current = timers[name]
                require(all(k in current and current[k] >= (previous[k] if previous else 0) for k in ('count', 'sum'))
                        and int(current['count']) == current['count'], 'Incomplete or reset quote lookup timer')
                self.previous_quote_lookup = current.copy()
        return snapshot

    def observed_gateway_counters(self, payload):
        require(lab.value(payload, 'mall_gateway_adaptive_kafka_policy', 'mode="progressive"') == 1,
                'Unexpected gateway backlog policy')
        require(sales_policy_active(payload, self.data['sales_policy']), 'Unexpected gateway sales policy')
        counts = {
            'kafka_probes_' + decision: read_int_metric(
                payload, 'mall_gateway_adaptive_kafka_probes_total', f'decision="{decision}"', 'mode="progressive"',
                message='Missing gateway backlog probe counter')
            for decision in PROBES
        }
        if self.is_trade():
            counts.update(cloud_paths.activity_counters(payload))
            require(lab.value(payload, 'mall_gateway_identity_cache_enabled') == 1, 'Unexpected identity reuse setting')
            for metric in ('hits', 'misses'):
                counts['identity_' + metric] = read_int_metric(
                    payload, 'mall_gateway_identity_cache_' + metric + '_total', message='Missing identity counter')
            require(lab.value(payload, 'mall_gateway_quota_combined_enabled') == 1, 'Unexpected combined quota setting')
            for metric in ('checked', 'reused'):
                counts['quota_combined_' + metric] = read_int_metric(
                    payload, 'mall_gateway_quota_combined_' + metric + '_total', message='Missing combined quota counter')
        if self.is_p0():
            reserve = lab.value(payload, PAYMENT_RESERVE_METRIC)
            if reserve is not None:
                require(reserve >= 0 and reserve.is_integer(), 'Invalid payment reserve counter')
                counts['payment_reserve_used'] = int(reserve)
        return counts

    def observed_coupon_counters(self, payload):
        counters = {'redis_' + k: lab.value(payload, 'mall_coupon_redis_wallet_total', f'operation="{k}"') or 0
                    for k in wallet.QUEUE_METRICS}
        if self.is_trade():
            require(lab.value(payload, 'mall_coupon_lock_combined_prefetch') == 1, 'Unexpected coupon prefetch setting')
            counters.update(cloud_paths.quote_counters(payload, True, ('used', 'fallback')))
            counters.update(cloud_paths.binding_lookups(payload))
            counters.update(cloud_paths.claim_pressure(payload))
        return counters

    def observed_order_counters(self, payload):
        require(lab.value(payload, 'mall_order_kafka_durable_activity_partitions') == self.lanes
                and lab.value(payload, 'mall_order_kafka_durable_topic_partitions') == TOPIC_PARTITIONS,
                'Unexpected order activity partition setting')
        require(lab.order_assignment(payload) == self.expected_order_assignment(), 'Order partition assignments changed')
        if self.is_trade():
            require(lab.value(payload, 'mall_order_payment_merchant_batch_limit') == 16, 'Wrong merchant batch limit')
            delay = self.data.get('outbox_wake_delay_ms', 25)
            require(lab.value(payload, 'mall_order_outbox_wake_delay_ms') == delay, 'Wrong outbox wake delay')
            require(lab.value(payload, 'mall_order_coupon_bind_guarded') == 1, 'Unexpected guarded coupon setting')
        return {}

    def counters(self):
        counts = super().counters()
        seckill = lab.fetch(lab.PORTS['seckill'], 'prometheus')
        require(lab.value(seckill, 'mall_seckill_kafka_durable_activity_partitions') == self.lanes
                and lab.value(seckill, 'mall_seckill_kafka_durable_topic_partitions') == TOPIC_PARTITIONS,
                'Unexpected seckill activity partition setting')
        require(lab.assignments(seckill, SALES_GROUP) == self.expected_sales_assignment(),
                'Sales partition assignments changed')
        if self.is_trade():
            counts.update(cloud_paths.quote_counters(seckill, True, ('issued',)))
            counts.update(cloud_paths.first_signal_counters(seckill))
        return counts

    def check_partitions(self, row, complete):
        act = row['activity']
        require(re.fullmatch('[1-9][0-9]{0,18}', str(act)), 'Invalid activity partition query')
        raw = self.sql(f"""
            SELECT user_id, kafka_partition, kafka_offset, allocation_slot, stock_bucket
            FROM mall_order.seckill_kafka_durable_record
            WHERE activity_id={act}
        """)
        rows = [tuple(map(int, line.split())) for line in raw.splitlines() if line.strip()]
        return verify_partition_records(rows, act, row['first'], row['planned'], self.lanes, complete)

    def check_wallet(self, row, receipts):
        total = row['planned']
        expected = {int(item[0]): int(item[2]) for item in receipts}
        partial = row.get('paid', total) < total and row.get('status') == 'incomplete'
        require(len(receipts) == len(expected) == row.get('paid', total)
                and (partial or len(receipts) == total), 'Missing original checkout identities')
        template = wallet.identity(row['template'])
        snapshot = claims.ClaimRunner.template_evidence(self, template)
        _, proof = wallet.redis_wallet_evidence(self, snapshot, template, total, expected,
                                               row['first'], total, checkout=True, include_unused=partial)
        issued = row['final_counts']['wallet'] if partial else total
        require(proof['redis_grants'] == proof['wallet_rows'] == issued and not proof['pending_grants']
                and proof['redis_remaining'] == total - issued, 'Redis grants do not match the checkout cohort')
        row.update(proof)

    def inventory(self, row, receipts):
        if not super().inventory(row, receipts):
            return False
        self.check_wallet(row, receipts)
        return True

    def collect_stage_evidence(self, row):
        row['partition_evidence'] = self.check_partitions(row, complete=row['audit_passed'])
        row['gateway_evidence'] = gateway_evidence(
            row, self.data['payment_priority'], self.data['sales_policy'], p0=self.is_p0())
        if self.is_p0():
            row['payment_reserve_used'] = payment_reserve_evidence(row['delta'])
        row['notification_evidence'] = notification_evidence(row, self.is_trade())
        row['arrival_evidence'] = arrival_evidence(row)
        if self.is_trade():
            cloud_paths.check_ready_split(row)
            row['quote_path'] = cloud_paths.check_quote_path(row, True)

    def measure(self, index, kind, rate, seconds):
        row = super().measure(index, kind, rate, seconds)
        if getattr(self, 'observe_evidence', False):
            self.collect_stage_evidence(row)
            self.save()
        if row.get('status') == 'incomplete' and self.is_trade():
            require(row['template_closed'], 'Failed to stop new grants on an incomplete stage')
            return row
        require(row['audit_passed'] and row['template_closed'] and row['paid'] == row['planned'],
                'Unreconciled checkout for the Kafka wallet')
        wallet.verify_queue(row, True)
        return row

    def closed(self, row):
        if not super().closed(row):
            return False
        self.check_wallet(row, self.expected_receipts[row['activity']])
        wallet.verify_queue(row, True)
        row['partition_evidence'] = self.check_partitions(row, complete=row['audit_passed'])
        row['arrival_evidence'] = arrival_evidence(row)
        print('Wallet checkout verified', {key: row[key] for key in
              ('kind', 'planned', 'paid', 'verified_payments', 'redis_grants', 'wallet_rows', 'pending_grants',
               'redis_remaining', 'settlement_states', 'final_counts', 'partition_evidence')}, flush=True)
        return True


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--lanes', type=int, choices=P0_LANES, default=1)
    return parser.parse_args(argv)


if __name__ == '__main__':
    args = parse_args()
    lab.run_checkout(SimpleNamespace(lanes=args.lanes, mode='smoke'), WalletCheckout)
