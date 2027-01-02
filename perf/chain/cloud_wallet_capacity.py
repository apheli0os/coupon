import os
import secrets
import time
from types import SimpleNamespace

import cloud_checkout as lab
import cloud_expiry
import cloud_paths
import cloud_wallet_checkout as wallet_checkout
import cloud_wallet_cost as cost
from cloud_checkout import require


CAPACITY = 'component-wallet-capacity'
EVENT_PAIR = 'component-event-batch'
ACK_PAIR = 'component-event-ack'
IDLE_PAIR = 'component-event-idle'
CREATED_PAIR = 'component-event-created'
INTAKE_PAIR = 'component-event-intake'
JIT_PAIR = 'component-event-jit'
CPU_SAMPLE = 'component-event-cpu'
COUPON_FETCH = ('component-event-coupon-fetch', 'component-event-coupon-reverse')
WALLET_FETCH = ('component-event-wallet-fetch', 'component-event-wallet-reverse')
FETCH_PAIRS = (*COUPON_FETCH, *WALLET_FETCH)
DEBIT_PAIRS = ('component-event-debit', 'component-event-debit-reverse')
HOLD_PAIRS = ('component-event-hold', 'component-event-hold-reverse')
SUBMIT_PAIRS = ('component-event-submit', 'component-event-submit-reverse')
INDEX_PAIRS = ('component-event-index', 'component-event-index-reverse')
SHARE_PAIRS = ('component-event-share', 'component-event-share-reverse')
COMPAT_PAIRS = ('component-event-compat', 'component-event-compat-reverse')
ASSIST_PAIRS = ('component-event-assist', 'component-event-assist-reverse')
BROKER_PAIRS = ('component-event-broker', 'component-event-broker-reverse')
ORDER_FETCH = ('component-event-order-fetch', 'component-event-order-fetch-reverse')
ORDER_OFFSET = ('component-event-order-offset', 'component-event-order-offset-reverse')
ORDER_WIDTH = ('component-event-order-one', 'component-event-order-one-reverse')
ORDER_CODEC = ('component-event-order-codec', 'component-event-order-codec-reverse')
ORDER_PAIRS = (*ORDER_FETCH, *ORDER_OFFSET, *ORDER_WIDTH, *ORDER_CODEC)
MERCHANT_PAIRS = ('component-event-merchant', 'component-event-merchant-reverse')
HEADER_PAIRS = ('component-event-headers', 'component-event-headers-reverse')
CRYPTO_PAIRS = ('component-event-crypto', 'component-event-crypto-reverse')
KAFKA_POLL_PAIRS = ('component-event-kafka-poll', 'component-event-kafka-poll-reverse')
ORDER_FAST_PAIRS = ('component-event-order-fast', 'component-event-order-fast-reverse')
LOW_WRITE_PAIRS = ('component-event-low-write', 'component-event-low-write-reverse')
LEAN_POLL_PAIRS = ('component-event-lean-poll', 'component-event-lean-poll-reverse')
ASYNC_BATCH_PAIRS = ('component-event-async-batch', 'component-event-async-batch-reverse')
LEAN_BROKER_PAIRS = ('component-event-lean-broker', 'component-event-lean-broker-reverse')
IDLE_CONVERGE_PAIRS = ('component-event-idle-converge', 'component-event-idle-converge-reverse')
LOCAL_QUOTA_PAIRS = ('component-event-local-quota', 'component-event-local-quota-reverse')
PAYMENT_PAIRS = (*DEBIT_PAIRS, *HOLD_PAIRS, *SUBMIT_PAIRS, *INDEX_PAIRS, *SHARE_PAIRS, *COMPAT_PAIRS,
                 *ASSIST_PAIRS, *BROKER_PAIRS, *ORDER_PAIRS, *MERCHANT_PAIRS, *HEADER_PAIRS, *CRYPTO_PAIRS,
                 *KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS,
                 *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)
CAPACITY_LANES = cost.COST_LANES
CAPACITY_RATES = wallet_checkout.TRADE_RATES
BATCH_PROFILES = ('baseline', 'batch')


def capacity_schedule():
    return wallet_checkout.trade_schedule()


def resolve_batch_profile():
    raw = os.getenv('CHECKOUT_BATCH_PROFILE')
    if raw is None or raw == '':
        return 'baseline'
    require(raw in BATCH_PROFILES, 'Unsupported checkout batch profile')
    return raw


def batch_profile_options(profile, service):
    require(profile in (*BATCH_PROFILES, 'ack', 'idle', 'reuse', 'early', 'tiered', 'long', 'guarded', 'hold',
                        'local', 'omit', 'shared', 'compact', 'assist', 'broker-c1', 'fill', 'offset', 'singlelane',
                        'merchant', 'uncompressed', 'headers', 'crypto', 'kafkapoll', 'orderfast', 'lowwrite',
                        'leanpoll', 'asyncbatch', 'leanbroker', 'idleconverge', 'localquota'),
            'Unsupported checkout batch profile')
    if service == 'order':
        return ['--mall.order.outbox-combined-ack=' + str(profile in ('batch', 'ack', 'leanpoll', 'asyncbatch', 'leanbroker', 'idleconverge', 'localquota')).lower()]
    if service == 'seckill':
        return ['--mall.seckill.sales.fast-insert=' + str(profile in ('batch', 'lowwrite', 'leanpoll', 'asyncbatch', 'leanbroker', 'idleconverge', 'localquota')).lower()]
    return []


def require_mode(suite=CAPACITY):
    lab.check_host()
    mode = os.getenv('MODE')
    result_read = os.getenv('CHECKOUT_RESULT_READ')
    require(suite in (CAPACITY, EVENT_PAIR, ACK_PAIR, IDLE_PAIR, CREATED_PAIR, INTAKE_PAIR, JIT_PAIR,
                      CPU_SAMPLE, *FETCH_PAIRS, *PAYMENT_PAIRS)
            and os.getenv('SUITE') == suite
            and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
            and (mode is None or mode == '' or mode == 'smoke')
            and os.getenv('CHECKOUT_SECOND_STACK') == 'false' and not lab.SECOND_STACK
            and not os.getenv('CLAIM_DIRECT') and not os.getenv('CHECKOUT_ROUTE')
            and not os.getenv('WALLET_P0_ARM') and not os.getenv('CHECKOUT_COST_CASE')
            and (result_read is None or result_read == '' or result_read == 'committed'),
            'Protected wallet capacity staircase requires its own hosted smoke stack')
    resolve_batch_profile()


def committed_read_evidence(row):
    delta = row.get('delta') or {}
    selected = delta.get('owner_first_extended_selected')
    seckill_timers = (row.get('timers') or {}).get('seckill') or {}
    relay_entries = [
        entry for key, entry in seckill_timers.items()
        if isinstance(key, str) and key.startswith('mall_internal_http:mall-order-service:findByActivity:')
    ]
    relay_valid = all(isinstance(entry, dict) and type(entry.get('count')) is int and entry['count'] >= 0
                      for entry in relay_entries)
    relay_200_entry = seckill_timers.get('mall_internal_http:mall-order-service:findByActivity:200')
    relay_200 = relay_200_entry.get('count') if isinstance(relay_200_entry, dict) else 0
    relay_all = sum(entry['count'] for entry in relay_entries) if relay_valid else None
    result_reads = (row.get('requests') or {}).get('result', 0)
    paid = row.get('paid', 0)
    complete = (
        type(selected) is int and selected >= 0
        and type(paid) is int and paid > 0
        and type(result_reads) is int and result_reads >= paid
        and relay_valid
        and type(relay_200) is int and relay_200 >= 0
        and relay_all == relay_200
        and selected >= paid
        and selected + relay_200 == result_reads
    )
    return dict(
        result_read='committed',
        owner_result_reads=selected,
        relay_result_rpc=relay_200,
        relay_result_rpc_total=relay_all,
        result_requests=result_reads,
        complete=complete,
    )


def has_backlog_blocks(row):
    blocks = (row.get('gateway_evidence') or {}).get('backlog_blocks') or {}
    return any(blocks.get(cause, 0) > 0 for cause in lab.BLOCK_CAUSES)


def has_order_overdue(row):
    delivery = (row.get('gateway_evidence') or {}).get('delivery_lag') or {}
    return bool(row.get('delivery_overdue_samples')) or (delivery.get('order_overdue_samples') or 0) > 0


def driver_saturated(row):
    limit = row.get('inflight_limit')
    peak = row.get('peak') or 0
    return bool(row.get('late')) or bool(row.get('dropped')) or (type(limit) is int and limit > 0 and peak >= limit)


def stage_stop_reasons(row):
    reasons = []
    if row.get('status') != 'completed':
        reasons.append('incomplete_stage')
    if row.get('audit_passed') is not True:
        reasons.append('audit_failed')
    if row.get('template_closed') is not True:
        reasons.append('template_unclosed')
    if row.get('launched') != row.get('planned'):
        reasons.append('under_launched')
    if row.get('paid') != row.get('planned'):
        reasons.append('unpaid_buyers')
    if row.get('failures'):
        reasons.append('driver_failures')
    if driver_saturated(row):
        reasons.append('driver_saturated')
    if row.get('missed_lag_samples'):
        reasons.append('missed_lag_samples')
    if has_order_overdue(row):
        reasons.append('order_overdue')
    if cost.has_gateway_rejections(row) or has_backlog_blocks(row):
        reasons.append('gateway_overload')
    if row.get('assist_trial'):
        delta = row['delta']
        if delta['capture_queue_interrupted'] or delta['capture_failures']:
            reasons.append('capture_queue_failure')
        if delta['capture_bypass'] * 20 > delta['capture_queued']:
            reasons.append('capture_bypass_over_5pct')
    if row.get('kind') == 'probe':
        if (row.get('steady') or {}).get('eligible') is not True:
            reasons.append('steady_ineligible')
        evidence = row.get('cost_evidence')
        if not (isinstance(evidence, dict) and evidence.get('complete') is True):
            reasons.append('timing_incomplete')
        committed = row.get('committed_read_evidence')
        if not (isinstance(committed, dict) and committed.get('complete') is True):
            reasons.append('committed_read_incomplete')
    return reasons


def build_capacity_summary(stages, servers):
    summary = []
    for row in stages:
        if row.get('kind') != 'probe':
            continue
        steady = row.get('steady') or {}
        business_eligible = lab.eligible(row) if row.get('expiry_confirmed') and 'steady' in row else False
        evidence = row.get('cost_evidence')
        evidence_complete = isinstance(evidence, dict) and evidence.get('complete') is True
        committed = row.get('committed_read_evidence')
        committed_ok = isinstance(committed, dict) and committed.get('complete') is True
        stop_reasons = stage_stop_reasons(row)
        qualified = business_eligible and not stop_reasons
        gw = row.get('gateway_evidence') or {}
        summary.append(dict(
            rate=row.get('rate'),
            seconds=row.get('seconds'),
            planned=row.get('planned'),
            launched=row.get('launched'),
            paid=row.get('paid'),
            verified_payments=row.get('verified_payments'),
            status=row.get('status'),
            eligible=business_eligible,
            cost_evidence_complete=evidence_complete,
            committed_read_complete=committed_ok,
            qualified=qualified,
            stop_reasons=stop_reasons,
            paid_tps=steady.get('paid_tps'),
            http_qps=steady.get('http_qps'),
            effective_inflight=steady.get('effective_inflight'),
            p99_ms=(row.get('latency_ms') or {}).get('checkout', {}).get('p99'),
            journey_ms=row.get('journey_ms'),
            service_cpu_ms=row.get('service_cpu_ms'),
            measured_seconds=row.get('measured_seconds'),
            mean_service_cores=row.get('mean_service_cores'),
            service_cpu_busy_pct=cost.service_cpu_busy_pct(row, servers),
            host_cpu=row.get('host_cpu'),
            owner_result_reads=row.get('owner_result_reads'),
            committed_read_evidence=committed,
            cost_evidence=evidence,
            partition_evidence=row.get('partition_evidence'),
            delivery_lag=gw.get('delivery_lag'),
            gateway_rejections=gw.get('rejections'),
            payment_protection=gw.get('payment_protection'),
            payment_reserve_used=row.get('payment_reserve_used'),
            settlement_states=row.get('settlement_states'),
            final_counts=row.get('final_counts'),
            buyer_outcomes=row.get('buyer_outcomes'),
            unpaid_recovery=row.get('unpaid_recovery'),
        ))
    return summary


class WalletCapacityCheckout(wallet_checkout.WalletCheckout):
    redis_issuance = True
    experiment = CAPACITY
    arm = 'capacity'
    driver_suite = CAPACITY

    def __init__(self, stack, lanes=CAPACITY_LANES, mode='smoke'):
        self.check_mode()
        require(mode == 'smoke' and lanes == CAPACITY_LANES,
                'Capacity staircase requires the default smoke stack arguments')
        width = 1 if self.experiment in ORDER_WIDTH and self.arm == 'singlelane' else CAPACITY_LANES
        lab.Runner.__init__(self, stack, width, 'smoke')
        self.trade = True
        self.batch_profile = self.resolve_profile()
        self.observe_evidence = True
        self.previous_quote_lookup = None
        self.context_key = secrets.token_hex(32)
        self.measure_stages = True
        self.data.update(
            experiment=self.experiment,
            arm=self.arm,
            batch_profile=self.batch_profile,
            result_read='committed',
            committed_result=True,
            await_delivery=True,
            payment_priority='enforce',
            sales_policy='observe',
            fast_order_recheck=True,
            first_coupon_read_ms=400,
            await_posting=True,
            merge_merchant_poll=True,
            focused_quote=True,
            quote_context=True,
            combined_binding=True,
            identity_reuse=True,
            combined_quota=True,
            outbox_wake_delay_ms=100 if (self.batch_profile in ('asyncbatch', 'leanbroker', 'idleconverge', 'localquota') or self.experiment in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)) else (75 if self.batch_profile == 'batch' else 25),
            gateway_payment_observation=True,
            order_checkout_observation=True,
        )

    def check_mode(self):
        require_mode()

    def resolve_profile(self):
        return resolve_batch_profile()

    def is_trade(self):
        return True

    def is_p0(self):
        return True

    def is_p0_treatment(self):
        return True

    def schedule(self):
        return capacity_schedule()

    def stop_reasons(self, row):
        return stage_stop_reasons(row)

    def settle_after(self, index, kind, rate, seconds, schedule):
        if kind == 'warmup':
            self.settle('warmup')
        elif kind == 'probe' and index + 1 < len(schedule):
            self.settle(f'tier-{rate}')

    def summarize(self, stages):
        return build_capacity_summary(stages, self.servers)

    def batch_service_options(self, service):
        return batch_profile_options(self.batch_profile, service)

    def service_environment(self, service):
        env = super().service_environment(service)
        if service == 'order':
            return dict(env, MALL_QUOTE_CONTEXT_KEY=self.context_key)
        return env

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        options.extend(cost.observation_service_options(service, committed_result=True))
        options.extend(self.batch_service_options(service))
        return options

    def counters(self):
        counts = super().counters()
        return cost.add_committed_result_counters(counts, self.ports['order'])

    def driver_environment(self):
        env = lab.Runner.driver_environment(self)
        env['CHECKOUT_QUOTE_CONTEXT'] = 'true'
        env['CHECKOUT_FAST_ORDER_RECHECK'] = 'true'
        env['CHECKOUT_RESULT_READ'] = 'committed'
        keys = ('RUNNER_OS', 'RUNNER_ENVIRONMENT', 'GITHUB_EVENT_NAME')
        return env | {k: os.environ[k] for k in keys} | dict(SUITE=self.driver_suite, CHECKOUT_REDIS_ISSUANCE='true')

    def run_driver(self, first, rate, seconds, prepared=None, setup_payload=None):
        require(prepared is None and setup_payload is None,
                'Wallet capacity staircase runs live journeys only')
        return lab.Runner.run_driver(self, first, rate, seconds)

    def collect_stage_evidence(self, row):
        super().collect_stage_evidence(row)
        row['cost_evidence'] = lab.profile.checkout_cost_evidence(dict(row, cost_case='live'))
        committed = committed_read_evidence(row)
        row['result_read'] = 'committed'
        row['owner_result_reads'] = committed['owner_result_reads']
        row['committed_read_evidence'] = committed

    def run(self):
        self.phase('isolated listener preflight')
        ephemeral = tuple(map(int, lab.Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        try:
            schedule = self.schedule()
            for index, (kind, rate, seconds) in enumerate(schedule):
                row = self.measure(index, kind, rate, seconds)
                reasons = self.stop_reasons(row)
                if reasons:
                    self.data['stop_stage'] = dict(kind=kind, rate=rate, seconds=seconds, reasons=reasons)
                    self.save()
                    break
                self.settle_after(index, kind, rate, seconds, schedule)
            self.phase('expiry reconciliation')
            verified = self.data['stages']
            deadline = time.monotonic() + 160
            while any(not row['expiry_confirmed'] for row in verified):
                self.check_apps()
                for row in verified:
                    if not row['expiry_confirmed']:
                        row['expiry_confirmed'] = self.closed(row)
                self.save()
                require(time.monotonic() < deadline, 'Closed activity accounting failed')
                if not all(row['expiry_confirmed'] for row in verified):
                    time.sleep(5)
            cloud_expiry.observe_returns(self)
            for row in verified:
                row['buyer_outcomes'] = cloud_paths.buyer_outcomes(self.sql, row)
                row['arrival_evidence'] = wallet_checkout.arrival_evidence(row)
            summary = self.summarize(verified)
            self.data['capacity_summary'] = summary
            completed_rates = [item['rate'] for item in summary if item['qualified']]
            self.data['highest_clean_input'] = max(completed_rates, default=None)
            self.data['highest_observed_input'] = max((item['rate'] for item in summary), default=None)
            for row in verified:
                require(row['audit_passed'] or row['paid'] < row['planned'], 'Unresolved full-cohort accounting')
                if row['kind'] == 'probe' and row['audit_passed'] and row['status'] == 'completed':
                    require(row.get('cost_evidence', {}).get('complete') is True,
                            'Incomplete checkout timing on completed probe')
                    require(row.get('committed_read_evidence', {}).get('complete') is True,
                            'Committed read coverage is incomplete')
            self.data['measurement_valid'] = bool(completed_rates)
            self.data['passed'] = self.data['measurement_valid']
            self.save()
            if self.experiment not in (JIT_PAIR, CPU_SAMPLE, *FETCH_PAIRS, *PAYMENT_PAIRS):
                require(completed_rates, 'No verified capacity tier')
        finally:
            stages = self.data['stages']
            if stages:
                self.data['capacity_summary'] = self.summarize(stages)
                self.data['highest_observed_input'] = max(
                    (item['rate'] for item in self.data['capacity_summary']), default=None)
                self.save()


if __name__ == '__main__':
    lab.run_checkout(SimpleNamespace(lanes=CAPACITY_LANES, mode='smoke'), WalletCapacityCheckout)
