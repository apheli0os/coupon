import json
import os
import re
import secrets
import time
from collections import Counter
from types import SimpleNamespace

import cloud_checkout as lab
import cloud_claims as claims
import cloud_direct_wallet as wallet
import cloud_expiry
import cloud_paths
import cloud_wallet_checkout as wallet_checkout
from cloud_checkout import require


COST = 'component-wallet-cost'
COST_PAIR = 'component-wallet-cost-pair'
CASES = ('plain', 'held', 'live')
READS = ('relay', 'committed')
COST_LANES = 4
WARMUP = (5, 4)
TIERS = (
    (10, 20, CASES),
    (20, 20, CASES[::-1]),
)
CPU_SATURATION_PCT = 95.0


def cost_schedule():
    return (
        [('single', case, 1, 1) for case in CASES]
        + [('warmup', case, WARMUP[0], WARMUP[1]) for case in CASES]
        + [('probe', case, rate, seconds) for rate, seconds, order in TIERS for case in order]
    )


def paired_schedule(order, reverse):
    return [(case, source) for i, case in enumerate(order)
            for source in (READS[::-1] if (i + reverse) % 2 else READS)]


def require_mode():
    lab.check_host()
    require(os.getenv('SUITE') in (COST, COST_PAIR) and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
            and os.getenv('CHECKOUT_SECOND_STACK') == 'false' and not lab.SECOND_STACK
            and not os.getenv('CLAIM_DIRECT') and not os.getenv('CHECKOUT_ROUTE')
            and not os.getenv('WALLET_P0_ARM'),
            'Protected wallet cost comparison requires its own hosted smoke stack')


def parse_cost_setup(raw, case, first, planned):
    require(case in CASES, 'Unsupported checkout cost case')
    setup = json.loads(raw)
    require(isinstance(setup, dict) and {'template', 'activity', 'coupons'}.issubset(setup),
            'Incomplete cost-setup payload')
    template, activity = setup['template'], setup['activity']
    require(isinstance(template, str) and re.fullmatch('[1-9][0-9]{0,18}', template)
            and isinstance(activity, str) and re.fullmatch('[1-9][0-9]{0,18}', activity),
            'Invalid cost-setup identifiers')
    coupons = setup['coupons']
    require(isinstance(coupons, dict), 'Invalid cost-setup coupons map')
    if case in ('plain', 'live'):
        require(coupons == {}, 'Only held case may preissue coupons during cost-setup')
    else:
        expected_users = {str(u) for u in range(first, first + planned)}
        require(len(coupons) == planned and set(coupons) == expected_users,
                'Incomplete preissued coupon cohort')
        require(all(isinstance(cid, str) and re.fullmatch('[1-9][0-9]{0,18}', cid) for cid in coupons.values()),
                'Invalid preissued coupon id')
        require(len(set(coupons.values())) == planned, 'Duplicate preissued coupon id')
    return setup


def verify_open_redis_template(runner, template, total, expected_coupons, first):
    tpl = wallet.identity(template)
    key = 'coupon:redis-wallet:{' + str(tpl) + '}'
    cli = ['docker', 'exec', runner.redis, 'redis-cli', '--raw']
    _, inventory, buckets, legacy = claims.ClaimRunner.template_evidence(runner, tpl)
    sql = f"""SELECT w.user_id,w.id,CAST(UNIX_TIMESTAMP(w.create_time) AS UNSIGNED)
              FROM mall_coupon.user_coupon w JOIN mall_coupon.coupon_template t ON t.id=w.template_id
              WHERE w.template_id={tpl} AND w.request_key=CONCAT('checkout-',{tpl},'-',w.user_id)
                AND w.merchant_id <=> t.merchant_id AND w.status=0 AND w.order_id IS NULL AND w.expire_time>NOW()
                AND w.expire_time=LEAST(t.end_time,DATE_ADD(w.create_time, INTERVAL t.valid_days DAY))
                AND w.discount_value=0.10 AND w.type=1 AND w.target=0"""
    rows = [tuple(map(int, line.split())) for line in runner.sql(sql).splitlines() if line.strip()]
    wallets = {buyer: (coupon, allocated_at) for buyer, coupon, allocated_at in rows}
    require(len(rows) == len(wallets) == len(expected_coupons), 'Unexpected preissued wallet rows')
    epoch = runner.sql(f'SELECT redis_issue_epoch FROM mall_coupon.coupon_template WHERE id={tpl}')
    require(re.fullmatch('[0-9a-f]{40}:[0-9a-f]{40}', epoch)
            and runner.sql(f'SELECT COUNT(*) FROM mall_coupon.coupon_stock_operation WHERE template_id={tpl}') == '0',
            'Unexpected Redis epoch or SQL stock operation')
    raw = lab.execute([*cli, 'EVAL',
                       "return {redis.call('HGETALL',KEYS[1]),'pending',redis.call('ZRANGE',KEYS[2],0,-1)}",
                       '2', key, key + ':pending']).splitlines()
    marker = raw.index('pending')
    fields = dict(zip(raw[:marker:2], raw[1:marker:2], strict=True))
    pending = raw[marker + 1:]
    require(fields.get('epoch') == epoch and fields.get('total') == str(total)
            and fields.get('limit') == '1' and fields.get('state') == 'open',
            'Open Redis activity identity differs')
    require(legacy == ['missing', '0', '0'] and not buckets
            and inventory == [total, 0, 0, len(wallets)] and not pending,
            'Open Redis template has unexpected legacy rows or pending grants')
    prefix = f'checkout-{tpl}-'
    owners, allocations = Counter(), {}
    for field, value in fields.items():
        if field.startswith('g:'):
            _, raw_buyer, req_key = field.split(':')
            buyer = wallet.identity(raw_buyer)
            claim_id, timestamp = value.split(':')
            require(first <= buyer < first + total and req_key == prefix + str(buyer) and timestamp.isdecimal(),
                    'Unexpected open Redis grant identity')
            allocations[buyer] = (wallet.identity(claim_id), int(timestamp))
            owners[buyer] += 1
    remaining = int(fields['remaining'])
    require(remaining == total - len(expected_coupons) and len(allocations) == len(expected_coupons)
            and len({item[0] for item in allocations.values()}) == len(allocations)
            and {field[2:]: value for field, value in fields.items() if field.startswith('u:')}
                == {str(buyer): str(count) for buyer, count in owners.items()}
            and all(count == 1 for count in owners.values()),
            'Open Redis stock or personal quota does not balance')
    expected_map = {int(buyer): wallet.identity(cid) for buyer, cid in expected_coupons.items()}
    require(all(allocations.get(buyer) == value for buyer, value in wallets.items())
            and {buyer: value[0] for buyer, value in wallets.items()} == expected_map,
            'Preissued wallet rows do not match Redis grants and setup coupons')


def verify_plain_closed_wallet(runner, row, receipts):
    total = row['planned']
    require(all(str(item[2]) == '0' for item in receipts), 'Plain checkout receipts must use placeholder zero')
    tpl = wallet.identity(row['template'])
    _, inventory, buckets, legacy = claims.ClaimRunner.template_evidence(runner, tpl)
    key = 'coupon:redis-wallet:{' + str(tpl) + '}'
    cli = ['docker', 'exec', runner.redis, 'redis-cli', '--raw']
    epoch = runner.sql(f'SELECT redis_issue_epoch FROM mall_coupon.coupon_template WHERE id={tpl}')
    wallet_count = int(runner.sql(f'SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={tpl}'))
    settlement_count = int(runner.sql(f'SELECT COUNT(*) FROM mall_coupon.coupon_settlement WHERE template_id={tpl}'))
    require(re.fullmatch('[0-9a-f]{40}:[0-9a-f]{40}', epoch)
            and runner.sql(f'SELECT COUNT(*) FROM mall_coupon.coupon_stock_operation WHERE template_id={tpl}') == '0'
            and wallet_count == 0 and settlement_count == 0,
            'Plain checkout created unexpected coupon rows')
    raw = lab.execute([*cli, 'EVAL',
                       "return {redis.call('HGETALL',KEYS[1]),'pending',redis.call('ZRANGE',KEYS[2],0,-1)}",
                       '2', key, key + ':pending']).splitlines()
    marker = raw.index('pending')
    fields = dict(zip(raw[:marker:2], raw[1:marker:2], strict=True))
    pending = raw[marker + 1:]
    grants = [field for field in fields if field.startswith('g:') or field.startswith('u:')]
    require(fields.get('epoch') == epoch and fields.get('total') == str(total)
            and fields.get('remaining') == str(total) and fields.get('limit') == '1'
            and fields.get('state') == 'closed' and not grants and not pending
            and legacy == ['missing', '0', '0'] and not buckets and inventory == [total, 0, 0, 0],
            'Plain checkout mutated Redis coupon inventory')
    row.update(wallet_rows=0, redis_grants=0, pending_grants=0, redis_remaining=total,
               inventory=inventory, redis=legacy, buckets=buckets, durable_without_response=0)


def check_plain_quote_unused(row):
    delta = row['delta']
    issued, used, fallback = (delta['quote_' + k] for k in ('issued', 'used', 'fallback'))
    calls = row['requests'].get('quote', 0)
    rpc = row['timers']['coupon'].get('mall_internal_http:mall-order-service:getOrder:200', {}).get('count', 0)
    require(issued >= 0 and used == 0 and fallback == 0 and calls == 0 and rpc == 0,
            'Plain checkout exercised coupon quote path')
    return dict(issued=issued, used=0, fallback=0, rpc=0, requests=0)


def service_cpu_busy_pct(row, servers):
    busy = row.get('cpu_busy_pct') or {}
    cores = [busy.get('cpu' + number) for number in servers.split(',')]
    if not cores or any(v is None or not 0 <= v <= 100 for v in cores):
        return None
    return round(sum(cores) / len(cores), 2)


def has_gateway_rejections(row):
    gw = row.get('gateway_evidence') or {}
    rejections = gw.get('rejections') or {}
    for route in wallet_checkout.GATE_ROUTES:
        counts = rejections.get(route) or {}
        if counts.get('concurrency', 0) > 0 or counts.get('backlog', 0) > 0 or counts.get('payment_pressure', 0) > 0:
            return True
    unavailable = gw.get('result_503') or row.get('result_503') or {}
    return bool(unavailable.get('client') or unavailable.get('gateway'))


def stage_clean_for_escalation(row, servers):
    busy = service_cpu_busy_pct(row, servers)
    return (row.get('status') == 'completed' and row.get('audit_passed') is True
            and row.get('template_closed') is True and not row.get('late') and not row.get('dropped')
            and not row.get('missed_lag_samples') and row.get('steady', {}).get('eligible') is True
            and not has_gateway_rejections(row) and busy is not None and busy < CPU_SATURATION_PCT)


def stage_must_stop_tier(row, servers):
    busy = service_cpu_busy_pct(row, servers)
    return (not row.get('template_closed')
            or (row.get('paid') == row.get('planned') and not row.get('audit_passed'))
            or bool(row.get('late')) or bool(row.get('dropped')) or bool(row.get('missed_lag_samples'))
            or (busy is not None and busy >= CPU_SATURATION_PCT))


def build_cost_comparison(stages):
    grouped = {}
    for row in stages:
        if row.get('kind') != 'probe':
            continue
        repeat = row.get('pair_round')
        key = (row['rate'], row['seconds'], repeat)
        entry = grouped.setdefault(key, dict(rate=row['rate'], seconds=row['seconds'], repeat=repeat, order=[], cases={}))
        case = row['cost_case']
        if repeat is not None:
            require(row['result_read'] in READS and case in CASES, 'Unknown paired checkout case')
            case = f"{case}/{row['result_read']}/{repeat}"
        require(case not in entry['cases'], 'Duplicate checkout observation')
        entry['order'].append(case)
        steady = row.get('steady') or {}
        business_eligible = lab.eligible(row) if row.get('expiry_confirmed') and 'steady' in row else False
        evidence = row.get('cost_evidence')
        evidence_complete = isinstance(evidence, dict) and evidence.get('complete') is True
        entry['cases'][case] = dict(
            paid=row.get('paid'),
            planned=row.get('planned'),
            verified_payments=row.get('verified_payments'),
            eligible=business_eligible,
            cost_evidence_complete=evidence_complete,
            qualified=business_eligible and evidence_complete,
            paid_tps=steady.get('paid_tps'),
            http_qps=steady.get('http_qps'),
            p99_ms=(row.get('latency_ms') or {}).get('checkout', {}).get('p99'),
            journey_ms=row.get('journey_ms'),
            service_cpu_ms=row.get('service_cpu_ms'),
            measured_seconds=row.get('measured_seconds'),
            mean_service_cores=row.get('mean_service_cores'),
            host_cpu=row.get('host_cpu'),
            cost_evidence=evidence,
            payment_reserve_used=row.get('payment_reserve_used'),
            gateway_rejections=(row.get('gateway_evidence') or {}).get('rejections'),
        )
    result = []
    for entry in grouped.values():
        entry['complete_tier'] = (
            len(entry['cases']) == len(CASES) * (len(READS) if entry['repeat'] is not None else 1)
            and all(item['eligible'] and item['cost_evidence_complete'] for item in entry['cases'].values())
        )
        result.append(entry)
    return result


def observation_service_options(service, committed_result=False):
    options = []
    if service == 'gateway':
        options.append('--mall.gateway.payment-observation.enabled=true')
        if committed_result:
            options.append('--mall.gateway.committed-result.enabled=true')
    if service == 'order':
        options.append('--mall.order.checkout-observation.enabled=true')
        if committed_result:
            options += ['--mall.checkout.quote-context.enabled=true', '--mall.order.result.await-creation=true']
    return options


def add_committed_result_counters(counts, order_port):
    order = lab.fetch(order_port, 'prometheus')
    counts['quote_issued'] += cloud_paths.quote_counters(order, True, ('issued',))['quote_issued']
    local = cloud_paths.first_signal_counters(order, 'mall_order_creation_read_')
    for name, value in local.items():
        counts['owner_' + name] = value
        counts[name] += value
    return counts


class WalletCostCheckout(wallet_checkout.WalletCheckout):
    redis_issuance = True
    paired = False
    source = 'relay'
    repeat = 1

    def __init__(self, stack, lanes=COST_LANES, mode='smoke'):
        require_mode()
        require(mode == 'smoke' and lanes == COST_LANES,
                'Cost comparison requires a single 4-partition smoke stack')
        lab.Runner.__init__(self, stack, COST_LANES, 'smoke')
        self.trade = True
        self.paired = os.getenv('SUITE') == COST_PAIR
        self.arm = 'cost'
        self.observe_evidence = True
        self.previous_quote_lookup = None
        self.current_cost_case = None
        self.pending_setup_payload = None
        self.context_key = secrets.token_hex(32)
        self.measure_stages = True
        self.data.update(
            experiment=COST,
            arm='cost',
            result_pair=self.paired,
            cases=list(CASES),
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
            outbox_wake_delay_ms=25,
            gateway_payment_observation=True,
            order_checkout_observation=True,
        )

    def is_trade(self):
        return True

    def is_p0(self):
        return True

    def is_p0_treatment(self):
        return True

    def service_environment(self, service):
        env = super().service_environment(service)
        if self.paired and service == 'order':
            return dict(env, MALL_QUOTE_CONTEXT_KEY=self.context_key)
        return env

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        options.extend(observation_service_options(service, committed_result=self.paired))
        return options

    def counters(self):
        counts = super().counters()
        if self.paired:
            add_committed_result_counters(counts, self.ports['order'])
        return counts

    def driver_environment(self):
        require(self.current_cost_case in CASES, 'Missing active checkout cost case')
        env = lab.Runner.driver_environment(self)
        env['CHECKOUT_QUOTE_CONTEXT'] = 'true'
        env['CHECKOUT_FAST_ORDER_RECHECK'] = 'true'
        env['CHECKOUT_COST_CASE'] = self.current_cost_case
        if self.paired:
            env['CHECKOUT_RESULT_READ'] = self.source
        keys = ('RUNNER_OS', 'RUNNER_ENVIRONMENT', 'GITHUB_EVENT_NAME')
        return env | {k: os.environ[k] for k in keys} | dict(SUITE=COST, CHECKOUT_REDIS_ISSUANCE='true')

    def driver_environment_for(self, row=None):
        if row is None:
            return self.driver_environment()
        previous = self.current_cost_case
        self.current_cost_case = row['cost_case']
        try:
            return self.driver_environment()
        finally:
            self.current_cost_case = previous

    def run_driver(self, first, rate, seconds, prepared=None, setup_payload=None):
        payload = self.pending_setup_payload if setup_payload is None else setup_payload
        return lab.Runner.run_driver(self, first, rate, seconds, prepared=prepared, setup_payload=payload)

    def prepare_cost_setup(self, first, rate, seconds, case):
        self.current_cost_case = case
        lab.until(self.ready, 30, 'Guards did not reopen')
        cmd = self.driver_command(first, rate, seconds, 'cost-setup')
        raw = lab.execute(cmd, self.driver_environment(), timeout=max(60, rate * seconds // 2 + 90))
        setup = parse_cost_setup(raw, case, first, rate * seconds)
        if case == 'held':
            self.settle('cost-setup-held')
        verify_open_redis_template(self, setup['template'], rate * seconds, setup['coupons'], first)
        return raw, setup

    def check_wallet(self, row, receipts):
        case = row['cost_case']
        if case == 'plain':
            verify_plain_closed_wallet(self, row, receipts)
            return
        if case == 'held':
            total = row['planned']
            expected = {int(item[0]): int(item[2]) for item in receipts}
            partial = row.get('paid', total) < total
            require(len(receipts) == len(expected) == row.get('paid', total)
                    and (partial or len(receipts) == total), 'Missing original checkout identities')
            template = wallet.identity(row['template'])
            snapshot = claims.ClaimRunner.template_evidence(self, template)
            _, proof = wallet.redis_wallet_evidence(self, snapshot, template, total, expected,
                                                   row['first'], total, checkout=True, include_unused=partial)
            require(proof['redis_grants'] == proof['wallet_rows'] == total and not proof['pending_grants']
                    and proof['redis_remaining'] == 0, 'Preissued held wallet does not match full cohort')
            row.update(proof)
            return
        super().check_wallet(row, receipts)

    def collect_stage_evidence(self, row):
        case = row['cost_case']
        row['partition_evidence'] = self.check_partitions(row, complete=row['audit_passed'])
        row['gateway_evidence'] = wallet_checkout.gateway_evidence(
            row, self.data['payment_priority'], self.data['sales_policy'], p0=True)
        row['payment_reserve_used'] = wallet_checkout.payment_reserve_evidence(row['delta'])
        row['notification_evidence'] = wallet_checkout.notification_evidence(row, True)
        row['arrival_evidence'] = wallet_checkout.arrival_evidence(row)
        if case == 'live' or row.get('parallel_ready') is not None:
            cloud_paths.check_ready_split(row)
        row['quote_path'] = (check_plain_quote_unused(row) if case == 'plain'
                             else cloud_paths.check_quote_path(row, True))
        row['cost_evidence'] = lab.profile.checkout_cost_evidence(row)
        if self.paired:
            row.update(result_read=self.source, pair_round=self.repeat)
            selected = row['delta']['owner_first_extended_selected']
            row['owner_result_reads'] = selected
            if row['audit_passed'] and row['kind'] == 'probe':
                calls = row['timers']['seckill'].get('mall_internal_http:mall-order-service:findByActivity:200', {}).get('count', 0)
                if self.source == 'committed':
                    require(selected >= row['paid'] and selected + calls == row['requests']['result'],
                            'Committed read coverage is incomplete')
                else:
                    require(selected == 0 and calls == row['requests']['result'], 'Relay control differed')

    def measure(self, index, kind, rate, seconds):
        row = lab.Runner.measure(self, index, kind, rate, seconds)
        require(row.get('cost_case') == self.current_cost_case, 'Unexpected driver cost_case')
        self.collect_stage_evidence(row)
        self.save()
        if row['cost_case'] in ('plain', 'held'):
            wallet.verify_queue(row, False)
        if row.get('status') == 'incomplete':
            require(row['template_closed'], 'Failed to stop new grants on an incomplete stage')
            return row
        require(row['audit_passed'] and row['template_closed'] and row['paid'] == row['planned'],
                'Unreconciled checkout for cost case')
        if row['cost_case'] == 'live':
            wallet.verify_queue(row, True)
        return row

    def measure_case(self, index, kind, case, rate, seconds):
        first_buyer = lab.first_identity(self.data['workload'], index, rate, seconds)
        self.phase(f'{kind} {case} setup {rate}/s for {seconds}s')
        raw, setup = self.prepare_cost_setup(first_buyer, rate, seconds, case)
        expected_activity, expected_template = setup['activity'], setup['template']
        expected_coupons = setup['coupons']
        self.pending_setup_payload = raw
        try:
            row = self.measure(index, kind, rate, seconds)
        finally:
            self.pending_setup_payload = None
        require(row['activity'] == expected_activity and row['template'] == expected_template,
                'Driver recreated cohort instead of reusing cost-setup')
        requests = row.get('requests') or {}
        if case == 'plain':
            require(not any(requests.get(k, 0) for k in ('claim', 'receipt', 'quote', 'apply')),
                    'Plain case issued coupon requests during journey')
        elif case == 'held':
            require(not any(requests.get(k, 0) for k in ('claim', 'receipt')),
                    'Held case issued claim requests during journey')
            for item in self.expected_receipts[row['activity']]:
                require(str(item[2]) == expected_coupons.get(str(item[0])),
                        'Held receipt coupon does not match preissued coupon')
        row['preissued_coupons'] = len(expected_coupons)
        self.save()
        return row

    def closed(self, row):
        if not lab.Runner.closed(self, row):
            return False
        self.check_wallet(row, self.expected_receipts[row['activity']])
        wallet.verify_queue(row, row['cost_case'] == 'live')
        row['partition_evidence'] = self.check_partitions(row, complete=row['audit_passed'])
        row['arrival_evidence'] = wallet_checkout.arrival_evidence(row)
        print('Wallet cost verified', {key: row[key] for key in
              ('kind', 'cost_case', 'planned', 'paid', 'verified_payments', 'redis_grants', 'wallet_rows',
               'pending_grants', 'redis_remaining', 'settlement_states', 'final_counts', 'partition_evidence')},
              flush=True)
        return True

    def run(self):
        self.phase('isolated listener preflight')
        ephemeral = tuple(map(int, lab.Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        try:
            index = 0
            boot_ok = True
            self.source = 'committed' if self.paired else 'relay'
            for case in CASES:
                row = self.measure_case(index, 'single', case, 1, 1)
                index += 1
                if (row['status'] != 'completed' or row['late'] or row['dropped']
                        or row['missed_lag_samples'] or has_gateway_rejections(row)):
                    boot_ok = False
                    break
            if boot_ok:
                self.source = 'relay'
                for case in CASES:
                    row = self.measure_case(index, 'warmup', case, WARMUP[0], WARMUP[1])
                    index += 1
                    if (row['status'] != 'completed' or row['late'] or row['dropped']
                            or row['missed_lag_samples'] or has_gateway_rejections(row)):
                        boot_ok = False
                        break
                if boot_ok:
                    self.settle('warmup')
            if boot_ok:
                trials = [(rate, seconds, order, repeat)
                          for rate, seconds, order in TIERS
                          for repeat in ((1, 2) if self.paired and rate == 10 else (1,))]
                for rate, seconds, order, self.repeat in trials:
                    tier_rows = []
                    tier_stopped = False
                    series = paired_schedule(order, self.repeat - 1) if self.paired else [(case, 'relay') for case in order]
                    for position, (case, self.source) in enumerate(series):
                        row = self.measure_case(index, 'probe', case, rate, seconds)
                        index += 1
                        tier_rows.append(row)
                        if stage_must_stop_tier(row, self.servers):
                            tier_stopped = True
                            break
                        if position + 1 < len(series):
                            self.settle(f'tier-{rate}-{case}')
                    if tier_stopped or len(tier_rows) != len(series) or not all(
                            stage_clean_for_escalation(r, self.servers) for r in tier_rows):
                        break
                    self.settle(f'tier-{rate}')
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
            comparison = build_cost_comparison(verified)
            self.data['cost_comparison'] = comparison
            completed_tiers = [tier['rate'] for tier in comparison if tier['complete_tier']]
            self.data['highest_clean_input'] = max(completed_tiers, default=None)
            self.data['highest_observed_input'] = max((tier['rate'] for tier in comparison), default=None)
            for row in verified:
                require(row['audit_passed'] or row['paid'] < row['planned'], 'Unresolved full-cohort accounting')
            self.data['measurement_valid'] = bool(completed_tiers)
            self.data['passed'] = self.data['measurement_valid']
            self.save()
            require(completed_tiers, 'No verified cost comparison tier')
        finally:
            stages = self.data['stages']
            if stages:
                if all(s.get('expiry_confirmed') for s in stages):
                    cloud_expiry.observe_returns(self)
                    for row in stages:
                        row['buyer_outcomes'] = cloud_paths.buyer_outcomes(self.sql, row, experiment=COST)
                        row['arrival_evidence'] = wallet_checkout.arrival_evidence(row)
                comparison = build_cost_comparison(stages)
                self.data['cost_comparison'] = comparison
                self.data['highest_observed_input'] = max((tier['rate'] for tier in comparison), default=None)
                self.save()


if __name__ == '__main__':
    lab.run_checkout(SimpleNamespace(lanes=COST_LANES, mode='smoke'), WalletCostCheckout)
