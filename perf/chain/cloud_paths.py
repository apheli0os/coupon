import argparse
import json
import os
import re
import select
import secrets
import shutil
import subprocess
import sys
import time
import zipfile
from contextlib import ExitStack

import cloud_background
import cloud_claims
import cloud_checkout as lab
import cloud_expiry
from cloud_checkout import require


def path_schedule():
    return lab.boot_plan('target') + [('conditioning', 5, 20)] * 4 + [
        ('probe', rate, seconds) for rate in (5, 10, 20, 40, 60, 80, 120, 160, 200, 320, 500, 1000)
        for seconds in ((30,) if rate < 20 else (30, 60))]


def cold_canary_can_drain(row):
    if (row['kind'] != 'single' or row['planned'] != 1 or row['paid'] != 1 or row['status'] != 'completed'
            or not row['audit_passed'] or not row['template_closed'] or row['failures'] or row['late']
            or row['dropped'] or row['missed_lag_samples'] or row['delivery_overdue_samples'] != 1):
        return False
    samples = row['admission_samples']
    if sum(sample.get('ready') is False for sample in samples) != 1:
        return False
    return all(sample.get('covered') and sample.get('ready') in (True, False)
               and sample['orders'] >= 0 and sample['sales'] >= 0 and sample['orders'] + sample['sales'] <= 1
               for sample in samples)


def empty_sample(sample):
    return sample.get('covered') and sample.get('ready') and sample['orders'] == sample['sales'] == 0


def cold_canary_recovered(row):
    samples = row.get('post_canary_samples', row['admission_samples'])
    return cold_canary_can_drain(row) and len(samples) >= 3 and all(empty_sample(x) for x in samples[-3:])


def parse_delivery(line):
    if line == 'unavailable':
        return None
    match = re.fullmatch(r'(-?\d+) (-?\d+) (true|false) (true|false)', line)
    require(match, 'Unexpected observer output')
    orders, sales = int(match[1]), int(match[2])
    if min(orders, sales) < 0 or match[3] != 'true':
        return None
    return dict(orders=orders, sales=sales, ready=match[4] == 'true')


def local_rule(payload, name, rate):
    limit = lab.value(payload, name + '_concurrency')
    qps = lab.value(payload, name + '_' + rate)
    require(all(v is not None and v >= 0 for v in (limit, qps)) and (limit > 0) != (qps > 0),
            'Ambiguous local admission limit')
    return dict(concurrency=limit, qps=qps)


def read_line(process, timeout):
    readable, _, _ = select.select([process.stdout], [], [], timeout)
    require(readable, 'Delivery observer timed out')
    line = process.stdout.readline()
    require(line, 'Delivery observer stopped')
    return line.strip()


def start_observer(runner):
    classes = lab.ROOT / 'mall-gateway' / 'target'
    directory = runner.directory / 'probe'
    directory.mkdir()
    with zipfile.ZipFile(classes / 'mall-gateway-1.0.0-SNAPSHOT.jar') as archive:
        for name in archive.namelist():
            if re.fullmatch(r'BOOT-INF/lib/[^/]+\.jar', name):
                with archive.open(name) as source, (directory / name.split('/')[-1]).open('xb') as dest:
                    shutil.copyfileobj(source, dest)
    cp = f"{directory}:{classes / 'classes'}:{directory}/*"
    lab.execute(['javac', '-proc:none', '-cp', cp, '-d', str(directory), 'perf/chain/CheckoutLagProbe.java'])
    probe = subprocess.Popen(['taskset', '-c', runner.servers, 'java', '-Xmx64m', '-XX:ActiveProcessorCount=1',
                              '-XX:TieredStopAtLevel=1', '-cp', cp, 'com.mall.gateway.filter.CheckoutLagProbe'],
                             cwd=directory, stdout=subprocess.PIPE, stdin=subprocess.PIPE,
                             stderr=subprocess.DEVNULL, text=True)
    runner.stack.callback(probe.stdout.close)
    runner.stack.callback(probe.stdin.close)
    runner.stack.callback(lab.stop_app, probe)
    require(read_line(probe, 20) == 'ready', 'Delivery observer did not start')
    runner.pids['observer'] = probe.pid
    return probe


def buyer_outcomes(sql, row, experiment=None):
    activity, template, first = cloud_expiry.cohort(row)
    records = sql(f"""
        SELECT COUNT(*), COALESCE(SUM(has_order),0), COALESCE(SUM(has_coupon),0),
               COALESCE(SUM(has_order=1 AND has_coupon=1),0),
               COALESCE(SUM(user_id IS NULL OR user_id NOT BETWEEN {first} AND {first + row['planned'] - 1}
                            OR has_order>1 OR has_coupon>1),0)
        FROM (
          SELECT user_id, SUM(o) AS has_order, SUM(c) AS has_coupon
          FROM (
            SELECT user_id, 1 AS o, 0 AS c FROM mall_order.seckill_order WHERE activity_id={activity}
            UNION ALL
            SELECT user_id, 0 AS o, 1 AS c FROM mall_coupon.user_coupon WHERE template_id={template}
          ) buyer_events GROUP BY user_id
        ) outcomes
    """)
    distinct, orders, coupons, both, invalid = map(int, records.split())
    counts = row['final_counts']
    paid = row['verified_payments']
    cost_case = row.get('cost_case')
    if experiment != 'component-wallet-cost':
        require(cost_case is None, 'Cost case buyer outcomes are only valid for component-wallet-cost')
    else:
        require(cost_case in ('plain', 'held', 'live'), 'Unexpected cost case')
    prebound = row.get('scope') == 'bound-payment'
    held = experiment == 'component-wallet-cost' and cost_case == 'held'
    plain = experiment == 'component-wallet-cost' and cost_case == 'plain'
    population = row['planned'] if prebound or held else row['launched']
    if prebound:
        require(both == population and paid <= row['launched'] <= population, 'Incomplete bound payment population')
    if plain:
        require(row['expiry_confirmed'] and not invalid and coupons == 0 and both == 0
                and 0 <= paid <= orders == distinct <= row['launched']
                and orders == counts['orders'] and counts['wallet'] == 0,
                'Unreconciled plain checkout outcomes')
    elif held:
        require(row['expiry_confirmed'] and not invalid and coupons == distinct == row['planned']
                and 0 <= paid <= both == orders <= row['launched'] <= row['planned']
                and orders == counts['orders'] and coupons == counts['wallet'],
                'Unreconciled held checkout outcomes')
    else:
        require(row['expiry_confirmed'] and not invalid and 0 <= paid <= both <= min(coupons, orders)
                and orders == counts['orders'] and coupons == counts['wallet']
                and orders + coupons - both == distinct <= population, 'Unreconciled parallel checkout outcomes')
    if orders > paid:
        recovery = row['unpaid_recovery']
        require(recovery['complete'] and recovery['returned'] == orders - paid and not recovery['still_locked']
                and recovery['unlocked'] == row['settlement_states']['ledger']['locked'],
                'Unreconciled unpaid checkout')
    unlaunched = row['planned'] - row['launched']
    if plain:
        return dict(paid=paid, both_unpaid=0, order_only=orders - paid, coupon_only=0,
                    neither=row['launched'] - orders, not_launched=unlaunched)
    if held:
        return dict(paid=paid, both_unpaid=both - paid, order_only=0,
                    coupon_only=row['launched'] - orders, neither=0, not_launched=unlaunched)
    return dict(paid=paid, both_unpaid=both - paid - (unlaunched if prebound else 0),
                order_only=orders - both, coupon_only=coupons - both,
                neither=population - distinct, not_launched=unlaunched)


def mixed_ack_counts(payload, enabled):
    require(lab.value(payload, 'mall_order_outbox_combined_enabled') == int(enabled), 'Wrong mixed event setting')
    result = {}
    for metric in ('rounds', 'groups', 'rows'):
        number = lab.value(payload, 'mall_order_outbox_combined_' + metric + '_total')
        require(number is not None and number.is_integer() and number >= 0, 'Missing mixed acknowledgment counter')
        result['mixed_ack_' + metric] = int(number)
    return result


def verify_mixed_ack(row, enabled):
    rounds, groups, rows = (row['delta']['mixed_ack_' + key] for key in ('rounds', 'groups', 'rows'))
    require(0 <= 2 * rounds <= groups <= 64 * rounds and 0 <= rows <= 64 * rounds
            and (enabled or not rounds), 'Unexpected mixed acknowledgments')
    return dict(rounds=rounds, groups=groups, affected=rows,
                commits=row['timers']['order'].get('mall_order_db_connection_commit:outbox:ok', {}).get('count'))


def intake_impact(row, enforced):
    decisions = row['intake_decisions']
    require(set(decisions) == {'both', 'claim_only', 'buy_only', 'neither'}
            and all(type(v) is int and v >= 0 for v in decisions.values())
            and sum(decisions.values()) == row['launched'], 'Unmatched buyer intake responses')
    delta = row['delta']
    claim = delta['coupon-claim_priority_shed']
    buy = delta['seckill-buy_priority_shed']
    observed = [delta[route + '_priority_observed'] for route in ('coupon-claim', 'seckill-buy')]
    require(all(type(n) is int and 0 <= n <= row['launched'] for n in [claim, buy, *observed])
            and (not any(observed) if enforced else not (claim or buy)), 'Payment priority mode does not match counters')
    both = decisions['both']
    visible = both + decisions['claim_only'] + decisions['buy_only']
    buyers = row['buyer_outcomes']
    require(both + decisions['claim_only'] <= claim <= buyers['order_only'] + buyers['neither']
            and both + decisions['buy_only'] <= buy <= buyers['coupon_only'] + buyers['neither']
            and both <= buyers['neither'], 'Deferred request reached a business write')
    lower = max(visible, buy, claim, buy + claim - buyers['neither'])
    upper = min(row['launched'] - buyers['paid'], buy + claim - both)
    require(0 <= lower <= upper, 'Payment priority cannot explain the observed buyers')
    return dict(shadow_requests=sum(observed), deferred_requests=claim + buy, paired_responses=both,
                lower_buyers=lower, upper_buyers=upper, unobserved=claim + buy - visible - both,
                payment_rejected=delta['order-confirmed-pay_concurrency'], paid=buyers['paid'],
                outstanding=row['final_counts']['orders'] - buyers['paid'],
                split_buyers=buyers['coupon_only'] + buyers['order_only'])


def payment_summary(row):
    delta = row['delta']
    observed = sum(delta[route + '_priority_observed'] for route in ('coupon-claim', 'seckill-buy'))
    shed = sum(delta[route + '_priority_shed'] for route in ('coupon-claim', 'seckill-buy'))
    return dict(eligible=lab.eligible(row), buyers=row['buyer_outcomes'], planned=row['planned'],
                pay_attempts=row['requests'].get('pay', 0), pay_rejected=delta['order-confirmed-pay_concurrency'],
                intake_rejected=shed, intake_observed=observed,
                minimum_share=min(x['intake_percent'] for x in row['admission_samples']),
                middle_paid_tps=row['steady']['paid_tps'], including_tail_tps=row['including_tail_tps'],
                client_paid=row['paid'], overdue=row['delivery_overdue_samples'])


def profile_evidence(row):
    stats = row['sql_statements']
    def count(tag):
        return sum(v['count'] for k, v in stats.items() if tag in k)

    background = row['consumer_activity']
    idle = sum(background[k]['fetch'] for k in ('legacy', 'sql'))
    return dict(eligible=lab.eligible(row), paid=row['paid'], buyers=row['buyer_outcomes'],
                sessions=count(':SELECT:session_'), commits=count(':COMMIT:'),
                sql=sum(v['count'] for v in stats.values()), fetch_per_second=round(idle / row['consumer_seconds'], 3),
                merchant_polls=row['delta']['poll_calls'], merchant_bulk=row['delta']['bulk_orders'],
                quota_reads=row['delta']['hits_batch_quota_read'], fast_confirms=row['delta']['hits_optimistic_confirm'],
                p99=row['latency_ms'].get('checkout', {}).get('p99'),
                rejected=row['delta']['order-confirmed-pay_concurrency'],
                tps=row['steady']['paid_tps'], including_tail=row['including_tail_tps'])


def payment_sample(payload):
    route = 'route="order-confirmed-pay"'
    metrics = dict(threshold_ms=lab.value(payload, 'mall_gateway_adaptive_threshold_ms', route),
                   success_rate=lab.value(payload, 'mall_gateway_adaptive_success_rate', route),
                   denied=lab.value(payload, 'mall_gateway_adaptive_saturated_total', route, 'scope="route"'))
    for phase in ('admission_headers', 'write', 'total'):
        for field in ('count', 'sum'):
            metrics[phase + '_' + field] = lab.value(payload, 'mall_gateway_payment_stage_seconds_' + field,
                                                     'phase="' + phase + '"')
    require(all(v is not None and v >= 0 for k, v in metrics.items() if k != 'success_rate')
            and metrics['threshold_ms'] > 0 and (metrics['success_rate'] is None or metrics['success_rate'] >= 0),
            'Incomplete payment sample')
    return metrics


def sample_interval(row, bounds):
    if row['kind'] != 'probe':
        return bounds
    start, end = bounds
    first, last = (row['steady'][k] for k in ('from_second', 'to_second'))
    require(type(first) is int and type(last) is int and 0 <= first < last <= row['seconds']
            and start + last * 1000 <= end, 'Invalid middle sampling interval')
    return start + first * 1000, start + last * 1000


def sample_totals(row, services):
    readings = row.get('jfr', {})
    require(set(services) == set(readings), 'Incomplete service recording')
    totals = {}
    for app, sample in readings.items():
        totals[app] = {}
        for unit in ('java', 'allocated'):
            counts = sample.get(unit + '_area', {})
            observed = sample.get(unit + '_total', {}).get('all', 0)
            require(all(x >= 0 for x in counts.values()) and sum(counts.values()) == observed,
                    'Inconsistent method sampling weights')
            totals[app][unit] = observed
        require(any(totals[app].values()), 'No recorded service activity')
    return totals


def dispatch_evidence(row):
    result = profile_evidence(row)
    delta = row['delta']
    polls, records = delta['poll_calls'], delta['poll_records']
    require(0 <= delta['poll_merged'] <= polls <= records and (polls > 0) == (records > 0),
            'Invalid merchant delivery counts')
    timers = row['timers']['order']
    transactions = timers.get('mall_order_payment_merchant_transaction', {}).get('count')
    if result['eligible']:
        require(records >= row['paid'] and transactions is not None and transactions > 0,
                'Missing merchant processing evidence')
    result.update(records=records, merged=delta['poll_merged'], transactions=transactions,
                  records_per_poll=round(records / polls, 4) if polls else None,
                  ledger_inserts=row['sql_statements'].get('mall_order:INSERT:order_payment_ledger', {}).get('count'),
                  ack_ms=timers.get('mall_order_payment_dispatch_duration:send_to_ack', {}).get('mean_ms'),
                  listener_ms=timers.get('mall_order_payment_merchant_created_to_listener', {}).get('mean_ms'),
                  read_timeouts=delta['read_timeout'], lookups=row['requests'].get('payment_lookup', 0),
                  posting_p99=row['latency_ms'].get('posting', {}).get('p99'))
    return result


CAPTURE_QUEUE_EXITS = ('capacity', 'timeout', 'interrupted')


def capture_counters(payload, enabled, *, workers=1, observe_queue=False, batch_limit=None):
    def read(metric):
        value = lab.value(payload, 'mall_order_payment_capture_' + metric)
        require(value is not None and value >= 0 and value.is_integer(), 'Missing capture measurement')
        return int(value)

    require(type(workers) is int and (workers == 1 or workers == 2 and enabled)
            and read('guarded_batches_enabled') == read('enabled') == int(enabled)
            and read('workers') == (workers if enabled else 0),
            'Unverified guarded batch settings')
    counts = {'capture_' + key: read(key + '_total') for key in
              ('batches', 'batched', 'singles', 'fallback', 'failures', 'bypass')}
    if batch_limit is not None:
        require(enabled and workers == 1 and batch_limit in (16, 32) and read('guarded_batch_limit') == batch_limit,
                'Unverified guarded capture batch limit')
        for key in ('large_batches', 'large_rows'):
            count = read(key + '_total')
            require(batch_limit == 32 or count == 0, 'Large capture on the reference limit')
            counts['capture_' + key] = count
    if observe_queue:
        metric = 'mall_order_payment_capture_queue_exit_total'
        readings = [line for line in payload.splitlines() if line.startswith(metric + '{')]
        require(len(readings) == len(CAPTURE_QUEUE_EXITS), 'Unexpected capture queue exit series')
        for reason in CAPTURE_QUEUE_EXITS:
            value = lab.value(payload, metric, f'reason="{reason}"')
            require(value is not None and value >= 0 and value.is_integer(), 'Missing capture queue exit ' + reason)
            counts['capture_queue_' + reason] = int(value)
        counts['capture_queued'] = read('queue_seconds_count')
    return counts


def capture_evidence(row, enabled):
    result = profile_evidence(row)
    delta = row['delta']
    batches, batched = delta['capture_batches'], delta['capture_batched']
    singles = delta['capture_singles']
    require(2 * batches <= batched <= 16 * batches and (enabled or batched == 0), 'Invalid batch size')
    if result['eligible']:
        require(singles + batched == delta['guarded_committed'] == row['paid']
                and delta['capture_failures'] == 0, 'Unattributed charge')
    timers = row['timers']['order']
    result.update(batch_commits=batches, batch_rows=batched, singles=singles,
                  fallback=delta['capture_fallback'], bypass=delta['capture_bypass'],
                  queue_ms=timers.get('mall_order_payment_capture_queue', {}).get('mean_ms'),
                  inserts=row['sql_statements'].get('mall_order:INSERT:local_channel_charge', {}).get('count'),
                  pay_p99=row['latency_ms'].get('pay', {}).get('p99'))
    return result


def notification_evidence(row, coverage):
    lab.verify_coupon_groups(row, coverage)
    result = profile_evidence(row)
    delta = row['delta']
    result.update(lookups=row['requests'].get('receipt', 0),
                  retried=sum(group['retried'] for group in row['delivery_groups'].values()),
                  extended=delta['grace_extended'], confirmed=delta['grace_delivered'],
                  timed_out=delta['delivery_timeout'], saturated=delta['signal_saturated'],
                  late_near=delta['signal_late_near'], late_far=delta['signal_late_far'],
                  claim_rejected=delta['coupon-claim_concurrency'],
                  ready_p99=row['latency_ms'].get('ready', {}).get('p99'),
                  claim_p99=row['latency_ms'].get('claim', {}).get('p99'))
    return result


def wallet_evidence(row, prepared):
    result = profile_evidence(row)
    bound = row['delta'].get('wallet_bound')
    if prepared:
        require(bound is not None and bound >= row['verified_payments'], 'Missing wallet write evidence')
    else:
        require(bound is None, 'Unexpected direct wallet writes')
    wallet = row['timers']['coupon'].get('mall_coupon_issue_stage:wallet', {})
    result.update(bound=bound, writes=wallet.get('count'), wallet_ms=wallet.get('mean_ms'),
                  coupon_cores=row['cores']['coupon'], reads=row['requests'].get('receipt', 0),
                  ready_p99=row['latency_ms'].get('ready', {}).get('p99'))
    return result


def ledger_evidence(row, prepared):
    result = wallet_evidence(row, True)
    delta = row['delta']
    reads, inserts = delta.get('ledger_lookups'), delta.get('ledger_inserts')
    if prepared:
        require(reads is not None and inserts is not None and reads >= 0 and inserts >= row['verified_payments'],
                'Missing issuance evidence')
    else:
        require(reads is None and inserts is None, 'Unexpected direct issuance')
    times = row['timers']['coupon']
    result.update(lookups=reads, inserted=inserts,
                  admission_ms=times.get('mall_coupon_issue_stage:admission', {}).get('mean_ms'),
                  queue_ms=times.get('mall_coupon_issue_stage:admission_queue', {}).get('mean_ms'),
                  claim_p99=row['latency_ms'].get('claim', {}).get('p99'))
    return result


ACTIVITY_REASONS = ('local', 'reserve', 'both')


def claim_pressure(payload):
    result = {}
    for reason in ('sentinel_rejected', 'admission_overflow', 'admission_timeout', 'throttled'):
        value = lab.value(payload, 'mall_coupon_issue_operations_total', f'outcome="{reason}"')
        require(value is not None and value.is_integer() and value >= 0, 'Missing coupon admission counter')
        result['claim_' + reason] = int(value)
    return result


def activity_counters(payload):
    result = {}
    for reason in ACTIVITY_REASONS:
        value = lab.value(payload, 'mall_gateway_adaptive_activity_rejected_total',
                          'route="seckill-buy"', f'reason="{reason}"')
        require(value is not None and value.is_integer() and value >= 0, 'Missing activity attribution')
        result['activity_denied_' + reason] = int(value)
    return result


def activity_snapshot(payload):
    return {field: lab.value(payload, 'mall_gateway_adaptive_activity_last', 'route="seckill-buy"', f'field="{field}"')
            for field in ('held', 'local', 'allowance')}


def activity_totals(row):
    delta = row['delta']
    totals = {key: delta['activity_denied_' + key] for key in ACTIVITY_REASONS}
    require(min(totals.values()) >= 0 and sum(totals.values()) == delta['seckill-buy_saturated_activity'],
            'Unreconciled activity saturation')
    return totals


def query_sample(payload):
    view = {'result_503': lab.result_counters(payload)}
    for key in ('empty', 'recovered', 'unavailable', 'isolated'):
        count = lab.value(payload, 'mall_gateway_discovery_selection_total', 'client="mall-seckill-query"',
                          f'outcome="{key}"')
        require(count is None or count.is_integer() and count >= 0, 'Invalid query discovery count')
        view[key] = None if count is None else int(count)
    for key in ('limit', 'inflight'):
        reading = lab.value(payload, 'mall_gateway_adaptive_' + key, 'route="seckill-read"')
        require(reading is None or reading.is_integer() and reading >= 0, 'Invalid query concurrency')
        view[key] = None if reading is None else int(reading)
    for scope in ('activity', 'route'):
        count = lab.value(payload, 'mall_gateway_adaptive_saturated_total', 'route="seckill-buy"', f'scope="{scope}"')
        require(count is not None and count.is_integer() and count >= 0, 'Missing purchase rejection count')
        view['buy_' + scope] = int(count)
    return view


def check_ready_split(row):
    report = row.get('parallel_ready')
    if not row['paid']:
        require(report is None, 'Unexpected successful buyer timings')
        return
    require(isinstance(report, dict) and report.get('count') == row['paid'] == row['journey_ms']['samples'],
            'Unmatched parallel paths')
    ordered = [report[key] for key in ('coupon_last', 'order_last', 'tied')]
    require(all(type(n) is int and n >= 0 for n in ordered) and sum(ordered) == row['paid'], 'Unknown readiness owner')
    durations = report['mean_ms']
    require(set(durations) == {'overlap', 'coupon_tail', 'order_tail', 'dispatch'}
            and all(v >= 0 for v in durations.values())
            and abs(sum(durations.values()) - row['journey_ms']['mean']['ready']) <= 0.003, 'Overlapping ready time')
    for key in ('coupon_ms', 'order_ms'):
        timing = report[key]
        require(timing['count'] == row['paid'] and 0 <= timing['p50'] <= timing['p95'] <= timing['p99'],
                'Unmatched readiness distribution')


def quote_counters(payload, enabled, outcomes):
    counters = {}
    for outcome in outcomes:
        value = lab.value(payload, 'mall_checkout_quote_context_total', f'outcome="{outcome}"')
        require((enabled and value is not None and value.is_integer() and value >= 0)
                or (not enabled and value is None), 'Unexpected quote context metrics')
        counters['quote_' + outcome] = int(value or 0)
    return counters


def first_signal_counters(payload):
    prefix = 'mall_seckill_creation_read_'
    require(lab.value(payload, prefix + 'extended_percent') == 100, 'Wrong initial order wait rollout')
    result = {}
    for name in ('selected', 'granted', 'timeout'):
        val = lab.value(payload, prefix + 'extended_' + name + '_total')
        require(val is not None and val.is_integer() and val >= 0, 'Invalid extended order counter')
        result['first_extended_' + name] = int(val)
    for name in ('direct', 'signalled', 'timeout', 'skipped'):
        val = lab.value(payload, prefix + 'total', f'outcome="{name}"')
        require(val is not None and val.is_integer() and val >= 0, 'Invalid order wait observation')
        result['first_signal_' + name] = int(val)
    return result


def verify_first_signal(row, enabled):
    d = row['delta']
    outcomes = [d['first_signal_' + key] for key in ('direct', 'signalled', 'timeout', 'skipped')]
    selected, granted, expired = (d['first_extended_' + key] for key in ('selected', 'granted', 'timeout'))
    waits = row['creation_wait_reads']
    require(min(outcomes) >= 0 and 0 <= expired <= granted <= selected <= waits <= row['launched']
            and sum(outcomes) <= selected and expired <= outcomes[2], 'Mismatched order signal counters')
    if not enabled:
        require(waits == 0, 'Reference used an order signal')
    elif row['audit_passed']:
        require(waits == selected == sum(outcomes) and waits + row['requests'].get('admission', 0) >= row['paid']
                and row['requests'].get('result', 0) >= row['paid'], 'Unverified first order lookup')
        if row['kind'] == 'probe':
            require(waits > 0, 'No confirmed order exercised the signal')


def verify_retry_times(row, earlier):
    timing = row.get('retry_times')
    require(timing is not None and timing['quick'] is earlier and timing['count'] == row['paid'],
            'Wrong retry timing population')
    require(timing['slow_count'] == (row['paid'] + 99) // 100, 'Inconsistent slow buyers')
    for lane, operation, maximum in (('receipts', 'receipt', 5), ('results', 'result', 14)):
        observed = timing[operation + '_reads']
        accelerated = timing['earlier_' + lane]
        multiple = timing['repeated_' + lane]
        require(all(type(value) is int and value >= 0 for value in (observed, accelerated, multiple))
                and accelerated <= multiple <= timing['count'] and (earlier or not accelerated)
                and multiple * 2 <= observed <= min(timing['count'] * maximum, row['requests'].get(operation, 0)),
                'Invalid bounded reads')
        if operation == 'result':
            require(observed >= row['paid'] + multiple, 'Missing visible orders')
        if row['audit_passed']:
            require(observed == row['requests'].get(operation, 0), 'Missing matched read samples')
    if not row['paid']:
        require(timing['mean'] is None and timing['slow'] is None, 'No buyer completed')
        return
    for field, source in (('mean', 'mean'), ('slow', 'slowest_one_percent_mean')):
        values = timing[field]
        reference = row['journey_ms'][source]
        require(all(values[k] >= 0 for k in ('timer', 'http', 'other', 'both', 'coupon', 'order', 'requested'))
                and values['both'] <= min(values['coupon'], values['order']) + 0.001
                and values['both'] <= values['timer'] + 0.001
                and max(values['order'], values['coupon']) <= values['ready'] + 0.001
                and abs(values['timer'] + values['http'] + values['other'] - values['ready']) <= 0.003
                and values['ready'] == reference['ready'] and values['checkout'] == reference['checkout'],
                'Invalid request and sleep split')


def check_quote_path(row, enabled):
    d = row['delta']
    issued, used, fallback = (d['quote_' + k] for k in ('issued', 'used', 'fallback'))
    calls = row['requests'].get('quote', 0)
    rpc = row['timers']['coupon'].get('mall_internal_http:mall-order-service:getOrder:200', {}).get('count', 0)
    require(min(issued, used, fallback) >= 0 and used + fallback <= calls, 'Unattributed quote requests')
    if enabled:
        require(used <= issued, 'Unverified price context')
        if row['audit_passed']:
            require(used > 0 and used + fallback == calls == row['paid'] and rpc == fallback,
                    'Missing verified quote savings')
    else:
        require(issued == used == fallback == 0, 'Unexpected context in control')
        if row['audit_passed']:
            require(rpc == calls == row['paid'], 'Missing authoritative quote lookup')
    return dict(issued=issued, used=used, fallback=fallback, rpc=rpc, requests=calls)


def binding_updates(sql):
    result = dict(bind_plain=0, bind_guarded=0)
    raw = sql("""
        SELECT IF(LOCATE('LOCAL_CHANNEL_CHARGE', normalized) > 0, 'guarded', 'plain'),
               SUM(SUM_ROWS_AFFECTED)
        FROM (
          SELECT UPPER(REPLACE(REPLACE(TRIM(DIGEST_TEXT),CHAR(96),''),' ','')) AS normalized, SUM_ROWS_AFFECTED
          FROM performance_schema.events_statements_summary_by_digest
          WHERE SCHEMA_NAME='mall_order' AND DIGEST_TEXT IS NOT NULL
        ) binds
        WHERE LOCATE('UPDATESECKILL_ORDERSETCOUPON_ID=', normalized)=1
          AND LOCATE('DISCOUNT_AMOUNT=', normalized)>0 AND LOCATE('PAY_AMOUNT=', normalized)>0
          AND LOCATE('CASE', normalized)=0
        GROUP BY 1
    """)
    seen = set()
    for line in raw.splitlines():
        if not line.strip():
            continue
        mode, count = line.split()
        require(mode in ('plain', 'guarded') and mode not in seen and count.isdigit(), 'Invalid binding digest')
        seen.add(mode)
        result['bind_' + mode] = int(count)
    return result


def binding_lookups(payload):
    result = {}
    for stage, outcome in (('combined_prefetch', 'hit'), ('combined_prefetch', 'miss'),
                           ('lookup_existing', 'miss'), ('load_coupon', 'hit')):
        value = lab.value(payload, 'mall_coupon_lock_stage_calls_total', f'stage="{stage}"', f'result="{outcome}"')
        require(value is not None and value.is_integer() and value >= 0, 'Missing coupon binding stage')
        result[stage + '_' + outcome] = int(value)
    return result


def check_binding_reads(row, combined):
    delta = row['delta']
    active, disabled = ('bind_guarded', 'bind_plain') if combined else ('bind_plain', 'bind_guarded')
    require(delta[disabled] == 0 and delta[active] >= row['paid'], 'Unexpected order binding path')
    require(delta['hits_batch_quota_read'] == delta['hits_optimistic_confirm'] == 0,
            'Unexpected issuance changes')
    require(min(delta[name] for name in ('combined_prefetch_hit', 'combined_prefetch_miss',
                                         'lookup_existing_miss', 'load_coupon_hit')) >= 0, 'Reset binding counters')
    if combined:
        require(delta['combined_prefetch_hit'] >= row['paid'], 'Combined coupon read not exercised')
    else:
        require(delta['combined_prefetch_hit'] == delta['combined_prefetch_miss'] == 0
                and min(delta['lookup_existing_miss'], delta['load_coupon_hit']) >= row['paid'],
                'Missing separate coupon reads')
    if row['audit_passed']:
        require(delta[active] == row['planned'] and delta['combined_prefetch_miss'] == 0, 'Unexpected binding count')
        if combined:
            require(delta['lookup_existing_miss'] == delta['load_coupon_hit'] == 0, 'Unexpected prefetch fallback')


def node_evidence(row, inline):
    samples = row['admission_times']
    info = samples.get('redis_run_id', {})
    reserve = samples.get('redis_reserve', {})
    calls = reserve.get('count', 0)
    identity = info.get('count', 0)
    require(calls >= row['paid'] and calls > 0 and (identity == 0 if inline else identity >= calls),
            'Serving node identity path not verified')
    require(reserve['outcomes'].get('ok', 0) >= row['paid'], 'Missing successful Redis reservations')
    return dict(reservations=calls, identity_requests=identity, reserve_ms=reserve['mean_ms'],
                identity_ms=info.get('mean_ms'), paid=row['paid'], activity_denied=activity_totals(row))


def admission_times(row):
    counters = row['timers']['seckill']
    samples = {}
    for stage in lab.profile.FENCE_PHASES:
        prefix = lab.profile.FENCE_TIMER + ':purchase:' + stage + ':'
        readings = {key[len(prefix):]: metric for key, metric in counters.items() if key.startswith(prefix)}
        if not readings:
            continue
        count = sum(metric['count'] for metric in readings.values())
        total = sum(metric['total_ms'] for metric in readings.values())
        require(count > 0 and total >= 0, 'Invalid purchase timing')
        samples[stage] = dict(count=count, mean_ms=round(total / count, 3),
                              outcomes={key: entry['count'] for key, entry in readings.items()})
    if row['audit_passed']:
        for stage in ('fence_pre_lock_wait', 'fence_pre_sync', 'redis_reserve', 'kafka_produce',
                      'fence_arbitrate_lock_wait', 'fence_arbitrate_sync'):
            require(samples.get(stage, {}).get('count', 0) >= row['paid'], 'Missing purchase interval ' + stage)
        require(samples['fence_pre_lock_wait']['outcomes'] == samples['fence_pre_sync']['outcomes'],
                'Inconsistent pre-reservation fence measurements')
    return samples


def sales_counters(payload, enabled):
    require(lab.value(payload, 'mall_seckill_sales_fast_enabled') == int(enabled), 'Unexpected sales writer')
    result = {}
    for key in ('batches', 'rows', 'rereads'):
        count = lab.value(payload, 'mall_seckill_sales_fast_' + key + '_total')
        require(count is not None and count >= 0 and count.is_integer() and (enabled or count == 0),
                'Missing or inconsistent sales counter')
        result['sales_' + key] = int(count)
    return result


def verify_sales_links(sql, row, orders, paid):
    activity, _, first = cloud_expiry.cohort(row)
    raw = sql(f"""
        SELECT COUNT(*),
            COALESCE(SUM(CASE WHEN o.status=1 AND c.quantity=o.quantity AND c.quantity=1 THEN 1 ELSE 0 END),0),
            COALESCE(SUM(CASE WHEN o.status=2 AND o.stock_restored=1 AND c.quantity=0 THEN 1 ELSE 0 END),0)
        FROM mall_seckill.seckill_sold_contribution c
        LEFT JOIN mall_order.seckill_order o ON o.activity_id=c.activity_id AND o.order_id=c.order_id
            AND CAST(o.order_id AS BINARY)=CAST(c.order_id AS BINARY) AND o.event_flags=0
            AND o.user_id BETWEEN {first} AND {first + row['planned'] - 1}
        WHERE c.activity_id={activity}
    """)
    count, confirmed, returned = map(int, raw.split())
    require(count == orders == confirmed + returned and confirmed == paid, 'Incorrect per-order sales contributions')
    return dict(orders=count, paid=confirmed, released=returned)


def sales_evidence(row, enabled):
    result = wallet_evidence(row, True)
    delta, sql = row['delta'], row['sql_statements']
    fast, batches = delta['sales_rows'], delta['sales_batches']
    require(0 <= batches <= fast <= row['sales_links']['orders'] and (enabled or fast == 0),
            'Inconsistent sales attribution')
    if enabled and result['eligible']:
        require(fast > 0 and batches > 0, 'Missing sales fast path coverage')
    result.update(fast=fast, batches=batches, rereads=delta['sales_rereads'], links=row['sales_links'],
                  reads_contribution=sql.get('mall_seckill:SELECT:seckill_sold_contribution', {}).get('count', 0),
                  activity_reads=sql.get('mall_seckill:SELECT:seckill_activity', {}).get('count', 0),
                  sales_overdue=delta['blocked_sales_overdue'], seckill_cores=row['cores']['seckill'])
    return result


def check_bound_payments(subject):
    probes = [r for r in subject['stages'] if r['kind'] == 'probe']
    preparations = subject.get('preparation', [])
    plan = lab.probe_plan('bound-capture')
    require(subject['workload'] == 'bound-capture' and subject['inflight_limit'] == 512
            and not subject['posting_pair'] and not subject['coupon_trial']
            and not subject['creation_pair'] and subject['combined_quota'] and subject['identity_reuse']
            and subject['await_delivery'] and 0 < len(probes) == len(preparations) <= len(plan),
            'Invalid prebound probe configuration')
    for row, pre, (_, rate, seconds) in zip(probes, preparations, plan):
        count = rate * seconds
        require(row['rate'] == pre['rate'] == rate and row['seconds'] == seconds
                and row['scope'] == 'bound-payment'
                and row['first'] == pre['first'] and row['activity'] == pre['activity'] and row['template'] == pre['template']
                and row['planned'] == pre['matched'] == pre['prepared'] == pre['requests'].get('apply') == count
                and pre['pace'] == lab.preparation_rate('bound-capture', count)
                and not {'pay', 'payment_lookup'}.intersection(pre['requests'])
                and set(row['requests']) <= {'pay', 'payment_lookup'}
                and row['requests'].get('pay', 0) == row['launched']
                and row['final_counts']['orders'] == row['final_counts']['wallet'] == count,
                'Payment cohort and measured requests disagree')
    require(all(lab.eligible(row) for row in probes[:-1]), 'Input increased after an ineligible payment probe')


def compare_profiles(control, candidate):
    keys = ('revision', 'experiment', 'workload', 'cpu_set', 'mode', 'durability', 'services',
            'observed_limits', 'partitions', 'buckets', 'guarded_capture_percent', 'payment_priority',
            'inflight_limit', 'merge_merchant_poll', 'await_delivery', 'await_posting', 'creation_pair', 'coupon_trial',
            'first_coupon_read_ms', 'gateway_observation', 'identity_reuse', 'combined_quota')
    dispatch = control['experiment'] == 'checkout-dispatch'
    prebound = control['experiment'] == 'checkout-charges'
    capture = prebound or control['experiment'] == 'checkout-capture'
    notify = control['experiment'] == 'checkout-notify'
    sales = control['experiment'] == 'checkout-sales'
    ledger = control['experiment'] == 'checkout-ledger'
    mixed = control['experiment'] == 'checkout-relay'
    protect = control['experiment'] == 'checkout-protect'
    if protect:
        keys = tuple(k for k in keys if k != 'payment_priority')
        require(control['payment_priority'] == 'shadow' and candidate['payment_priority'] == 'enforce',
                'Payment priority must compare observation with enforcement')
    signal = control['experiment'] == 'checkout-signal'
    pacing = signal or protect or mixed or control['experiment'] == 'checkout-recheck'
    quoting = pacing or control['experiment'] == 'checkout-quote'
    binding = quoting or control['experiment'] == 'checkout-bind'
    budget = binding or control['experiment'] == 'checkout-budget'
    lean = budget or control['experiment'] == 'checkout-lean'
    serving = lean or control['experiment'] == 'checkout-node'
    wallet = sales or ledger or serving or control['experiment'] == 'checkout-wallet'
    require(control['phase'] == 'checkout path reconciled'
            and (wallet or notify or capture or dispatch or control['experiment'] == 'checkout-tuned')
            and all(control[k] == candidate[k] for k in keys), 'Inconsistent checkout profiles')
    for subject, second in ((control, False), (candidate, True)):
        tuned = dispatch or (control['experiment'] == 'checkout-tuned' and second)
        low_overhead = budget or tuned or (lean and second)
        require(subject['passed'] and subject['route'] == 'gateway' and subject['gateway_observation']
                and subject['second_stack'] == second
                and subject['local_session_state'] == low_overhead and subject['optimized_pricing'] == tuned
                and subject['merchant_batch_limit'] == (16 if tuned else 8)
                and subject['outbox_wake_delay_ms'] == (25 if tuned or (mixed and second) else 0)
                and subject['background_order_flags'] == cloud_background.settings(low_overhead), 'Unverified checkout profile')
        if wallet:
            require(subject['prepared_wallet'] == (sales or ledger or serving or second) and subject['await_delivery'] and subject['coupon_trial']
                    and not subject['creation_pair'], 'Inconsistent wallet settings')
        if mixed:
            require(subject['mixed_ack'] is second and subject['payment_priority'] == 'off', 'Unexpected outbox layout')
        if binding:
            require(subject['combined_binding'] is (quoting or second), 'Unexpected binding comparison configuration')
        if quoting:
            require(subject['quote_context'] is (pacing or second) and subject['focused_quote'], 'Inconsistent quote context')
        if signal:
            require(subject['first_signal'] is second, 'Incorrect signal assignment')
        if pacing:
            require(subject['retry_pacing'] == ('earlier' if signal or (second and not (protect or mixed)) else 'control')
                    and subject['first_coupon_read_ms'] == 400, 'Unexpected retry plan')
        if budget:
            require(subject['grace_deadline_ms'] == (350 if binding or second else 250)
                    and subject.get('grace_coverage', 50) == 50, 'Unverified grace deadline comparison')
        if serving:
            require(subject['check_serving_node'] == (lean or second) and not subject.get('fast_sales')
                    and not subject.get('prepared_ledger'), 'Inconsistent serving node experiment')
        if ledger:
            require(subject['prepared_ledger'] == second and not subject.get('fast_sales'),
                    'Inconsistent claim ledger experiment')
        if sales:
            require(subject['fast_sales'] == second, 'Inconsistent sales layout')
        if notify:
            require(subject['grace_coverage'] == (100 if second else 50)
                    and subject['coupon_trial'] and subject['await_delivery'] and not subject['creation_pair']
                    and subject['first_coupon_read_ms'] == 400, 'Inconsistent notification settings')
        if prebound:
            check_bound_payments(subject)
        if capture:
            require(subject['guarded_batches'] == second and subject['guarded_capture_percent'] == 100
                    and subject['await_posting'] and subject['merge_merchant_poll'], 'Inconsistent capture settings')
        if dispatch:
            require(subject['capture_linger_ms'] == (48 if second else 1) and subject['await_posting']
                    and subject['merge_merchant_poll'], 'Unexpected merchant dispatch settings')
    scope = 'bound-payment' if prebound else 'journey'
    left, right = matched_probes(control, scope), matched_probes(candidate, scope)
    comparison = []
    for rate, seconds in sorted(left.keys() & right.keys()):
        a, b = (table[rate, seconds] for table in (left, right))
        require(a['planned'] == b['planned'] == rate * seconds and a['first'] == b['first'], 'Inconsistent profile buyers')
        if serving:
            if binding:
                check_binding_reads(a, quoting)
                check_binding_reads(b, True)
            if quoting:
                check_quote_path(a, pacing)
                check_quote_path(b, True)
            if signal:
                verify_first_signal(a, False)
                verify_first_signal(b, True)
            if pacing:
                verify_retry_times(a, signal)
                verify_retry_times(b, not (protect or mixed))
            if mixed:
                require(a['mixed_outbox'] == verify_mixed_ack(a, False) and b['mixed_outbox'] == verify_mixed_ack(b, True),
                        'Inconsistent mixed outbox comparison')
            if protect:
                require(a['intake_impact'] == intake_impact(a, False) and b['intake_impact'] == intake_impact(b, True),
                        'Inconsistent payment priority evidence')
            if lean:
                check_ready_split(a)
                check_ready_split(b)
            comparison.append(dict(rate=rate, seconds=seconds,
                                   reference=profile_evidence(a) | node_evidence(a, lean),
                                   tuned=profile_evidence(b) | node_evidence(b, True)))
        elif ledger:
            comparison.append(dict(rate=rate, seconds=seconds, reference=ledger_evidence(a, False),
                                   tuned=ledger_evidence(b, True)))
        elif sales:
            comparison.append(dict(rate=rate, seconds=seconds, reference=sales_evidence(a, False),
                                   tuned=sales_evidence(b, True)))
        elif wallet:
            comparison.append(dict(rate=rate, seconds=seconds, reference=wallet_evidence(a, False),
                                   tuned=wallet_evidence(b, True)))
        elif notify:
            comparison.append(dict(rate=rate, seconds=seconds, reference=notification_evidence(a, 50),
                                   tuned=notification_evidence(b, 100)))
        elif capture:
            comparison.append(dict(rate=rate, seconds=seconds, reference=capture_evidence(a, False),
                                   tuned=capture_evidence(b, True)))
        else:
            evidence = dispatch_evidence if dispatch else profile_evidence
            comparison.append(dict(rate=rate, seconds=seconds, reference=evidence(a), tuned=evidence(b)))
    require(comparison, 'No common checkout rate')
    return comparison


def matched_probes(data, scope='journey'):
    rows = [r for r in data['stages'] if r['kind'] == 'probe']
    indexed = {(r['rate'], r['seconds']): r for r in rows}
    require(len(indexed) == len(rows) and all(r['scope'] == scope for r in rows), 'Invalid checkout probes')
    return indexed


def compare_intake(control, candidate):
    require(control['passed'] and candidate['passed'] and control['phase'] == 'checkout path reconciled'
            and not control['second_stack'] and candidate['second_stack']
            and control['payment_priority'] == 'shadow' and candidate['payment_priority'] == 'enforce',
            'Missing matched protected comparison')
    keys = ('revision', 'experiment', 'route', 'workload', 'mode', 'partitions', 'buckets', 'services', 'cpu_set',
            'durability', 'observed_limits', 'coupon_trial', 'creation_pair', 'guarded_capture_percent',
            'merge_merchant_poll', 'await_posting', 'await_delivery', 'combined_quota', 'identity_reuse')
    require(control['experiment'] in ('checkout-intake', 'checkout-protect') and control['route'] == 'gateway'
            and all(control[key] == candidate[key] for key in keys), 'Inconsistent protected comparison inputs')

    shadow, enforce = matched_probes(control), matched_probes(candidate)
    results = []
    for rate, seconds in sorted(shadow.keys() & enforce.keys()):
        a, b = (table[rate, seconds] for table in (shadow, enforce))
        require(a['planned'] == b['planned'] == rate * seconds and a['first'] == b['first'],
                'Different buyer cohorts')
        left, right = payment_summary(a), payment_summary(b)
        require(not left['intake_rejected'] and not right['intake_observed'], 'Inverted admission decisions')
        results.append(dict(rate=rate, seconds=seconds, shadow=left, enforce=right,
                            exercised=right['intake_rejected'] > 0,
                            paid_delta=right['client_paid'] - left['client_paid'],
                            pay_rejection_delta=right['pay_rejected'] - left['pay_rejected']))
    require(results, 'No matched priority probe')
    return results


class PathRunner(lab.Runner):
    def __init__(self, stack, route, experiment='checkout-paths'):
        single = experiment in ('checkout-ready', 'checkout-window')
        self.dispatch_trial = experiment == 'checkout-dispatch'
        self.hotspots = experiment == 'checkout-hotspots'
        self.query_trial = experiment == 'checkout-query'
        self.signal_trial = experiment == 'checkout-signal'
        self.protection_trial = experiment == 'checkout-protect'
        self.mix_trial = experiment == 'checkout-relay'
        self.pacing_trial = self.signal_trial or self.protection_trial or self.mix_trial or experiment == 'checkout-recheck'
        self.quote_trial = self.pacing_trial or experiment == 'checkout-quote'
        self.previous_quote_lookup = None
        self.binding_trial = self.quote_trial or experiment == 'checkout-bind'
        self.budget_trial = self.binding_trial or experiment == 'checkout-budget'
        self.lean_trial = self.budget_trial or experiment == 'checkout-lean'
        self.node_trial = self.lean_trial or experiment == 'checkout-node'
        self.fence_trial = self.query_trial or experiment == 'checkout-fence'
        self.time_admission = self.fence_trial or self.node_trial
        require(not (self.hotspots or self.fence_trial) or lab.SECOND_STACK, 'Sampling requires one protected stack')
        self.prebound = experiment == 'checkout-charges'
        self.capture_trial = self.prebound or experiment == 'checkout-capture'
        self.notify_trial = experiment == 'checkout-notify'
        self.sales_trial = experiment == 'checkout-sales'
        self.ledger_trial = experiment == 'checkout-ledger'
        self.wallet_trial = self.sales_trial or self.ledger_trial or self.time_admission or experiment == 'checkout-wallet'
        self.profile_trial = experiment in ('checkout-tuned', 'checkout-dispatch', 'checkout-capture',
                                            'checkout-hotspots', 'checkout-notify', 'checkout-wallet', 'checkout-charges',
                                            'checkout-sales', 'checkout-ledger', 'checkout-fence', 'checkout-query', 'checkout-node', 'checkout-lean', 'checkout-budget', 'checkout-bind', 'checkout-quote', 'checkout-recheck', 'checkout-signal', 'checkout-protect', 'checkout-relay')
        require(single or self.profile_trial or experiment in ('checkout-paths', 'checkout-grace', 'checkout-intake', 'checkout-background', 'checkout-jdbc'),
                'Unexpected path experiment')
        self.background = self.profile_trial or experiment == 'checkout-background'
        crossed = single or experiment == 'checkout-background'
        require(not single or lab.SECOND_STACK, 'Order readiness requires the protected stack')
        intake = self.protection_trial or experiment == 'checkout-intake'
        self.jdbc_trial = self.profile_trial or experiment == 'checkout-jdbc'
        expected = 'gateway' if intake or self.background or self.jdbc_trial or lab.SECOND_STACK else 'direct'
        require(route == expected, 'Unexpected path layout')
        super().__init__(stack, 1, 'bound-capture' if self.prebound else 'target')
        self.direct = route == 'direct'
        if self.hotspots:
            self.profiling = True
            self.data['sample_scope'] = 'middle-probe-window'
        if intake:
            self.gateway_mode = 'priority-on' if lab.SECOND_STACK else 'priority-control'
            self.data['payment_priority'] = lab.PRIORITY_RUNS[self.gateway_mode]
        self.data.update(route=route, lag_source='standalone' if self.direct else 'gateway',
                         experiment=experiment, coupon_trial=experiment != 'checkout-paths' and not self.prebound,
                         creation_pair=crossed,
                         order_wait_trial=experiment == 'checkout-window',
                         service_limits='unchanged', second_stack=lab.SECOND_STACK)
        if self.direct:
            self.ports = {k: v for k, v in lab.PORTS.items() if k != 'gateway'}
            self.data.update(identity_reuse=False, combined_quota=False, gateway_observation=False)
        self.data['services'] = sorted(self.ports)
        tuned = self.dispatch_trial or (lab.SECOND_STACK and not (self.capture_trial or self.notify_trial or self.wallet_trial))
        if self.wallet_trial:
            self.data['prepared_wallet'] = self.sales_trial or self.ledger_trial or self.node_trial or lab.SECOND_STACK
        if self.node_trial:
            self.data['check_serving_node'] = self.lean_trial or lab.SECOND_STACK
        if self.ledger_trial:
            self.data['prepared_ledger'] = lab.SECOND_STACK
        if self.sales_trial:
            self.data['fast_sales'] = lab.SECOND_STACK
        if self.notify_trial:
            self.data['grace_coverage'] = 100 if lab.SECOND_STACK else 50
        if self.capture_trial:
            self.data['guarded_batches'] = lab.SECOND_STACK
        if self.binding_trial:
            self.data['combined_binding'] = self.quote_trial or lab.SECOND_STACK
        if self.signal_trial:
            self.data['first_signal'] = lab.SECOND_STACK
        if self.pacing_trial:
            earlier = self.signal_trial or (lab.SECOND_STACK and not (self.protection_trial or self.mix_trial))
            self.data['retry_pacing'] = 'earlier' if earlier else 'control'
        if self.quote_trial:
            self.data['quote_context'] = self.pacing_trial or lab.SECOND_STACK
            if self.data['quote_context']:
                self.context_key = secrets.token_hex(32)
        if self.budget_trial:
            self.data['grace_deadline_ms'] = 350 if self.binding_trial or lab.SECOND_STACK else 250
        low_overhead = self.budget_trial or tuned or (self.lean_trial and lab.SECOND_STACK)
        if self.jdbc_trial:
            self.data['local_session_state'] = low_overhead
        if self.profile_trial:
            self.data.update(optimized_pricing=tuned, outbox_wake_delay_ms=25 if tuned else 0,
                             merchant_batch_limit=16 if tuned else 8)
        if self.mix_trial:
            self.data['mixed_ack'] = lab.SECOND_STACK
            self.data['outbox_wake_delay_ms'] = 25 if lab.SECOND_STACK else 0
        if self.dispatch_trial:
            self.data['capture_linger_ms'] = 48 if lab.SECOND_STACK else 1
        if self.background:
            self.data['background_order_flags'] = cloud_background.settings(low_overhead)
            self.fetch_times = []

    def schedule(self):
        if self.prebound:
            return super().schedule()
        return [step for step in path_schedule() if not self.hotspots or step[1] <= 60]

    def capture_profiles(self):
        if not self.hotspots:
            return super().capture_profiles()
        try:
            rows = self.data['stages']
            require(len(rows) == len(self.sample_windows), 'Unmatched sampling windows')
            self.sample_windows = [sample_interval(row, bounds) for row, bounds in zip(rows, self.sample_windows)]
            super().capture_profiles()
            for row in rows:
                if row['kind'] == 'probe':
                    row['sample_totals'] = sample_totals(row, self.ports)
            self.data['recording_complete'] = True
        except Exception as error:
            self.data.update(recording_complete=False, recording_error=type(error).__name__)
        self.save()

    def service_environment(self, service):
        env = super().service_environment(service)
        if self.quote_trial and self.data['quote_context'] and service in ('coupon', 'seckill'):
            return dict(env, MALL_QUOTE_CONTEXT_KEY=self.context_key)
        return env

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if self.quote_trial and service in ('coupon', 'seckill'):
            options.append('--mall.checkout.quote-context.enabled=' + str(self.data['quote_context']).lower())
        if self.mix_trial and service == 'order':
            options.append('--mall.order.outbox-combined-ack=' + str(self.data['mixed_ack']).lower())
        if self.signal_trial and service == 'seckill':
            options.extend(['--mall.seckill.result.await-creation=true', '--mall.seckill.result.extended-wait-percent=100'])
        if self.data['order_wait_trial'] and service == 'seckill':
            options.append('--mall.seckill.result.extended-wait-percent=50')
        if self.jdbc_trial and service in ('order', 'coupon', 'seckill'):
            flag = str(self.data['local_session_state']).lower()
            options.append('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=' + flag)
        if self.background and service == 'order':
            options.extend(self.data['background_order_flags'])
        if self.profile_trial and service == 'order':
            reference = '--mall.order.payment.merchant-batch-size=8'
            require(options.count(reference) == 1, 'Unexpected merchant settings')
            options[options.index(reference)] = '--mall.order.payment.merchant-batch-size=' + str(self.data['merchant_batch_limit'])
        if self.capture_trial and service == 'order':
            enabled = str(self.data['guarded_batches']).lower()
            options.extend(['--mall.order.payment.capture-batches=' + enabled,
                            '--mall.order.payment.guarded-batches=' + enabled,
                            '--mall.order.payment.capture-workers=1'])
        if self.dispatch_trial and service == 'order':
            reference = '--mall.order.payment.capture-linger-ms=1'
            require(options.count(reference) == 1, 'Unexpected dispatch settings')
            options[options.index(reference)] = '--mall.order.payment.capture-linger-ms=' + str(self.data['capture_linger_ms'])
        if self.query_trial and service == 'gateway':
            options.append('--mall.gateway.seckill.isolate-query-discovery=true')
        if self.budget_trial and service == 'coupon':
            enabled = self.data['grace_deadline_ms'] == 350
            options.append('--mall.coupon.issue.extended-delivery-budget=' + str(enabled).lower())
        if self.node_trial and service == 'seckill':
            options.append('--mall.seckill.kafka-durable.check-serving-node=' + str(self.data['check_serving_node']).lower())
        if self.sales_trial and service == 'seckill':
            options.append('--mall.seckill.sales.fast-insert=' + str(self.data['fast_sales']).lower())
        if self.ledger_trial and service == 'coupon':
            options.append('--mall.coupon.issue.prepared-ledger=' + str(self.data['prepared_ledger']).lower())
        if self.wallet_trial and service == 'coupon':
            options.append('--mall.coupon.issue.prepared-wallet=' + str(self.data['prepared_wallet']).lower())
        if (self.data['coupon_trial'] or self.prebound) and service == 'coupon':
            options.append('--mall.coupon.issue.delivery-grace-percent=' + str(self.data.get('grace_coverage', 50)))
        return options

    def launch(self):
        if self.direct:
            self.phase('standalone delivery observer')
            self.observer = start_observer(self)
        super().launch()
        require(set(self.apps) == set(self.ports), 'Unexpected application set')
        seckill = lab.fetch(self.ports['seckill'], 'prometheus')
        coupon = lab.fetch(self.ports['coupon'], 'prometheus')
        self.data['observed_limits'] = {
            'buy': local_rule(seckill, 'mall_seckill_local', 'qps'),
            'claim': local_rule(coupon, 'mall_coupon_claim_local', 'limit')}
        if self.background:
            self.phase('idle consumer baseline')
            before = cloud_background.counters(lab.fetch(self.ports['order'], 'prometheus'))
            start = time.monotonic()
            time.sleep(4)
            self.check_apps()
            after = cloud_background.counters(lab.fetch(self.ports['order'], 'prometheus'))
            self.data['idle_consumers'] = cloud_background.idle(before, after, time.monotonic() - start)
            self.data['empty_offsets'] = cloud_background.observe_offsets(self.name)
            self.save()
        if self.direct:
            lab.check_loopback(lab.PORTS['gateway'])

    def delivery(self):
        require(self.observer.poll() is None, 'Delivery observer exited')
        self.observer.stdin.write('read\n')
        self.observer.stdin.flush()
        return parse_delivery(read_line(self.observer, 5))

    def ready(self):
        if not self.direct:
            return super().ready()
        self.check_apps()
        require(set(self.apps) == {'order', 'coupon', 'seckill'}, 'Direct path requires exactly three applications')
        delivery = self.delivery()
        sale = lab.fetch(lab.PORTS['seckill'], 'prometheus')
        checks = dict(consumers=int(bool(delivery and delivery['ready'])),
                      healthy=lab.value(sale, 'mall_seckill_admission_backlog_healthy'),
                      protection=lab.value(sale, 'mall_seckill_kafka_durable_protection_healthy'))
        self.data['guards'] = checks
        return all(v == 1 for v in checks.values())

    def delivery_sample(self, elapsed=None):
        if not self.direct:
            gauge = lab.fetch(lab.PORTS['gateway'], 'prometheus')
            lag = lab.value(gauge, 'mall_gateway_adaptive_kafka_lag')
            sample = lab.sample_routes(gauge, elapsed) if elapsed is not None else {}
            if self.hotspots and elapsed is not None:
                sample['payment'] = payment_sample(gauge)
            if self.time_admission and elapsed is not None:
                sample['queries'] = query_sample(gauge)
                sample['last_activity_denial'] = activity_snapshot(gauge)
            readiness = [lab.value(gauge, 'mall_gateway_delivery_ready', f'group="{group}"')
                         for group in (lab.GROUP, 'seckill-sold-counter-group')]
            require(all(v in (0, 1) for v in readiness), 'Missing protected consumer observation')
            sales = lab.value(gauge, 'mall_gateway_delivery_lag', 'group="seckill-sold-counter-group"')
            covered = [lab.value(gauge, 'mall_gateway_delivery_covered', f'group="{group}"')
                       for group in (lab.GROUP, 'seckill-sold-counter-group')]
            require(all(v in (0, 1) for v in covered), 'Missing protected consumer coverage')
            if lag is None or lag < 0 or sales is None or sales < 0 or not all(covered):
                return None, dict(at=elapsed, covered=False)
            sample.update(ready=all(readiness), orders=lag, sales=sales, covered=True)
            return lag, sample
        metrics = self.delivery()
        if not metrics:
            return None, dict(at=elapsed, covered=False)
        return metrics['orders'], dict(at=elapsed, covered=True, **metrics)

    def observed_gateway_counters(self, payload):
        return activity_counters(payload) if self.time_admission else {}

    def read_timers(self):
        snapshot = super().read_timers()
        if self.quote_trial:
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

    def gateway_counters(self):
        return {} if self.direct else super().gateway_counters()

    def counters(self):
        counts = super().counters()
        if self.quote_trial:
            data = lab.fetch(self.ports['seckill'], 'prometheus')
            counts.update(quote_counters(data, self.data['quote_context'], ('issued',)))
            if self.signal_trial:
                counts.update(first_signal_counters(data))
        if self.binding_trial:
            counts.update(binding_updates(self.sql))
        if self.sales_trial:
            counts.update(sales_counters(lab.fetch(self.ports['seckill'], 'prometheus'), self.data['fast_sales']))
        return counts

    def observed_coupon_counters(self, payload):
        if not self.wallet_trial:
            return {}
        mode = 'prepared' if self.data.get('prepared_ledger') else 'mapper'
        counts = cloud_claims.ledger_measurements(payload, mode)
        if self.quote_trial:
            counts.update(quote_counters(payload, self.data['quote_context'], ('used', 'fallback')))
        if self.binding_trial:
            counts.update(binding_lookups(payload))
        if self.budget_trial:
            require(lab.value(payload, 'mall_coupon_issue_receipt_grace_deadline_ms') == self.data['grace_deadline_ms'],
                    'Unexpected coupon wait budget')
        if self.time_admission:
            counts.update(claim_pressure(payload))
        bound = cloud_claims.verify_wallet_arm(payload, self.data['prepared_wallet'])
        if bound is not None:
            counts['wallet_bound'] = int(bound)
        return counts

    def observed_order_counters(self, payload):
        if self.profile_trial:
            require(lab.value(payload, 'mall_order_payment_merchant_batch_limit') == self.data['merchant_batch_limit'],
                    'Wrong merchant batch limit')
        if self.dispatch_trial:
            require(lab.value(payload, 'mall_order_payment_dispatch_linger_ms') == self.data['capture_linger_ms'],
                    'Wrong merchant dispatch linger')
        if not self.background:
            return {}
        self.fetch_times.append(time.monotonic())
        counts = cloud_background.counters(payload)
        if self.mix_trial:
            counts.update(mixed_ack_counts(payload, self.data['mixed_ack']))
        if self.capture_trial:
            counts.update(capture_counters(payload, self.data['guarded_batches']))
        return counts

    def driver_environment(self):
        env = super().driver_environment()
        if self.protection_trial:
            env['CHECKOUT_PRIORITY_TRIAL'] = 'true'
        if self.signal_trial:
            env['CHECKOUT_FIRST_SIGNAL'] = str(self.data['first_signal']).lower()
        if self.pacing_trial:
            env['CHECKOUT_RETRY_PACING'] = self.data['retry_pacing']
        if self.quote_trial:
            env['CHECKOUT_QUOTE_CONTEXT'] = str(self.data['quote_context']).lower()
        if self.lean_trial:
            env['CHECKOUT_TRACK_READY'] = 'true'
        env.update(CHECKOUT_COUPON_TRIAL=str(self.data['coupon_trial']).lower(),
                   CHECKOUT_BOUND_CAPTURE=str(self.prebound).lower(),
                   CHECKOUT_GRACE_PERCENT=str(self.data.get('grace_coverage', 50)),
                   CHECKOUT_ORDER_WAIT_TRIAL=str(self.data['order_wait_trial']).lower(),
                   CHECKOUT_ROUTE=self.data['route'], RUNNER_ENVIRONMENT=os.environ['RUNNER_ENVIRONMENT'],
                   RUNNER_OS=os.environ['RUNNER_OS'])
        return env

    def check_cold_drain(self, row):
        if not cold_canary_can_drain(row):
            return False
        if cold_canary_recovered(row):
            return True
        started = time.monotonic()
        samples = row['post_canary_samples'] = []
        for _ in range(3):
            time.sleep(1)
            self.check_apps()
            lag, sample = self.delivery_sample(time.monotonic() - started)
            samples.append(sample)
            self.save()
            if lag != 0 or not empty_sample(sample):
                return False
        return cold_canary_recovered(row)

    def measure(self, index, kind, rate, seconds):
        row = self.measure_stage(index, kind, rate, seconds)
        if index != 0 or not self.check_cold_drain(row):
            return row
        self.data['cold_recheck'] = dict(original_first=row['first'], passed=False)
        self.phase('closing initial recovered canary')
        lab.until(lambda: self.closed(row), 155, 'Initial canary did not reconcile')
        row['expiry_confirmed'] = True
        require(row['verified_payments'] == 1 and row['recovery'] == dict(confirmed=1, reads=2, replay=True),
                'Missing canary payment replay')
        self.settle('recovered canary')
        repeat = self.measure_stage(len(self.schedule()), 'single', 1, 1)
        require(repeat['first'] != row['first'], 'Canary identity reused')
        self.data['cold_recheck'].update(repeated_first=repeat['first'],
                                         passed=repeat['status'] == 'completed' and not repeat['delivery_overdue_samples']
                                         and not repeat['missed_lag_samples'] and not repeat['late'] and not repeat['dropped'])
        self.save()
        return repeat

    def measure_stage(self, index, kind, rate, seconds):
        if self.background:
            self.fetch_times.clear()
        row = super().measure(index, kind, rate, seconds)
        if self.background:
            require(len(self.fetch_times) == 2 and self.fetch_times[1] > self.fetch_times[0],
                    'Incomplete consumer sampling interval')
            row['consumer_seconds'] = round(self.fetch_times[1] - self.fetch_times[0], 3)
            row['consumer_activity'] = cloud_background.stage(row)
        require(set(row['mean_service_cores']) == set(self.ports), 'Unexpected measured services')
        require(row['admission_samples'], 'No delivery samples')
        row['delivery_overdue_samples'] = sum(sample.get('ready') is False for sample in row['admission_samples'])
        if self.time_admission:
            row['admission_times'] = admission_times(row)
            row['activity_denied'] = activity_totals(row)
        if self.mix_trial:
            row['mixed_outbox'] = verify_mixed_ack(row, self.data['mixed_ack'])
        if self.signal_trial:
            verify_first_signal(row, self.data['first_signal'])
        if self.pacing_trial:
            verify_retry_times(row, self.data['retry_pacing'] == 'earlier')
        if self.quote_trial:
            row['quote_path'] = check_quote_path(row, self.data['quote_context'])
        if self.binding_trial:
            check_binding_reads(row, self.data['combined_binding'])
        if self.lean_trial:
            check_ready_split(row)
        if self.node_trial and row['paid'] > 0:
            row['node_evidence'] = node_evidence(row, self.data['check_serving_node'])
        if self.query_trial and kind == 'probe':
            gateway = lab.fetch(self.ports['gateway'], 'prometheus')
            require(lab.value(gateway, 'mall_gateway_discovery_isolation', 'client="mall-seckill-query"') == 1,
                    'Missing read-only discovery isolation')
            row['query_isolation'] = True
        if self.sales_trial and row['audit_passed']:
            verify_sales_links(self.sql, row, row['planned'], row['paid'])
        if self.direct:
            require('order-confirmed-pay_concurrency' not in row['delta'], 'Unexpected gateway measurement')
            lab.check_loopback(lab.PORTS['gateway'])
        return row

    def run(self):
        try:
            super().run()
        except RuntimeError:
            if self.data.get('measurement_valid') is False:
                cloud_expiry.observe_returns(self)
            raise
        cloud_expiry.observe_returns(self)
        if self.background:
            self.phase('order topic isolation check')
            expected = sum(row['final_counts']['orders'] for row in self.data['stages'])
            self.data['end_offsets'] = cloud_background.observe_offsets(self.name, expected)
        if self.profile_trial or self.data['experiment'] == 'checkout-intake':
            self.phase('payment intake reconciliation')
            for row in self.data['stages']:
                row['buyer_outcomes'] = buyer_outcomes(self.sql, row)
                if self.protection_trial:
                    row['intake_impact'] = intake_impact(row, lab.SECOND_STACK)
                if self.ledger_trial and row['kind'] == 'probe':
                    ledger_evidence(row, self.data['prepared_ledger'])
                if self.sales_trial:
                    row['sales_links'] = verify_sales_links(self.sql, row, row['final_counts']['orders'], row['verified_payments'])
                    if row['kind'] == 'probe':
                        sales_evidence(row, self.data['fast_sales'])
                if self.wallet_trial and self.data['prepared_wallet']:
                    require(row['delta']['wallet_bound'] >= row['verified_payments'], 'Unconfirmed wallet path')
            if lab.SECOND_STACK and self.data['experiment'] == 'checkout-intake':
                control = json.loads(lab.OUTPUT.with_name('checkout-shadow.json').read_text(encoding='utf8'))
                self.data['priority_comparison'] = compare_intake(control, self.data)
            elif lab.SECOND_STACK and self.profile_trial and not (self.hotspots or self.fence_trial):
                control = json.loads(lab.OUTPUT.with_name('checkout-baseline.json').read_text(encoding='utf8'))
                self.data['profile_comparison'] = compare_profiles(control, self.data)
                if self.protection_trial:
                    self.data['priority_comparison'] = compare_intake(control, self.data)
        if self.prebound:
            check_bound_payments(self.data)
        if self.hotspots:
            self.phase('verify bounded method sampling')
            require(self.data.get('recording_complete'), 'Incomplete sampling after checkout reconciliation')
        self.phase('checkout path reconciled')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--route', choices=('direct', 'gateway'), required=True)
    args = parser.parse_args()
    lab.check_host()
    require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch' and os.environ.get('MODE') == 'checkout-paths',
            'Requires an explicit hosted path comparison')
    with ExitStack() as stack:
        runner = PathRunner(stack, args.route, os.environ['SUITE'])
        try:
            runner.run()
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Stopped during', runner.data['phase'], type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            lab.publish_summary(runner.data)


if __name__ == '__main__':
    main()
