import argparse
import json
import math
import os
import re
import sys
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_profile as profile

RATES = (10, 25, 50, 100, 200, 400, 600, 800, 1000, 1600)
LIMIT_RATES = (10, 25, 50, 100, 200, 400, 600, 800, 1000, 1100, 1200, 1400, 1600)
DIRECT_BATCHES = (32, 64, 128)
DIRECT_RATES = (100, 200, 400, 600, 800, 1000, 1200, 1600, 2000, 3000)
UNREACHABLE_LIMIT = 2**31 - 1
SLOT_LEVELS = (128, 256, 512, 1024)
SLOT_RATES = (10, 50, 100, 200, 400, 600, 800, 1000, 1100, 1200, 1600, 2000, 3000)
SLOT_STRIDE = 300000
WIDE_CLIENT = 1536
READ_PATHS = {1: 'batch_quota_read', 8: 'optimistic_confirm'}


CLAIM_HTTP_TIMER = 'http_server_requests:POST:/api/coupon/claim/{templateId}/requests:200'


def stage_timers(before, after, first_warmup, launched):
    delta = profile.timer_delta(before, after)
    timer = after.get(CLAIM_HTTP_TIMER)
    if first_warmup and CLAIM_HTTP_TIMER not in before and launched > 0 and timer and timer.get('count') == launched:
        seconds = timer.get('sum')
        if seconds is not None and math.isfinite(seconds) and seconds >= 0:
            total = seconds * 1000
            delta[CLAIM_HTTP_TIMER] = dict(count=launched, total_ms=round(total, 3),
                                          mean_ms=round(total / launched, 3), first_snapshot=True)
    return delta


def quantiles(values):
    if not values:
        return {}
    values = sorted(values)
    return {f'p{p}': round(values[math.ceil(len(values) * p / 100) - 1], 3) for p in (50, 95, 99, 100)}


def registration_pressure(entries):
    changes = {}
    for _, _, start, end in entries:
        changes[start] = changes.get(start, 0) + 1
        changes[end] = changes.get(end, 0) - 1
    active = peak = 0
    for instant in sorted(changes):
        active += changes[instant]
        peak = max(peak, active)
    return peak


def pressure_at_error(entries, epoch, failure):
    if failure is None:
        return None
    observed = epoch + failure['observed_ms']
    pending = [observed - accepted for _, _, accepted, delivered in entries if accepted <= observed < delivered]
    return dict(failure, registered_pending=len(pending), oldest_pending_ms=max(pending, default=0))


def schedule_evidence(first, rate, entries, epoch):
    timings = [end - epoch - (user - first) * 1000 / rate for user, _, _, end in entries]
    return dict(scheduled_to_confirm_ms=quantiles(timings),
                scheduled_within_500ms=sum(t <= 500 for t in timings))


def confirmation_tail(first, epoch, samples, entries):
    before = after = shared = both = 0
    slow_windows = {}
    for user, _, accepted, confirmed in entries:
        sent = samples[user - first][1]
        if confirmed - epoch - sent <= 500:
            continue
        stamp = int(sent // 1000)
        slow_windows[stamp] = slow_windows.get(stamp, 0) + 1
        admission_late = accepted - epoch - sent > 500
        delivery_late = confirmed - accepted > 500
        if admission_late and delivery_late:
            both += 1
        elif admission_late:
            before += 1
        elif delivery_late:
            after += 1
        else:
            shared += 1
    return dict(admission_only=before, delivery_only=after, both=both, combined=shared,
                seconds_with_late_arrivals=len(slow_windows), worst_second_count=max(slow_windows.values(), default=0))


def confirmation_timeline(first, driver, entries):
    epoch, samples = driver['epoch'], driver['samples']
    seconds = {}

    def bucket(ms):
        second = max(0, math.floor(ms / 1000))
        if second not in seconds:
            seconds[second] = dict(second=second, sent=0, registered=0, credited=0, late=0, delays=[])
        return seconds[second]

    for _, sent, _, _ in samples:
        bucket(sent)['sent'] += 1
    for user, _, accepted, delivered in entries:
        sent = samples[user - first][1]
        item = bucket(sent)
        admission = accepted - epoch - sent
        delivery = delivered - accepted
        elapsed = delivered - epoch - sent
        item['delays'].append((admission, delivery, elapsed))
        item['late'] += int(elapsed > 500)
        bucket(accepted - epoch)['registered'] += 1
        bucket(delivered - epoch)['credited'] += 1

    pending = 0
    rows = []
    for second in sorted(seconds):
        item = seconds[second]
        pending += item['registered'] - item['credited']
        item['pending_end'] = pending
        values = item.pop('delays')
        for index, name in enumerate(('admission_p99', 'delivery_p99', 'total_p99')):
            item[name] = quantiles([v[index] for v in values]).get('p99')
        rows.append(item)
    return rows


def reconcile(first, row, driver, entries):
    samples = driver['samples']
    receipts = {user: key for user, _, _, key in samples if key}
    by_user = {user: issued for user, issued, _, _ in entries}
    if len(by_user) != len(entries) or len(receipts) != len(set(receipts.values())):
        return False
    if [r[0] for r in samples] != list(range(first, first + len(samples))) or len(samples) > row['planned']:
        return False
    if len(receipts) + sum(driver['failures'].values()) != len(samples):
        return False
    if any(user < first or user >= first + len(samples) or delivered < accepted
           for user, _, accepted, delivered in entries):
        return False
    if any(by_user.get(user) != int(key) for user, key in receipts.items()):
        return False
    start = driver['epoch']
    if row.get('rate') == BURST_TARGET:
        driver['issue_times'] = {
            user: (a, d) for user, _, a, d in entries if first <= user < first + WIDE_CLIENT}
    if row.get('rate'):
        row.update(schedule_evidence(first, row['rate'], entries, start))
    row['registered_pending_peak'] = registration_pressure(entries)
    row['send_to_register_ms'] = quantiles([a - start - samples[user - first][1] for user, _, a, _ in entries])
    row['first_error'] = pressure_at_error(entries, start, driver.get('first_error'))
    window = row['seconds'] * 1000
    lower, upper = 5000, window - 1000
    span = (upper - lower) / 1000
    confirmed = [d - start for _, _, _, d in entries]
    elapsed = max([window, *confirmed, *[s[2] for s in samples]])
    posted = [d - start - samples[user - first][1] for user, _, _, d in entries]
    if any(ms < -2 for ms in posted):
        return False
    if (driver.get('writes') or {}).get('pacing') == 'tick':
        row['timeline'] = confirmation_timeline(first, driver, entries)
    tail = confirmation_tail(first, start, samples, entries)
    late = sum(tail[k] for k in ('admission_only', 'delivery_only', 'both', 'combined'))
    if late != sum(ms > 500 for ms in posted):
        return False
    row.update(confirmation_tail=tail, accepted=len(receipts), delivered=len(entries), unacknowledged=len(entries) - len(receipts),
               http_ms=quantiles([end - sent for _, sent, end, key in samples if key]),
               register_to_confirm_ms=quantiles([d - a for _, _, a, d in entries]),
               send_to_confirm_ms=quantiles(posted), within_500ms=sum(ms <= 500 for ms in posted),
               tail_ms=round(elapsed - window, 3),
               window_accepts=sum(lower <= end < upper and key is not None for _, _, end, key in samples),
               window_deliveries=sum(lower <= t < upper for t in confirmed),
               window_calls=sum(lower <= end < upper for _, _, end, _ in samples),
               middle_seconds=span, pending_at_end=sum(t >= window for t in confirmed))
    if not driver['stop'] and len(receipts) == row['planned']:
        row.update(accepted_tps=round(row['window_accepts'] / span, 3),
                   delivered_tps=round(row['window_deliveries'] / span, 3),
                   http_qps=round(row['window_calls'] / span, 3),
                   including_tail_tps=round(len(entries) * 1000 / elapsed, 3))
    return True


def cohort_templates(driver, count):
    ids = driver.get('templates', [driver['template']])
    lab.require(count in (1, 10) and isinstance(ids, list) and len(ids) == count and ids[0] == driver['template']
                and all(isinstance(v, str) and re.fullmatch(r'[1-9]\d{0,18}', v) and int(v) < 2**63 for v in ids)
                and len(set(ids)) == count, 'Invalid coupon template layout')
    return [int(v) for v in ids]


def reconcile_templates(row, first, driver, parts):
    size = len(parts)
    lab.require(size in (1, 10) and row['planned'] % (2 * size) == 0, 'Unbalanced template layout')
    demand = row['planned'] // size
    entries = []
    slices = []
    totals = [[i, 0, 0, 0] for i in range(2)]
    for index, (rows, inventory, buckets, redis) in enumerate(parts):
        n = len(rows)
        if not (inventory == [demand, n, n, n] and redis == [str(demand - n), str(n), '0']
                and buckets_match(2, demand, rows, buckets)
                and all(((user - first) // 2) % size == index for user, *_ in rows)):
            return False
        for i, bucket in enumerate(buckets):
            for col in (1, 2, 3):
                totals[i][col] += bucket[col]
        entries.extend(rows)
        slices.append(dict(index=index, inventory=inventory, bucket_counts=buckets, redis=redis))
    n = len(entries)
    row.update(template_slices=slices, inventory=[row['planned'], n, n, n], bucket_counts=totals,
               redis=[str(row['planned'] - n), str(n), '0'], template_setup_ms=driver['setup_ms'])
    return buckets_match(2, row['planned'], entries, totals) and reconcile(first, row, driver, entries)


def buckets_match(width, total, entries, buckets):
    if width == 1:
        return not buckets
    demand = [0] * width
    for user, *_ in entries:
        demand[user % width] += 1
    return (len(buckets) == width and sum(r[1] for r in buckets) == total
            and all(k == index and quota >= issued and issued == credited == demand[k]
                    for index, (k, quota, issued, credited) in enumerate(buckets)))


BURST_TARGET = 10000
BURST_PLAN = tuple(('probe', rate, 30) for rate in (100, 200, 400, 600, 1000)) + (('burst', BURST_TARGET, 15),)


def burst_qualified(row):
    return (qualified(row) and row['planned'] == row['rate'] * row['seconds']
            and row['scheduled_within_500ms'] * 100 >= 99 * row['planned'])


def run_burst(stage, rows):
    for kind, rate, seconds in BURST_PLAN:
        if not stage(kind, rate, seconds) or not burst_qualified(rows[-1]):
            return False
    return True


def qualified(row):
    return (row['audited'] and not row['stop'] and not row['failures']
            and row['launched'] == row['accepted'] == row['delivered'] == row['planned']
            and row['within_500ms'] * 100 >= 99 * row['planned'])


def read_flags(width, experiment):
    return {option: int(experiment and option == READ_PATHS[width]) for option in READ_PATHS.values()}


def read_counters(payload, flags):
    counters = {}
    for path, expected in flags.items():
        lab.require(lab.value(payload, 'mall_coupon_issue_' + path) == expected, 'Unexpected issuer optimization')
        hits = lab.value(payload, 'mall_checkout_optimization_hits_total', f'path="{path}"')
        lab.require(hits is not None and hits >= 0, 'Missing issuer optimization counter')
        counters['hits_' + path] = int(hits)
    return counters


def linger_observation(payload, millis):
    configured = lab.value(payload, 'mall_coupon_issue_batch_linger_ms')
    lab.require(configured == millis, 'Unexpected batch linger setting')
    count = lab.value(payload, 'mall_coupon_issue_wait_seconds_count', 'phase="admission_linger"')
    lab.require(count is not None and count >= 0 and count.is_integer(), 'Missing batch wait counter')
    return int(count)


def reconcile_scans(payload):
    results = {}
    for field, metric in (('pages', 'page_seconds_count'), ('users', 'scanned_users_total')):
        value = lab.value(payload, 'mall_coupon_reconcile_' + metric)
        lab.require(value is not None and value >= 0 and value.is_integer(), 'Missing wallet scan counter')
        results['reconcile_' + field] = int(value)
    elapsed = lab.value(payload, 'mall_coupon_reconcile_page_seconds_sum')
    lab.require(elapsed is not None and elapsed >= 0, 'Missing wallet read time')
    results['reconcile_read_us'] = round(elapsed * 1000000)
    return results


def verify_wakes(delta):
    causes = [delta.get(k) for k in ('linger_target', 'linger_deadline', 'linger_interrupted')]
    lab.require(all(n is not None and n >= 0 for n in causes)
                and sum(causes) == delta.get('admission_linger'), 'Issuer wait outcomes do not reconcile')


def validate_arm(workers, reads, linger, second):
    lab.require(sum([workers == 1, reads, linger > 0]) <= 1, 'Change only one issuance option')
    lab.require(second == (workers == 1 or reads or linger > 0), 'Unexpected port set')


def fetch_wait(order, workers, reads, linger, second):
    if order is None:
        validate_arm(workers, reads, linger, second)
        return 0
    lab.require(order in ('control-first', 'candidate-first') and workers == 2 and not reads and not linger,
                'Fetch comparison requires the original admission and query settings')
    return 75 if second == (order == 'control-first') else 0


def compare_options(args, second):
    if args.gateway_pair is None:
        return fetch_wait(args.fetch_order, args.workers, args.reads, args.linger_ms, second), 0
    lab.require(args.buckets == 1 and args.workers == 2 and not args.reads and not args.linger_ms
                and args.fetch_order is None, 'Unexpected gateway comparison options')
    return args.gateway_pair, 48 if second else 0


def claim_wait_counters(payload, budget):
    lab.require(lab.value(payload, 'mall_gateway_claim_wait_budget_ms') == budget, 'Incorrect gateway wait budget')
    results = {}
    for key in ('entered', 'expired', 'admitted', 'cancelled', 'overflow', 'skipped', 'unhealthy'):
        value = lab.value(payload, 'mall_gateway_claim_wait_events_total', f'outcome="{key}"')
        lab.require(value is not None and value >= 0, 'Missing gateway wait outcome')
        results['permit_' + key] = int(value)
    return results


def verify_permits(delta, budget):
    entered = delta['permit_entered']
    completed = sum(delta['permit_' + k] for k in ('admitted', 'expired', 'cancelled', 'unhealthy'))
    lab.require(entered == completed and (budget or not entered), 'Unresolved gateway waiting slots')


def last_saturation(payload, rejected):
    if not rejected:
        return None
    fields = ('limit', 'inflight', 'maximum', 'window_ms', 'successes', 'failures',
              'moderate', 'slow', 'mean_ms', 'completed_peak')
    snapshot = {key: lab.value(payload, 'mall_gateway_adaptive_last_saturation',
                               'route="coupon-claim"', f'field="{key}"') for key in fields}
    lab.require(all(v is not None and v >= 0 for v in snapshot.values())
                and 0 < snapshot['limit'] <= snapshot['inflight'] <= snapshot['maximum'],
                'Missing or inconsistent claim saturation snapshot')
    return snapshot


def direct_arm(args):
    lab.require(args.direct_batch in DIRECT_BATCHES and args.buckets == 1 and args.workers == 2
                and not args.slots and not args.linger_ms and not args.reads and args.limit_order is None
                and args.gateway_pair is None and args.fetch_order is None, 'Unexpected direct claim settings')
    return 'direct'


def direct_settings(batch):
    lab.require(batch in DIRECT_BATCHES, 'Unbounded batch size')
    return {'spring.cloud.sentinel.enabled': False, 'spring.cloud.sentinel.filter.enabled': False,
            'mall.coupon.issue.batch-size': batch, 'mall.sentinel.coupon-claim-max-concurrent': UNREACHABLE_LIMIT,
            'mall.coupon.issue.max-inflight': UNREACHABLE_LIMIT}


def window_miss(row):
    boundary = row.get('stop_at') or {}
    remaining = row['planned'] - row['launched']
    if not (row['stop'] == 'scheduler' and row['audited'] and not row['failures']
            and row['peak'] < row.get('client_limit', WIDE_CLIENT) and row['delay_ms'] <= 100
            and row['delivered'] == row['accepted'] == row['launched']
            and row['within_500ms'] * 100 >= row['launched'] * 99):
        return False
    if 'writes' in row and row.get('scheduled_within_500ms', 0) * 100 < row['launched'] * 99:
        return False
    if boundary.get('reason') == 'window_end':
        return 0 < remaining == boundary.get('remaining') and remaining * 1000 <= 10 * row['rate']
    if boundary.get('reason') != 'late_write' or remaining != 0 or boundary.get('remaining') != 0:
        return False
    writes = row.get('writes') or {}
    late = writes.get('past_end', 0)
    return (writes.get('observed') == row['planned'] and writes.get('early') == 0
            and 0 < late == boundary.get('past_end') and late * 1000 <= 10 * row['rate']
            and -10000 <= writes.get('end_margin_us', 1) <= 0 and 0 <= writes.get('max_delay_us', -1) <= 100000)


def sample_span(driver, seconds):
    start = driver['epoch']
    if driver['stop']:
        elapsed = max((s[2] for s in driver['samples']), default=0)
        return start, start + max(1, math.ceil(elapsed))
    return start + 5000, start + (seconds - 1) * 1000


def verify_admission_arm(coupon, asynchronous):
    count = lab.value(coupon, 'mall_coupon_issue_admission_workers')
    submitted = lab.value(coupon, 'mall_coupon_issue_admission_submitted_total')
    if asynchronous:
        lab.require(count == 4 and submitted is not None and submitted >= 0, 'Missing worker counters')
    else:
        lab.require(count is None and submitted is None, 'Unexpected admission workers')
    return submitted


def verify_wallet_arm(coupon, prepared):
    enabled = lab.value(coupon, 'mall_coupon_issue_wallet_prepared')
    bound = lab.value(coupon, 'mall_coupon_issue_wallet_bound_total')
    if prepared:
        lab.require(enabled == 1 and bound is not None and bound >= 0, 'Prepared wallet not enabled')
    else:
        lab.require(enabled is None and bound is None, 'Unexpected prepared wallet')
    return bound


def ledger_measurements(payload, mode):
    gauge = lab.value(payload, 'mall_coupon_issue_ledger_prepared')
    lookups = lab.value(payload, 'mall_coupon_issue_ledger_lookups_total')
    inserts = lab.value(payload, 'mall_coupon_issue_ledger_inserts_total')
    if mode == 'prepared':
        lab.require(gauge == 1 and lookups is not None and inserts is not None and min(lookups, inserts) >= 0,
                    'Prepared ledger measurements unavailable')
        return dict(ledger_lookups=lookups, ledger_inserts=inserts)
    lab.require(gauge is None and lookups is None and inserts is None, 'Unexpected prepared ledger')
    return {}


def lock_flags(ledger, plan):
    lab.require(ledger == 'prepared' and plan in ('reference', 'quota', 'both'), 'Invalid template lock experiment')
    return dict(batch_quota_read=int(plan != 'reference'), optimistic_confirm=int(plan == 'both'))


def verify_lock_work(row, plan, buckets=1):
    delta = row['delta']
    for phase in ('admission_locked', 'confirmation_locked'):
        reading = row['timers'].get('mall_coupon_issue_wait:' + phase, {})
        lab.require(reading.get('count', 0) > 0 and reading.get('mean_ms', -1) >= 0,
                    'Missing post-lock transaction measurement')
    if buckets > 1:
        lab.require(buckets == 2 and plan == 'both' and delta['ledger_summaries'] == 0
                    and delta['ledger_bucket_reads'] == delta['hits_batch_quota_read'] >= delta['admission_count'] > 0,
                    'Missing locked bucket positions')
    elif plan != 'reference' and delta['admission_sum'] > delta['admission_count']:
        lab.require(delta['ledger_summaries'] == delta['hits_batch_quota_read'] > 0, 'Missing locked summary')
    if plan == 'both':
        lab.require(delta['ledger_confirmations'] > 0 and delta['hits_optimistic_confirm'] > 0,
                    'Missing optimistic confirmation evidence')
    if plan == 'reference':
        lab.require(delta['ledger_summaries'] == 0, 'Control used combined quota')
    if plan != 'both':
        lab.require(delta['ledger_confirmations'] == 0, 'Unexpected optimistic confirmation')


def validate_pair(batch, admission, wallet, ledger=None, lock_plan=None):
    lab.require(ledger is None or (wallet == 'prepared' and ledger in ('mapper', 'prepared')), 'Invalid ledger pair')
    lab.require(admission is None or (batch == 64 and admission in ('sync', 'async')), 'Invalid worker pair')
    wider = batch == 128 and wallet == ledger == 'prepared' and lock_plan == 'both' and admission is None
    lab.require(wallet is None or wider or (batch == 64 and wallet in ('mapper', 'prepared')), 'Invalid wallet pair')
    lab.require(not (wallet and admission), 'One factor per comparison')


def slot_arm(args):
    lab.require(args.slots in SLOT_LEVELS and args.buckets == 1 and args.workers == 2
                and not args.linger_ms and not args.reads and args.gateway_pair is None
                and args.fetch_order is None and args.limit_order is None, 'Invalid claim concurrency comparison')
    return 'unlimited'


def admission_snapshot(coupon, slots, expected_threads=WIDE_CLIENT):
    limit = lab.value(coupon, 'mall_coupon_claim_local_concurrency')
    capacity = lab.value(coupon, 'mall_coupon_issue_admission_capacity')
    active = lab.value(coupon, 'mall_coupon_issue_admission_active')
    peak = lab.value(coupon, 'mall_coupon_issue_admission_peak')
    threads = lab.value(coupon, 'tomcat_threads_config_max_threads')
    if threads is None:
        threads = lab.value(coupon, 'tomcat_threads_config_max')
    lab.require(limit == capacity == slots, 'Claim capacity settings differ')
    lab.require(threads == expected_threads, 'Unexpected servlet thread ceiling')
    lab.require(active is not None and peak is not None and 0 <= active <= peak <= slots,
                'Invalid admission peak')
    return dict(capacity=capacity, active=active, peak=peak, threads=threads,
                allocated=lab.value(coupon, 'tomcat_threads_current_threads'),
                pool=lab.value(coupon, 'hikaricp_connections_max'))


def gateway_arm(args, second):
    if not args.limit_order:
        return 'standard'
    lab.require(args.limit_order in ('limited-first', 'unlimited-first') and args.buckets == 1
                and args.workers == 2 and not args.linger_ms and not args.reads
                and args.gateway_pair is None and args.fetch_order is None, 'Invalid claim limit comparison')
    return 'unlimited' if second == (args.limit_order == 'limited-first') else 'limited'


def isolated_routes(source):
    routes = '      routes:\n'
    end = '      default-filters:\n'
    lab.require(source.count(routes) == source.count(end) == 1, 'Unexpected gateway route structure')
    block = source[source.index(routes):source.index(end)]
    route = '        - id: coupon-claim-route\n'
    lab.require(block.count(route) == 1, 'Missing unique claim route')
    start = block.index(route)
    finish = block.index('        - id: ', start + len(route))
    original = block[start:finish]
    filters = re.findall(r'^            - name: (\w+)$', original, re.MULTILINE)
    lab.require(filters == ['RequestRateLimiter', 'LatencyAdmission', 'CircuitBreaker']
                and 'Path=/api/coupon/claim/**\n' in original and 'Method=POST\n' in original
                and 'metricTag: coupon-claim\n' in original and 'name: couponClaimCb\n' in original,
                'Unexpected claim filters')
    first = original.index('            - name: RequestRateLimiter\n')
    second = original.index('            - name: LatencyAdmission\n')
    route_only = original[:first] + original[second:]
    return 'spring:\n  cloud:\n    gateway:\n' + block[:start] + route_only + block[finish:]


def verify_limits(row, arm):
    if arm == 'standard':
        return
    if arm == 'direct':
        lab.require(row['quota_headers'] == 0 and not row['delta']['sentinel_rejected']
                    and not row['delta']['admission_overflow'], 'Unexpected direct admission guard')
        return
    lab.require(row['quota_headers'] == (0 if arm == 'unlimited' else row['accepted']),
                'Unexpected successful claim quota headers')
    if arm == 'unlimited':
        lab.require(row['delta']['gateway_rejected'] == 0 and row['delta']['permit_entered'] == 0,
                    'Unexpected gateway admission in isolated arm')


class ClaimRunner(lab.Runner):
    def __init__(self, stack, buckets, workers, reads, linger, fetch_ms, order, gateway_wait, arm, slots=None, direct_batch=None,
                 admission=None, wallet=None, ledger=None, lock_plan=None):
        super().__init__(stack, buckets, 'capacity')
        self.measure_stages = True
        self.flags = lock_flags(ledger, lock_plan) if lock_plan else read_flags(buckets, reads)
        self.lock_plan = lock_plan
        self.data['lock_plan'] = lock_plan
        variant = READ_PATHS[buckets] if reads else str(workers)
        if fetch_ms:
            variant = f'fetch-{fetch_ms}'
        if gateway_wait:
            variant += '-wait'
        if arm != 'standard':
            variant = arm
        self.direct_batch = direct_batch
        self.admission_arm = admission
        self.ledger_arm = ledger
        self.data['ledger_arm'] = ledger
        self.wallet_arm = wallet
        self.data['wallet_arm'] = wallet
        self.profiling = admission is not None or wallet is not None
        self.boundary_rechecks = 0
        self.data['admission_arm'] = admission
        validate_pair(direct_batch, admission, wallet, ledger, lock_plan)
        self.direct_rates = DIRECT_RATES
        self.servlet_limit = WIDE_CLIENT
        self.slots = UNREACHABLE_LIMIT if direct_batch else slots
        if direct_batch:
            lab.require(arm == 'direct' and slots is None and direct_batch in DIRECT_BATCHES, 'Invalid direct arm')
            variant = f'direct-{direct_batch}' if not admission else f'admission-{admission}'
            if wallet:
                variant = f'wallet-{wallet}'
            if ledger:
                variant = f'ledger-{ledger}'
            if lock_plan:
                variant = f'lock-{lock_plan}'
        elif slots is not None:
            lab.require(slots in SLOT_LEVELS and arm == 'unlimited', 'Unexpected slot experiment')
            variant = f'slots-{slots}'
        self.data['direct_batch'] = direct_batch
        self.data['limit_arm'] = arm
        self.data['gateway_wait_ms'] = gateway_wait
        self.data.update(fetch_ms=fetch_ms, fetch_order=order, workload='claims', partitions=8, coupon_pool=16, slots=slots,
                         inflight_limit=WIDE_CLIENT if self.slots else 256,
                         issue_workers=workers, second_stack=lab.SECOND_STACK, query_flags=self.flags,
                         linger_ms=linger, variant=f'linger-{linger}' if linger else variant)

    def save(self):
        path = lab.OUTPUT.with_name('claims-' + self.data['variant'] + '.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.data, indent=2, allow_nan=False), encoding='utf8')

    def launch(self):
        self.app_environment = self.application_environment()
        self.app_environment['GATEWAY_ADAPTIVE_KAFKA_ENABLED'] = 'false'
        self.app_environment['KAFKA_CONCURRENCY'] = str(self.data['issue_workers'])
        settings = {'mall.coupon.issue.' + path.replace('_', '-'): bool(value)
                    for path, value in self.flags.items()}
        settings['mall.coupon.issue.batch-linger-ms'] = self.data['linger_ms']
        settings['mall.coupon.issue.fetch-wait-ms'] = self.data['fetch_ms']
        if self.slots:
            settings.update({'mall.sentinel.coupon-claim-max-concurrent': self.slots,
                             'mall.coupon.issue.max-inflight': self.slots,
                             'server.tomcat.threads.max': self.servlet_limit,
                             'server.tomcat.mbeanregistry.enabled': True})
        if self.direct_batch:
            lab.check_host()
            settings.update(direct_settings(self.direct_batch))
            if self.admission_arm:
                settings['mall.coupon.issue.async-admission'] = self.admission_arm == 'async'
            if self.wallet_arm:
                settings['mall.coupon.issue.prepared-wallet'] = self.wallet_arm == 'prepared'
            if self.ledger_arm:
                settings['mall.coupon.issue.prepared-ledger'] = self.ledger_arm == 'prepared'
        self.app_environment['SPRING_APPLICATION_JSON'] = json.dumps(settings)
        recording = []
        if self.profiling:
            jfc = self.directory / 'issuer.jfc'
            jfc.write_text(profile.PROFILE, encoding='utf8')
            recording = [f'-XX:StartFlightRecording=name=checkout,settings={jfc},maxsize=64m']
        self.start_service('coupon', 'coupon', lab.PORTS['coupon'], recording)
        if self.direct_batch:
            self.phase('direct coupon readiness')
            lab.until(self.ready, 60, 'Direct claim guard configuration unavailable')
            return
        self.app_environment['SPRING_APPLICATION_JSON'] = json.dumps({
            'mall.gateway.claim-wait-ms': self.data['gateway_wait_ms']})
        if self.slots:
            self.app_environment['GATEWAY_HTTP_MAX_CONNECTIONS'] = str(WIDE_CLIENT)
        if self.data['limit_arm'] == 'unlimited':
            lab.check_host()
            source = lab.ROOT / 'mall-gateway/src/main/resources/application.yml'
            override = self.directory / 'isolated-claim-routes.yml'
            override.write_text(isolated_routes(source.read_text(encoding='utf8')), encoding='utf8')
            self.app_environment['SPRING_CONFIG_ADDITIONAL_LOCATION'] = override.as_uri()
            self.app_environment['GATEWAY_ADAPTIVE_COUPON_CLAIM_ENABLED'] = 'false'
        self.start_service('gateway', 'gateway', lab.PORTS['gateway'], [])
        self.phase('claim guards')
        lab.until(self.ready, 60, 'Coupon admission controls unavailable')

    def ready(self):
        self.check_apps()
        gw = '' if self.direct_batch else lab.fetch(lab.PORTS['gateway'], 'prometheus')
        coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        self.data['guards'] = dict(
            enforced=lab.value(gw, 'mall_gateway_adaptive_enforcing', 'route="coupon-claim"'),
            concurrency=lab.value(coupon, 'mall_coupon_claim_local_concurrency'))
        workers = self.data['issue_workers']
        self.data['assignment'] = lab.assignments(coupon, 'coupon-issue-v2-group')
        expected = None if self.direct_batch else int(self.data['limit_arm'] != 'unlimited')
        if self.direct_batch:
            lab.require(set(self.apps) == {'coupon'}, 'Unexpected process on direct path')
        return (self.data['guards'] == dict(enforced=expected, concurrency=self.slots or 128)
                and self.data['assignment'] == [8 // workers] * workers)

    def driver_environment(self):
        env = super().driver_environment()
        if self.slots:
            env.update(CLAIM_CAPACITY_RUN='true', CHECKOUT_SCALE='true')
        if self.direct_batch:
            env.update(CLAIM_DIRECT='true', RUNNER_ENVIRONMENT=os.environ['RUNNER_ENVIRONMENT'])
        return env

    def issuer_counters(self, coupon):
        counts = {}
        for key in ('accepted', 'delivered', 'conflict', 'dispatch_failed', 'sentinel_rejected', 'admission_overflow',
                    'linger_target', 'linger_deadline', 'linger_interrupted',
                    'admission_timeout', 'admission_split', 'retry', 'shard_failed', 'cleanup_failed'):
            counts[key] = lab.value(coupon, 'mall_coupon_issue_operations_total', f'outcome="{key}"')
        lab.require(lab.value(coupon, 'mall_coupon_issue_fetch_override_ms') == self.data['fetch_ms'],
                    'Unexpected coupon fetch setting')
        if self.admission_arm:
            counts['worker_submissions'] = verify_admission_arm(coupon, self.admission_arm == 'async')
        if self.wallet_arm:
            if self.data.get('burst_only') and self.admission_arm == 'async':
                lab.require(self.data['issuer_target'] == BURST_TARGET, 'Unexpected asynchronous wallet admission')
            else:
                verify_admission_arm(coupon, False)
            counts['wallet_bound'] = verify_wallet_arm(coupon, self.wallet_arm == 'prepared')
        if self.ledger_arm:
            counts.update(ledger_measurements(coupon, self.ledger_arm))
        if self.lock_plan:
            for name in ('summaries', 'confirmations', 'bucket_reads'):
                value = lab.value(coupon, 'mall_coupon_issue_ledger_' + name + '_total')
                lab.require(value is not None and value >= 0, 'Missing ledger counters')
                counts['ledger_' + name] = value
        counts['fetch_batches'] = lab.value(coupon, 'mall_coupon_issue_fetch_records_count')
        counts['fetch_records'] = lab.value(coupon, 'mall_coupon_issue_fetch_records_sum')
        counts.update(reconcile_scans(coupon))
        counts.update(read_counters(coupon, self.flags))
        counts['admission_linger'] = linger_observation(coupon, self.data['linger_ms'])
        for phase in ('admission', 'delivery'):
            for kind in ('sum', 'count'):
                counts[phase + '_' + kind] = lab.value(coupon, 'mall_coupon_issue_batch_size_' + kind, f'phase="{phase}"')
        lab.require(all(counts[k] is not None for k in ('fetch_records', 'fetch_batches')),
                    'Missing claim gateway or consumer counters')
        return counts

    def metrics(self):
        gw = '' if self.direct_batch else lab.fetch(lab.PORTS['gateway'], 'prometheus')
        coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        if self.slots:
            self.admission = admission_snapshot(coupon, self.slots, self.servlet_limit)
        values = self.sql("SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits',"
                          "'Innodb_log_waits','Innodb_buffer_pool_wait_free','Innodb_row_lock_time',"
                          "'Innodb_data_written','Innodb_deadlocks')")
        counts = {line.split()[0]: int(line.split()[1]) for line in values.splitlines()}
        counts.update(self.issuer_counters(coupon))
        if not self.direct_batch:
            counts.update(claim_wait_counters(gw, self.data['gateway_wait_ms']))
            lab.require(lab.value(gw, 'mall_gateway_adaptive_enforcing', 'route="coupon-claim"')
                        == int(self.data['limit_arm'] != 'unlimited'), 'Unexpected claim admission mode')
            counts['gateway_rejected'] = lab.value(gw, 'mall_gateway_adaptive_rejected_total',
                                                   'route="coupon-claim"', 'reason="concurrency"')
            lab.require(counts['gateway_rejected'] is not None, 'Missing gateway counter')
        timers = profile.timer_snapshot(coupon)
        timers.update({k: v for k, v in profile.timer_snapshot(gw).items()
                       if k.startswith('spring_cloud_gateway_requests:coupon-claim-route:')})
        return (counts, timers, profile.statement_snapshot(self.sql),
                lab.value(gw, 'mall_gateway_adaptive_limit', 'route="coupon-claim"'), gw)

    def drain(self, template, expected):
        ids = template if isinstance(template, list) else [template]
        lab.require(len(ids) in (1, 10) and all(type(t) is int and 0 < t < 2**63 for t in ids), 'Unsafe template identifier')
        selection = ','.join(map(str, ids))
        def complete():
            self.check_apps()
            numbers = self.sql(f"""
                SELECT COUNT(*), COUNT(delivered_at) FROM mall_coupon.coupon_claim_issue
                WHERE template_id IN ({selection})
            """)
            issued, done = map(int, numbers.split())
            return issued >= expected and done == issued
        lab.until(complete, 42, 'Unsettled issuance')

    def template_evidence(self, template):
        details = self.sql(f"""
            SELECT i.user_id,i.claim_id,CAST(UNIX_TIMESTAMP(i.accepted_at)*1000 AS SIGNED),
                   CAST(UNIX_TIMESTAMP(i.delivered_at)*1000 AS SIGNED)
            FROM mall_coupon.coupon_claim_issue i JOIN mall_coupon.user_coupon w
            ON w.template_id=i.template_id AND w.id=i.claim_id AND w.user_id=i.user_id
            WHERE i.template_id={template} AND i.user_ordinal=1 AND i.retry_at IS NULL
            AND i.request_key=CONCAT('issue-',i.user_id) AND w.status=0 AND w.order_id IS NULL
        """)
        entries = [list(map(int, line.split())) for line in details.splitlines()]
        inventory = list(map(int, self.sql(f"""
            SELECT total, received, (SELECT COUNT(*) FROM mall_coupon.coupon_claim_issue WHERE template_id={template}),
                   (SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={template})
            FROM mall_coupon.coupon_template WHERE id={template}
        """).split()))
        rows = self.sql(f"""
            SELECT bucket_id,quota,issued,confirmed FROM mall_coupon.coupon_template_bucket
            WHERE template_id={template} ORDER BY bucket_id
        """)
        buckets = [list(map(int, line.split())) for line in rows.splitlines()]
        prefix = 'coupon:{' + str(template) + '}:'
        redis = lab.execute(['docker', 'exec', self.redis, 'redis-cli', '--raw', 'EVAL',
                             "return {redis.call('GET',KEYS[1]) or 'missing',redis.call('HLEN',KEYS[2]),"
                             "redis.call('EXISTS',KEYS[3],KEYS[4],KEYS[5])}", '5',
                             *[prefix + k for k in ('stock', 'claims', 'claim:payloads', 'claim:requests', 'claim:due')]])
        return entries, inventory, buckets, redis.splitlines()

    def audit_claims(self, row, first, driver, template):
        count = self.data.get('template_count')
        if count:
            ids = cohort_templates(driver, count)
            return reconcile_templates(row, first, driver, [self.template_evidence(t) for t in ids])
        entries, inventory, buckets, redis = self.template_evidence(template)
        row.update(inventory=inventory, redis=redis, bucket_counts=buckets)
        return (reconcile(first, row, driver, entries) and inventory == [row['planned'], *([len(entries)] * 3)]
                and buckets_match(self.data['buckets'], row['planned'], entries, buckets)
                and row['redis'] == [str(row['planned'] - len(entries)), str(len(entries)), '0'])

    def issue_traffic(self, row, first, rate, seconds):
        return lab.execute(['taskset', '-c', self.client, 'node', 'perf/chain/cloud-claims.cjs', str(first),
                           str(rate), str(seconds)], self.driver_environment(), timeout=seconds + 25)

    def stage(self, kind, rate, seconds):
        index = len(self.data['stages'])
        first = 800000000 + (SLOT_STRIDE if self.slots else 100000) * index
        self.phase(f'{kind} {rate}/s for {seconds}s')
        row = dict(kind=kind, rate=rate, seconds=seconds, planned=rate * seconds, audited=False, qualified=False)
        self.data['stages'].append(row)
        self.save()
        before, timers, statements, limit, _ = self.metrics()
        if self.slots:
            row['admission_before'] = self.admission
            threads = {name: profile.scheduler(self.pids[name]) for name in self.apps}
        cpu, processes = lab.cpu_ticks(), profile.cpu_snapshot(self.pids)
        raw = self.issue_traffic(row, first, rate, seconds)
        driver = json.loads(raw)
        if self.profiling:
            self.sample_windows.append(sample_span(driver, seconds))
        row.update({k: driver[k] for k in ('peak', 'delay_ms', 'stop', 'failures', 'transport', 'stop_at')})
        row['client_limit'] = driver['client_limit']
        row['endpoint_port'] = driver['port']
        expected_port = lab.PORTS['coupon' if self.direct_batch else 'gateway']
        lab.require(driver['port'] == expected_port, 'Claim endpoint mismatch')
        row['quota_headers'] = driver['quota_headers']
        row.update(launched=len(driver['samples']), cpu=lab.busy_pct(cpu, lab.cpu_ticks()),
                   cores=profile.core_delta(processes, profile.cpu_snapshot(self.pids)))
        lab.require(driver['client_limit'] == self.data['inflight_limit'], 'Unexpected client ceiling')
        row['client_cpu_cores'] = driver['client_cpu_cores']
        if self.slots:
            row['cpu_detail'] = profile.cpu_breakdown(cpu, lab.cpu_ticks())
            row['scheduler'] = {name: profile.schedule_delta(previous, profile.scheduler(self.pids[name]))
                                for name, previous in threads.items()}
        self.save()
        lab.require(re.fullmatch(r'[1-9]\d{0,18}', driver['template']), 'Invalid coupon template')
        template = int(driver['template'])
        if row['stop']:
            time.sleep(3)
        ids = cohort_templates(driver, self.data.get('template_count', 1))
        self.drain(ids if len(ids) > 1 else template, sum(1 for r in driver['samples'] if r[3]))
        after, finish, end, last, gateway = self.metrics()
        if self.slots:
            row['admission_after'] = self.admission
            lab.require(self.admission['peak'] >= row['admission_before']['peak'], 'Admission peak regressed')
        row['gateway_limits'] = [limit, last]
        row['delta'] = {k: round(after[k] - v, 3) for k, v in before.items() if v is not None and after[k] is not None}
        verify_wakes(row['delta'])
        if not self.direct_batch:
            verify_permits(row['delta'], self.data['gateway_wait_ms'])
            row['last_saturation'] = last_saturation(gateway, row['delta']['gateway_rejected'] + row['delta']['permit_entered'])
        first_warmup = index == 0 and kind == 'warmup' and self.data.get('issuer_target') is not None
        row['timers'] = stage_timers(timers, finish, first_warmup, row['launched'])
        row['sql'] = profile.statement_delta(statements, end)
        row['audited'] = self.audit_claims(row, first, driver, template)
        if row['audited']:
            verify_limits(row, self.data['limit_arm'])
        if self.admission_arm == 'async':
            lab.require(row['accepted'] <= row['delta']['worker_submissions'] <= row['launched'],
                        'Worker admission mismatch')
        if self.wallet_arm == 'prepared':
            lab.require(row['delta']['wallet_bound'] >= row['delivered'], 'Unverified wallet write path')
        if self.ledger_arm == 'prepared':
            lab.require(row['delta']['ledger_inserts'] >= row['delivered'], 'Missing durable ledger bindings')
            if row['rate'] >= 400 and row['accepted'] > 0:
                if self.data.get('preflight_mode') == 'combined':
                    lab.require(row['delta']['preflight_fresh'] > 0, 'Combined receipt lookup not exercised')
                else:
                    lab.require(row['delta']['ledger_lookups'] > 0, 'Batch receipt lookup not exercised')
        row['qualified'] = qualified(row)
        if row['qualified']:
            if self.lock_plan and kind != 'warmup':
                verify_lock_work(row, self.lock_plan, self.data['buckets'])
            lab.require(row['delta']['fetch_batches'] > 0 and row['delta']['fetch_records'] >= row['delivered'],
                        'Insufficient issuer consumer evidence')
        self.save()
        print(json.dumps({k: v for k, v in row.items() if k not in ('timers', 'sql')}), flush=True)
        lab.require(row['audited'], 'Coupon accounting mismatch')
        return row['qualified']

    def measure_direct(self, kind, rate, seconds):
        passed = self.stage(kind, rate, seconds)
        latest = self.data['stages'][-1]
        if passed or self.boundary_rechecks >= 2 or not window_miss(latest):
            return passed
        latest['recheck'] = latest['stop_at']['reason']
        self.boundary_rechecks += 1
        time.sleep(6)
        return self.stage(kind, rate, seconds)

    def run(self):
        self.phase('claims listener preflight')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        self.stage('warmup', 10, 60 if self.wallet_arm else 15)
        warm = self.data['stages'][0]
        lab.require(not warm['stop'] and warm['delivered'] == warm['planned'], 'Warmup failed')
        rates = RATES if self.data['limit_arm'] == 'standard' else LIMIT_RATES
        burst = self.data.get('burst_only', False)
        if burst:
            self.data['confirmed_rate'] = None
            self.data['burst_passed'] = run_burst(self.stage, self.data['stages'])
        elif self.direct_batch:
            self.data['confirmed_rate'] = direct_capacity(self.measure_direct, rates=self.direct_rates,
                                                          fallback='issuer_target' not in self.data)
        else:
            self.data['confirmed_rate'] = confirm_capacity(self.stage, rates=SLOT_RATES if self.slots else rates)
        self.data['verified_hits'] = {k: sum(r['delta']['hits_' + k] for r in self.data['stages']
                                             if r['kind'] != 'warmup' and r['qualified']) for k in self.flags}
        waits = sum(r['delta']['admission_linger'] for r in self.data['stages']
                    if r['qualified'] and r['kind'] != 'warmup')
        self.data['qualified_waits'] = waits
        met = self.data['burst_passed'] if burst else self.data['confirmed_rate'] is not None
        self.data['passed'] = met and bool(waits) == bool(self.data['linger_ms'])
        for key, enabled in self.flags.items():
            if bool(self.data['verified_hits'][key]) != bool(enabled):
                self.data['passed'] = False
        if self.profiling:
            self.phase('aggregate issuer samples')
            self.capture_profiles()
        self.phase('finished')
        lab.require(met, 'Burst objective missed' if burst else 'No repeated issuance rate met the delivery objective')
        lab.require(self.data['passed'], 'Selected issuer path was not exercised as configured')


def direct_capacity(stage, pause=time.sleep, rates=DIRECT_RATES, fallback=True):
    qualified_rates = []
    best = None
    for rate in rates:
        if not stage('probe', rate, 30):
            break
        if rate >= 800 and (fallback or rate == rates[-1]):
            if not stage('repeat', rate, 60):
                break
            best = rate
        else:
            qualified_rates.append(rate)
    if best is None and fallback:
        for rate in reversed(qualified_rates[-2:]):
            pause(6)
            if stage('repeat', rate, 60):
                return rate
    return best


def confirm_capacity(stage, pause=time.sleep, rates=RATES):
    passed = []
    for rate in rates:
        if not stage('probe', rate, 30):
            break
        passed.append(rate)
    for rate in reversed(passed[-2:]):
        pause(6)
        if stage('repeat', rate, 60):
            return rate
    return None


def publish_summary(data):
    if not os.getenv('GITHUB_STEP_SUMMARY'):
        return
    lines = [f"### Coupon issuance / {data['buckets']} buckets / {data['issue_workers']} consumers / {data['variant']}",
             "Middle window skips 5s at the start and 1s at the end. P99 ends at the database confirmation timestamp.",
             "", "| Stage | Buyers/s | Sent / planned | Receipts / wallet | Accepted/s | Confirmed/s | P99 ms | Result |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |"]
    for r in data['stages']:
        ok = burst_qualified(r) if data.get('burst_only') and r['kind'] != 'warmup' else r['qualified']
        label = 'warmup' if r['kind'] == 'warmup' else ('pass' if ok else 'failed')
        if not r['audited']:
            label = 'incomplete'
        elif r['stop']:
            label = r['stop']
        lines.append(f"| {r['kind']} | {r['rate']} | {r.get('launched','-')} / {r['planned']} | "
                     f"{r.get('accepted','-')} / {r.get('delivered','-')} | {r.get('accepted_tps','-')} | "
                     f"{r.get('delivered_tps','-')} | {r.get('send_to_confirm_ms',{}).get('p99','-')} | {label} |")
    lines.extend(['', '| Stage | Buyers/s | Waited batches | Admission batch | Kafka batch | Wallet batch | Commits / coupon | Lock wait ms |',
                  '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |'])
    for r in data['stages']:
        if not r['audited'] or not r['delivered']:
            continue
        delta = r['delta']
        batches = delta.get('admission_count', 0)
        size = round(delta['admission_sum'] / batches, 2) if batches else '-'
        commits = r['sql'].get('mall_coupon:COMMIT:other', {}).get('count')
        cost = round(commits / r['delivered'], 3) if commits is not None else '-'
        fetched = round(delta['fetch_records'] / delta['fetch_batches'], 2) if delta['fetch_batches'] else '-'
        delivered = round(delta['delivery_sum'] / delta['delivery_count'], 2) if delta.get('delivery_count') else '-'
        lines.append(f"| {r['kind']} | {r['rate']} | {delta['admission_linger']} | {size} | {fetched} | {delivered} | {cost} | "
                     f"{delta.get('Innodb_row_lock_time', '-')} |")
    if data.get('slots') or data.get('direct_batch'):
        lines.extend(['', '| Rate | Client peak | Issuer peak so far | DB registration P99 | Confirmation after DB P99 |'
                      ' CPU busy | Client cores | Sentinel refusals |',
                      '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |'])
        for row in data['stages']:
            if not row.get('audited'):
                continue
            cpu = [row['cpu']['cpu' + key] for key in data['cpu_set']['services'].split(',') if 'cpu' + key in row['cpu']]
            load = round(sum(cpu) / len(cpu), 2) if cpu else '-'
            lines.append(f"| {row['rate']} × {row['seconds']} | {row['peak']} | {row['admission_after']['peak']} | "
                         f"{row['send_to_register_ms'].get('p99', '-')} | {row['register_to_confirm_ms'].get('p99', '-')} | "
                         f"{load} | {row['client_cpu_cores']:.2f} | {row['delta']['sentinel_rejected']} |")
    with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a', encoding='utf8') as report:
        report.write('\n'.join(lines) + '\n\n')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--buckets', type=int, choices=(1, 8), required=True)
    parser.add_argument('--workers', type=int, choices=(1, 2), required=True)
    parser.add_argument('--reads', action='store_true')
    parser.add_argument('--linger-ms', type=int, choices=(0, 24), default=0)
    parser.add_argument('--fetch-order', choices=('control-first', 'candidate-first'))
    parser.add_argument('--gateway-pair', type=int, choices=(0, 75))
    parser.add_argument('--limit-order', choices=('limited-first', 'unlimited-first'))
    parser.add_argument('--slots', type=int, choices=SLOT_LEVELS)
    parser.add_argument('--direct-batch', type=int, choices=DIRECT_BATCHES)
    parser.add_argument('--admission', choices=('sync', 'async'))
    parser.add_argument('--wallet', choices=('mapper', 'prepared'))
    parser.add_argument('--ledger', choices=('mapper', 'prepared'))
    parser.add_argument('--lock-plan', choices=('reference', 'quota', 'both'))
    args = parser.parse_args()
    validate_pair(args.direct_batch, args.admission, args.wallet, args.ledger)
    lab.check_host()
    if args.direct_batch:
        arm = direct_arm(args)
        wait, gateway_wait = 75, 0
    else:
        arm = slot_arm(args) if args.slots else gateway_arm(args, lab.SECOND_STACK)
        wait, gateway_wait = compare_options(args, lab.SECOND_STACK) if arm == 'standard' else (75, 48)
    with ExitStack() as stack:
        runner = ClaimRunner(stack, args.buckets, args.workers, args.reads, args.linger_ms,
                             wait, args.fetch_order, gateway_wait, arm, args.slots, args.direct_batch, args.admission, args.wallet, args.ledger,
                             args.lock_plan)
        try:
            runner.run()
        except Exception as error:
            runner.diagnostics()
            print('Failure during', runner.data.get('phase'), type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            publish_summary(runner.data)


if __name__ == '__main__':
    main()
