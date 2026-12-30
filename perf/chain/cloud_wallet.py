import json
import os
import secrets
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_admission_trial as admission
import cloud_background
import cloud_bind_trial as bind
import cloud_checkout as lab
import cloud_claim_pressure as pressure
import cloud_expedite_trial as expedite
import cloud_green
import cloud_layout_trial as layout
import cloud_lock_trial as lock
import cloud_orders
import cloud_paths
import cloud_profile as profile
import cloud_expiry
from cloud_checkout import require

PLANS = {'instant': ('checkout',), 'stages': ('prepare_coupon', 'prepare_order', 'quote', 'bind', 'capture'),
         'existing': ('prepare_coupon', 'checkout')}
CAPTURE_ARMS = ('single', 'batch')
NOTIFY_ARMS = ('immediate', 'signal')
PAIRS = {'component-capture-pair': CAPTURE_ARMS, 'component-capture-reverse': CAPTURE_ARMS[::-1],
         'component-notify-pair': NOTIFY_ARMS, 'component-notify-reverse': NOTIFY_ARMS[::-1],
         **layout.PAIRS, **expedite.PAIRS, **bind.PAIRS, **admission.PAIRS, **lock.PAIRS}


def wallet_plan(suite):
    if suite in PAIRS:
        return 'instant', PAIRS[suite]
    if suite == 'component-delivery':
        return 'instant', (None,)
    scope = suite.removeprefix('component-')
    require(scope in PLANS and suite == 'component-' + scope, 'Unexpected wallet experiment')
    return scope, (None,)


def verify_steps(row, scope):
    require(tuple(row['reports']) == PLANS[scope] and row['scope'] == scope, 'Unexpected wallet steps')
    for name, r in row['reports'].items():
        totals = r['per_second']['totals']
        require(not r['failures'] and not r['late'] and not r['dropped'] and r['first'] == row['first']
                and row['planned'] == r['planned'] == r['launched'] == r['completed'] == totals['total_paid']
                and not totals['final_inflight'], 'Incomplete wallet step')
        if name in ('quote', 'bind', 'capture'):
            require(totals['total_calls'] == row['planned'], 'Unexpected request amplification')


def sample_summary(points):
    if not points:
        return {}
    prev = [-1, 0, 0, 0]
    for at, charged, posted, redeemed in points:
        require(at > prev[0] and charged >= prev[1] and posted >= prev[2] and redeemed >= prev[3]
                and charged >= posted >= redeemed, 'Non-monotone settlement snapshot')
        prev = [at, charged, posted, redeemed]
    return dict(pending_post_peak=max(c-p for _, c, p, _ in points),
                pending_use_peak=max(p-r for _, _, p, r in points),
                pending_end=points[-1][1]-points[-1][3])


def wallet_schedule(scope, paired=False):
    if scope != 'instant':
        return ((1, 1), (5, 20), (10, 20), (20, 20), (40, 20), (80, 20), (160, 20))
    rates = (10, 20, 40, 80, 120, 160, 200) + (() if paired else (320, 500, 1000))
    return [(1, 1), (1, 20), (3, 20), (5, 20)] + [(rate, seconds) for rate in rates for seconds in (30, 60)]


def single_buyer_drift(row):
    if row['scope'] != 'instant' or row['interrupted'] or row['eligible'] or row['seconds'] < 20:
        return False
    window = row['windows']['checkout']
    report = row['reports']['checkout']
    timeline = report['per_second']
    counts = row['path_delta']
    return (window['reasons'] == ['persistent_net_backlog'] and window['net_backlog'] == 1
            and row['measured_reuse'] and row['audit_passed'] and row['template_closed']
            and row['planned'] == row['paid'] == row['captured'] == row['launched'] == row['matched_receipts']
            and report['peak'] < 512 and not (report['failures'] or report['dropped'] or report['late'])
            and not counts['green_rejected'] and timeline['totals']['final_inflight'] == 0
            and 0 <= timeline['total_seconds'] - timeline['window_seconds'] <= 1
            and row['debt']['pending_end'] == 0
            and max(row['debt']['pending_post_peak'], row['debt']['pending_use_peak']) <= row['planned'] * 0.05)


def verify_delivery(row):
    groups = row['delivery']
    require(set(groups) == {'wait', 'immediate'} and groups['wait']['wait'] and not groups['immediate']['wait'],
            'Invalid delivery cohorts')
    require(sum(g['launched'] for g in groups.values()) == row['launched'], 'Mismatched buyer count')
    for call, field in [('expedite', 'expedited'), ('receipt', 'reads')]:
        require(sum(g[field] for g in groups.values()) == row['calls'].get(call, 0), 'Unmatched receipt traffic')
    if row['interrupted']:
        return
    counters = row['path_delta']
    waiting = groups['wait']['launched']
    require(sum(counters['receipt_' + k] for k in ('direct', 'notified', 'timeout')) == waiting,
            'Receipt observation mismatch')
    require(groups['wait']['reads'] + groups['wait']['expedited'] >= counters['receipt_timeout'],
            'Unconfirmed timed out receipt')
    for g in groups.values():
        require(all((g[k] or {}).get('count', 0) == g['launched'] for k in ('ready', 'buyer'))
                and 0 <= g['throttled'] <= g['expedited'] <= g['launched'], 'Unmatched delivery timing')
        if row['planned'] > 1:
            require(g['launched'] * 2 == row['planned'] == 4 * g['snapshots'], 'Unbalanced quote cohort')


def priority_pressure(counts, split, calls):
    entry = counts['green_entry_permit']
    queue = counts['green_worker_queue']
    pending = counts['green_queue_pending']
    require(0 <= pending <= calls - counts['green_order_validations'], 'Unverified read-only fallback')
    throttled = sum(group['throttled'] for group in split.values())
    require(min(entry, queue, throttled) >= 0 and entry + queue == counts['green_rejected']
            and entry + queue <= calls and throttled <= calls, 'Unmatched expedite pressure')
    return dict(entry_rejected=entry, worker_rejected=queue, client_throttled=throttled, queue_pending=pending)


def capture_path(row, enabled):
    delta = row['delta']
    batches, batched = delta['capture_batches'], delta['capture_batched']
    singles, failures = delta['capture_singles'], delta['capture_failures']
    fallback, bypass = delta['capture_fallback'], delta['capture_bypass']
    queue = row['timers']['order'].get('mall_order_payment_capture_queue', {})
    queued = queue.get('count', 0)
    require(min(batches, batched, singles, failures, fallback, bypass) >= 0
            and 2 * batches <= batched <= 16 * batches and fallback != 1
            and (enabled or not any((queued, batches, fallback, failures, bypass))), 'Invalid capture batches')
    if not row['interrupted']:
        require(singles + batched == delta['guarded_committed'] == row['captured'] == row['planned']
                and failures == delta['guarded_rechecked'] == 0 and fallback + bypass <= singles
                and queued == (row['captured'] if enabled else 0), 'Unattributed wallet capture')
    return dict(batch_commits=batches, batch_rows=batched, singles=singles, fallback=fallback, bypass=bypass,
                failures=failures, queued=queued, queue_ms=queue.get('mean_ms'), path_exercised=batched > 0,
                inserts=row['statements'].get('mall_order:INSERT:local_channel_charge', {}).get('count'))


def notification_counters(payload, enabled):
    require(lab.value(payload, 'mall_coupon_issue_expedite_await_pending_signal_enabled') == int(enabled),
            'Unexpected pending signal setting')
    counts = {}
    for key in ('signal_wait', 'signal_delivered', 'signal_timeout', 'signal_skipped'):
        value = lab.value(payload, 'mall_coupon_issue_expedite_operations_total', f'outcome="{key}"')
        require(value is not None and value.is_integer() and value >= 0 and (enabled or value == 0),
                'Invalid pending signal counter')
        counts['green_' + key] = int(value)
    return counts


def verify_client_receipts(row):
    counts = row['client_receipts']
    claim, expedite = counts['claim'], counts['expedite']
    require(all(type(group[k]) is int and group[k] >= 0 for group in (claim, expedite)
                for k in ('PENDING', 'DELIVERED')), 'Invalid client receipt counters')
    if not row['interrupted']:
        require(claim['PENDING'] + claim['DELIVERED'] == row['planned']
                and expedite['PENDING'] + expedite['DELIVERED'] + row['pressure']['client_throttled']
                == row['calls'].get('expedite', 0) <= claim['PENDING']
                and claim['PENDING'] - expedite['DELIVERED'] <= row['calls'].get('receipt', 0),
                'Unmatched client receipt outcomes')


def notification_path(row, enabled):
    counts = row['path_delta']
    waiting, delivered, timeout, skipped = (counts['green_signal_' + key]
                                            for key in ('wait', 'delivered', 'timeout', 'skipped'))
    pending = counts['green_queue_pending'] + counts['green_worker_queue']
    candidates = pending + counts['green_receipt_fallback']
    require(not any(counts['receipt_' + k] for k in ('direct', 'notified', 'timeout')),
            'Claim POST waited for delivery')
    require(min(waiting, delivered, timeout, skipped) >= 0 and (enabled or not any((waiting, delivered, timeout, skipped)))
            and waiting + skipped <= candidates <= row['calls'].get('expedite', 0), 'Unattributed pending signal')
    if not row['interrupted']:
        expedite = row['client_receipts']['expedite']
        require(waiting == delivered + timeout and (not enabled or pending <= waiting + skipped)
                and delivered <= expedite['DELIVERED'] and timeout + skipped <= expedite['PENDING'],
                'Incomplete pending signal outcome')
    return dict(fallbacks=candidates, waiting=waiting, delivered=delivered, timeout=timeout, skipped=skipped,
                receipt_reads=row['calls'].get('receipt', 0), path_exercised=waiting > 0)


def summarize_pair(data):
    rows = [r for r in data['stages'] if r['seconds'] >= 20 or r['interrupted']]
    data['highest_capture_input'] = max((r['rate'] for r in rows if not r['interrupted'] and r['rate'] >= 5
                                         and r['windows']['checkout']['eligible']), default=0)
    data['failed_windows'] = [{k: r[k] for k in ('first', 'rate', 'seconds', 'interrupted')}
                              for r in rows if not r['eligible']]
    if 'first_arm' not in data:
        return

    def qualified(arm):
        return {(r['rate'], r['seconds']): r for r in arm['stages'] if r['seconds'] in (30, 60)
                and 'repeat_of' not in r and r['eligible'] and r['audit_passed'] and r['expiry_confirmed']
                and r['planned'] == r['captured'] == r['verified_payments']}

    left, right = qualified(data['first_arm']), qualified(data)
    path = ('layout_path' if data['arm'] in layout.ARMS else
            'capture_path' if data['arm'] in CAPTURE_ARMS else 'notification_path')
    if data.get('suite') in expedite.PAIRS:
        path = 'expedite_path'
    if data.get('suite') in bind.PAIRS:
        path = 'bind_path'
    if data.get('suite') in admission.PAIRS:
        path = 'admission_path'
    if data.get('suite') in lock.PAIRS:
        path = 'lock_path'
    data['matched_windows'] = []
    matched = left.keys() & right.keys()
    for key in sorted(matched):
        if path in ('bind_path', 'admission_path', 'lock_path') and key[1] == 60 and (key[0], 30) not in matched:
            continue
        a, b = left[key], right[key]
        require(a['first'] == b['first'] and a['planned'] == b['planned'], 'Mismatched wallet comparison cohort')
        data['matched_windows'].append(dict(first=a['first'], rate=key[0], seconds=key[1],
                                            path_exercised=a[path]['path_exercised'] or b[path]['path_exercised']))


def check_instant(row):
    calls, counts, split = row['calls'], row['path_delta'], row['split']
    snap, lookup = split['snapshot'], split['lookup']
    require(lookup['forwarded'] == 0 and min(counts.values()) >= 0, 'Invalid price context baseline')
    require(all(0 <= arm['throttled'] <= arm['expedited'] for arm in (snap, lookup)),
            'Invalid receipt fallback count')
    require(calls.get('expedite', 0) == snap['expedited'] + lookup['expedited']
            and calls.get('payment_lookup', 0) == 0, 'Hidden frontend request')
    require(sum(calls.values()) == row['reports']['checkout']['per_second']['totals']['total_calls'],
            'Frontend call counts differ')
    row['pressure'] = priority_pressure(counts, split, calls.get('expedite', 0))
    if row['interrupted']:
        return
    n = row['planned']
    require(all(calls.get(k, 0) == n for k in ('claim', 'buy', 'quote', 'apply', 'pay')),
            'Incomplete immediate checkout')
    for arm, size in ((snap, (n+1)//2), (lookup, n//2)):
        for key in ('ready', 'quote', 'bind', 'pay', 'buyer'):
            require((arm['times'][key] or {}).get('count', 0) == size, 'Price arm timing mismatch')
    priority = counts['green_order_validations']
    require(0 <= priority <= calls.get('expedite', 0), 'Unverified order validation')
    require((n+1)//2 >= snap['forwarded'] >= counts['quote_used'] and counts['quote_issued'] >= snap['forwarded']
            and counts['quote_used'] + counts['quote_fallback'] == n
            and counts['remote_order_reads'] == counts['quote_fallback'] + priority, 'Quote attribution mismatch')
    require(not counts['green_disabled'] and not counts['green_quarantined'] and not counts['green_failed'],
            'Expedited delivery unavailable')
    row['measured_reuse'] = counts['quote_used'] > 0 and n > 1


class Wallet(cloud_green.GreenCheckout):
    def __init__(self, stack, scope, arm=None, previous=None):
        super().__init__(stack)
        require(scope in PLANS, 'Invalid wallet scope')
        self.data.update(scope=scope, variant='preissued', experiment='component-wallet', await_delivery=True,
                         direct_expedite=False, intended_mix=None, mix_rate=None, primary='buyer_capture')
        self.scope = scope
        self.arm = arm
        self.expedite_pair = arm is not None and os.getenv('SUITE') in expedite.PAIRS
        self.notification_pair = arm in NOTIFY_ARMS and not self.expedite_pair
        self.bind_pair = arm in bind.ARMS
        self.lock_pair = arm in lock.ARMS
        self.measure_binding = self.bind_pair or self.lock_pair
        self.admission_pair = arm in admission.ARMS
        self.layout_trial = arm in layout.ARMS
        self.layout_balanced = self.layout_trial or self.admission_pair
        self.paired_delivery = os.getenv('SUITE') == 'component-delivery'
        if scope == 'instant':
            self.quote_trial = True
            self.data['order_fetch_options'] = cloud_background.settings(True)
            self.context_key = secrets.token_hex(32)
            self.data.update(variant='parallel-quote', quote_context=True, direct_expedite=True, await_delivery=False,
                             merchant_polling=False, primary='CAPTURED', combined_binding=True)
            self.data['queue_pending_enabled'] = True
            if self.paired_delivery:
                self.data.update(variant='paired-delivery', await_delivery=True)
        if arm is not None:
            suite = os.environ['SUITE']
            require(scope == 'instant' and suite in PAIRS and PAIRS[suite][int(previous is not None)] == arm,
                    'Unexpected wallet comparison arm')
            self.data.update(suite=suite, arm=arm, inflight_limit=512,
                             server_await_delivery=self.notification_pair or self.expedite_pair)
            if self.layout_trial:
                self.lanes, buckets = layout.ARMS[arm]
                self.data.update(partitions=self.lanes, buckets=buckets, issuer_partitioning='native')
            elif self.admission_pair:
                admission.configure(self.data)
            elif self.expedite_pair:
                self.data.update(await_pending_signal=False, reserve_before_validation=arm == 'reserved')
            elif self.notification_pair:
                self.data['await_pending_signal'] = arm == 'signal'
            elif self.measure_binding:
                self.data.update(bind_batches=arm == 'bind-batch', configured_bind_workers=1, await_pending_signal=False)
                if self.lock_pair:
                    self.data['grouped_lock'] = arm == 'lock-batch'
            elif arm in CAPTURE_ARMS:
                self.capture_trial = True
                self.data.update(guarded_batches=arm == 'batch', configured_capture_workers=1)
            require(self.data['guarded_capture_percent'] == 100, 'Guarded capture required')
            if previous is not None:
                require(previous['passed'] and previous['phase'] == 'finished' and previous['arm'] == PAIRS[suite][0]
                        and 'first_arm' not in previous and all(self.data[key] == previous[key] for key in
                            ('suite', 'revision', 'cpu_set', 'machine', 'cpus', 'order_fetch_options', 'inflight_limit',
                             'guarded_capture_percent', 'server_await_delivery', 'await_delivery', 'queue_pending_enabled')),
                        'Invalid first wallet comparison')
                if self.layout_trial:
                    layout.verify_first(previous, self.data)
                if self.expedite_pair:
                    expedite.verify_first(previous, self.data)
                if self.bind_pair:
                    bind.verify_first(previous, self.data)
                if self.lock_pair:
                    lock.verify_first(previous, self.data)
                if self.admission_pair:
                    admission.verify_first(previous, self.data)
                self.data['first_arm'] = previous

    def ready(self):
        if not super().ready():
            return False
        if not self.admission_pair:
            return True
        return admission.assigned(lab.fetch(self.ports['coupon'], 'prometheus'), self.data)

    def service_options(self, service, name, port):
        flags = super().service_options(service, name, port)
        if self.scope == 'instant':
            flags.append('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true')
            if service == 'coupon':
                flags.append('--mall.coupon.issue.expedite.prefer-pending-on-full-queue=true')
                if self.admission_pair:
                    flags.extend(admission.options(self.data))
                if self.notification_pair or self.expedite_pair:
                    enabled = str(self.data['await_pending_signal']).lower()
                    flags.extend(['--mall.coupon.issue.await-delivery=true',
                                  '--mall.coupon.issue.expedite.await-pending-signal=' + enabled])
                if self.expedite_pair and self.data['reserve_before_validation']:
                    flags.append('--mall.coupon.issue.expedite.reserve-before-validation=true')
                if self.measure_binding:
                    flags.append('--mall.coupon.issue.expedite.await-pending-signal=false')
                if self.lock_pair and self.data['grouped_lock']:
                    flags.append('--mall.coupon.lock.grouped-write=true')
            if service == 'order':
                flags += self.data['order_fetch_options']
                if self.measure_binding:
                    flags.extend(['--mall.order.coupon.bind-batches=' + str(self.data['bind_batches']).lower(),
                                  '--mall.order.coupon.bind-workers=1'])
                if self.lock_pair and self.data['grouped_lock']:
                    flags.append('--mall.order.coupon.grouped-lock=true')
        return flags

    def observed_order_counters(self, payload):
        counts = super().observed_order_counters(payload)
        if self.capture_trial:
            counts.update(cloud_paths.capture_counters(payload, self.data['guarded_batches']))
            self.data['observed_capture_workers'] = int(lab.value(payload, 'mall_order_payment_capture_workers'))
        if self.measure_binding:
            counts.update(bind.counters(payload, self.data))
        return counts

    def instant_counters(self, metrics, timers=None):
        coupon = metrics['coupon']
        sale = metrics['seckill']
        counts = self.observed_coupon_counters(coupon)
        counts.update(pressure.counters(coupon))
        if self.layout_trial:
            counts.update(layout.counters(metrics, self.lanes, self.data))
        if self.admission_pair:
            counts.update(admission.counters(metrics, self.data))
        if self.measure_binding:
            self.data['observed_pending_signal'] = bind.coupon_controls(coupon)
        if self.lock_pair:
            counts.update(lock.counters(metrics, self.data, timers))
        if self.expedite_pair:
            enabled = self.data['reserve_before_validation']
            counts.update(expedite.counters(coupon, enabled))
            self.data['observed_reserve_enabled'] = bool(lab.value(coupon, expedite.PREFIX + 'reserve_enabled'))
            self.data['observed_reserve_capacity'] = int(lab.value(coupon, expedite.PREFIX + 'reserve_capacity'))
            self.reserve_held = expedite.held(coupon, enabled)
        if self.notification_pair or self.expedite_pair:
            counts.update(notification_counters(coupon, self.data['await_pending_signal']))
        if self.paired_delivery or self.notification_pair or self.expedite_pair:
            for outcome in ('direct', 'notified', 'timeout'):
                value = lab.value(coupon, 'mall_coupon_issue_receipt_total', f'outcome="{outcome}"')
                require(value is not None and value.is_integer() and value >= 0, 'Missing receipt counter')
                counts['receipt_' + outcome] = int(value)
        pending = lab.value(coupon, 'mall_coupon_issue_expedite_operations_total', 'outcome="queue_pending"')
        require(pending is not None and pending.is_integer() and pending >= 0, 'Missing queue fallback count')
        counts['green_queue_pending'] = int(pending)
        for reason in ('entry_permit', 'worker_queue'):
            value = lab.value(coupon, 'mall_coupon_issue_expedite_rejections_total', f'reason="{reason}"')
            require(value is not None and value.is_integer() and value >= 0, 'Missing priority rejection reason')
            counts['green_' + reason] = int(value)
        counts.update(cloud_background.counters(metrics['order']))
        counts.update(cloud_paths.quote_counters(coupon, True, ('used', 'fallback')))
        counts.update(cloud_paths.quote_counters(sale, True, ('issued',)))
        validations = lab.value(coupon, 'mall_coupon_issue_expedite_duration_seconds_count', 'phase="order_validation"')
        require(validations is not None and validations.is_integer() and validations >= 0,
                'Missing priority order validations')
        counts['green_order_validations'] = int(validations)
        key = 'mall_internal_http:mall-order-service:getOrder:200'
        coupon_timers = timers['coupon'] if timers is not None else profile.timer_snapshot(coupon)
        counts['remote_order_reads'] = int(coupon_timers.get(key, {}).get('count', 0))
        return counts

    def sample(self, first, count):
        cohort = f'user_id BETWEEN {first} AND {first+count-1}'
        return list(map(int, self.sql(f"""
            SELECT
              (SELECT COUNT(*) FROM mall_order.local_channel_charge WHERE {cohort}),
              (SELECT COUNT(*) FROM mall_order.order_payment_ledger WHERE {cohort} AND state='PAID'),
              (SELECT COUNT(*) FROM mall_coupon.coupon_settlement WHERE {cohort} AND status=1)
        """).split()))

    def diagnostics_snapshot(self):
        metrics = {name: lab.fetch(port, 'prometheus') for name, port in self.ports.items()}
        timers = {name: profile.timer_snapshot(payload) for name, payload in metrics.items()}
        counters = self.instant_counters(metrics, timers) if self.scope == 'instant' else None
        return timers, counters

    def wallet_environment(self):
        env = super().driver_environment() | dict(MODE='component-wallet')
        env.pop('CHECKOUT_GREEN_PERCENT')
        env.pop('CHECKOUT_GREEN_NOTIFY')
        env['CHECKOUT_RECEIPT_PAIR'] = str(self.paired_delivery).lower()
        if self.arm:
            env['CHECKOUT_WALLET_PAIR'] = 'true'
        if self.layout_balanced:
            env['CHECKOUT_LAYOUT_PAIR'] = 'true'
        return env

    def finish_counters(self, row, before, *, settled=False):
        end = self.order_counters(self.ports['order'])
        row['delta'] = {k: end[k]-before[k] for k in before}
        if self.capture_trial:
            row['capture_path'] = capture_path(row, self.data['guarded_batches'])
        if self.measure_binding:
            if row['interrupted'] and not settled:
                self.interrupted_bind_initial = before
            else:
                row['bind_path'] = bind.evidence(row, self.data)
                if self.lock_pair:
                    if settled:
                        metrics = {name: lab.fetch(port, 'prometheus') for name, port in self.ports.items()}
                        end = lock.counters(metrics, self.data)
                        row['lock_delta'] = {k: v - self.interrupted_lock_initial[k] for k, v in end.items()}
                    row['lock_path'] = lock.evidence(row, self.data)
        if self.layout_balanced:
            row['layout_path'] = layout.attempts(row, self.data['buckets'])
            if not row['interrupted']:
                layout.audit(self, row, row['audit'])
        if self.admission_pair:
            row['admission_path'] = admission.evidence(row, self.data)
        return row['delta']

    def observe_expedite(self, row, initial):
        delta = row['path_delta']
        if not expedite.drained(delta, self.reserve_held):
            def settled():
                nonlocal delta
                self.check_apps()
                _, end = self.diagnostics_snapshot()
                delta = {k: end[k] - v for k, v in initial.items()}
                return expedite.drained(delta, self.reserve_held)

            lab.until(settled, 5, 'Expedite work did not drain after checkout')
        row['expedite_path'] = expedite.evidence(row, delta, self.data['reserve_before_validation'], self.reserve_held)

    def measure_wallet(self, first, rate, seconds):
        count = rate * seconds
        self.phase(f'{self.scope} {rate}/s for {seconds}s')
        lab.until(self.ready, 35, 'No healthy consumers')
        env = self.wallet_environment()
        cmd = ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-wallet.cjs', self.scope,
               str(first), str(rate), str(seconds)]
        before = self.order_counters(self.ports['order'])
        sql = profile.statement_snapshot(self.sql)
        timers, initial = self.diagnostics_snapshot()
        if self.expedite_pair:
            held = [self.reserve_held]
            missed = 0
        sched = {name: profile.scheduler(proc.pid) for name, proc in self.apps.items()}
        cores = profile.cpu_snapshot(self.pids)
        cpu = lab.cpu_ticks()
        start = time.monotonic()
        points = []
        with subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE, env=env) as proc:
            try:
                while True:
                    try:
                        raw, _ = proc.communicate(timeout=1)
                        break
                    except subprocess.TimeoutExpired:
                        self.check_apps()
                        require(time.monotonic()-start < 480, 'Wallet driver timed out')
                        point = self.sample(first, count)
                        if point[0]:
                            points.append([round(time.monotonic()-start, 3), *point])
                        if self.expedite_pair:
                            try:
                                payload = lab.fetch(self.ports['coupon'], 'prometheus')
                                held.append(expedite.held(payload, self.data['reserve_before_validation']))
                            except OSError:
                                missed += 1
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        require(proc.returncode == 0, 'Wallet client stopped before complete cohort')
        client_finished = time.monotonic()
        end_cpu = lab.cpu_ticks()
        usage = profile.core_delta(cores, profile.cpu_snapshot(self.pids))
        require(usage.keys() == self.pids.keys(), 'Missing wallet process CPU data')
        schedule = {name: profile.schedule_delta(sched[name], profile.scheduler(proc.pid))
                    for name, proc in self.apps.items()}
        finished, after = self.diagnostics_snapshot()
        row = json.loads(raw)
        receipts = row.pop('receipts')
        unconfirmed = row.pop('unconfirmed')
        if self.expedite_pair:
            row.update(reserve_held_samples=[*held, self.reserve_held], missed_reserve_samples=missed)
        require((row['first'], row['rate'], row['seconds'], row['planned'], row['mode']) ==
                (first, rate, seconds, count, self.scope), 'Mismatched wallet cohort')
        require(row.get('layout_balanced', False) is self.layout_balanced, 'Unverified quote allocation')
        last = list(row['reports'].values())[-1]
        row.update(launched=last['launched'], paid=len(receipts), captured=len(receipts),
                   kind='wallet', scope=self.scope, audit_passed=False,
                   cpu_busy_pct=lab.busy_pct(cpu, end_cpu), ledger_samples=points,
                   cores=usage, scheduler=schedule, statements=profile.statement_delta(sql, profile.statement_snapshot(self.sql)),
                   timers={name: profile.timer_delta(values, finished[name]) for name, values in timers.items()})
        self.data['stages'].append(row)
        self.save()
        act = row['activity']
        self.expected_receipts[act] = receipts
        self.unconfirmed[act] = unconfirmed
        if self.scope == 'instant':
            row['path_delta'] = {k: after[k]-v for k, v in initial.items()}
            row['fetches'] = cloud_background.activity(row['path_delta'])
            check_instant(row)
            row['claim_pressure'] = pressure.evidence(row)
            if self.arm:
                verify_client_receipts(row)
            if self.paired_delivery:
                verify_delivery(row)
            if self.notification_pair:
                row['notification_path'] = notification_path(row, self.data['await_pending_signal'])
        if row['interrupted']:
            require(row['template_closed'] and len(receipts) + len(unconfirmed) <= count, 'Invalid capture subset')
            row['eligible'] = False
            row['interrupted_step'] = list(row['reports'])[-1]
            row['audit'] = self.accounting(row)
            self.finish_counters(row, before)
            if self.expedite_pair:
                self.interrupted_initial = initial
            if self.lock_pair:
                self.interrupted_lock_initial = initial
            self.save()
            return False
        require(len(receipts) == count and not unconfirmed, 'Incomplete payment receipts')
        verify_steps(row, self.scope)
        terminal = self.sample(first, count)
        points.append([round(time.monotonic()-start, 6), *terminal])
        row['debt'] = sample_summary(points)
        require(self.audit(row, receipts), 'Order or inventory totals do not reconcile')
        delta = self.finish_counters(row, before)
        require(delta['posted'] == count and not any(delta[k] for k in ('quarantined', 'invalid', 'failed', 'split')),
                'Invalid merchant ledger')
        require(self.sample(first, count) == [count]*3, 'Missing credit or use')
        row['audit_passed'] = True
        if self.arm:
            row['post_client_audit_ms'] = round((time.monotonic() - client_finished) * 1000, 3)
        row['windows'] = {}
        for name, r in row['reports'].items():
            r.update(audit_passed=True, status='completed')
            steady = json.loads(lab.execute(['node', 'perf/chain/cloud-component.cjs', 'evaluate'], data=json.dumps(r)))
            row['windows'][name] = dict(eligible=steady['eligible'], net_backlog=steady['net_backlog'],
                                        reasons=steady['reasons'], completion_tps=steady['paid_tps'],
                                        http_qps=steady['http_qps'], effective_inflight=steady['effective_inflight'])
            if self.arm:
                timeline = r['per_second']
                row['windows'][name]['drain_ms'] = round((timeline['total_seconds'] - timeline['window_seconds']) * 1000, 3)
                require(not steady['eligible'] or steady['effective_inflight'] is not None, 'Missing buyer occupancy')
        row['eligible'] = (all(w['eligible'] for w in row['windows'].values())
                           and row['debt']['pending_end'] <= max(1, count * 0.05))
        if self.scope == 'instant':
            row['eligible'] = (row['eligible'] and row['measured_reuse']
                               and row['debt']['pending_post_peak'] <= max(1, count * 0.05)
                               and row['debt']['pending_use_peak'] <= max(1, count * 0.05))
        if self.expedite_pair:
            self.observe_expedite(row, initial)
        self.save()
        return row['eligible']

    def fixed_window(self, rate, seconds, repeat=False):
        stages = self.data['stages']
        index = len(stages)
        if self.data.get('arm'):
            plan = wallet_schedule(self.scope, True)
            index = len(plan) + sum('repeat_of' in r for r in stages) if repeat else plan.index((rate, seconds))
        first = 570000000 + index * 100000
        return self.measure_wallet(first, rate, seconds)

    def recheck(self, row):
        for attempt in (1, 2):
            label = f"repeat-{row['first']}-{attempt}"
            self.settle(label)
            if not cloud_paths.empty_sample(self.delivery_sample()[1]):
                return False
            confirmed = self.fixed_window(row['rate'], row['seconds'], repeat=True)
            current = self.data['stages'][-1]
            current['repeat_of'] = row['first']
            current['repeat_number'] = attempt
            self.save()
            if not confirmed:
                return False
        return True

    def run(self):
        lab.check_host()
        scope, arms = wallet_plan(os.environ['SUITE'])
        require(not lab.SECOND_STACK and os.getenv('MODE') == 'component-wallet'
                and self.scope == scope and self.arm in arms
                and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Hosted wallet test required')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        if 'first_arm' in self.data:
            cloud_orders.wait_for_reuse(lab.LAB_PORTS, ephemeral)
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        if 'first_arm' in self.data:
            require(self.data['durability'] == self.data['first_arm']['durability'], 'Mismatched wallet durability')
        self.launch()
        self.data['drift_rechecks'] = []
        for i, (rate, seconds) in enumerate(wallet_schedule(self.scope, self.arm is not None)):
            eligible = self.fixed_window(rate, seconds)
            current = self.data['stages'][-1]
            if not eligible and single_buyer_drift(current) and len(self.data['drift_rechecks']) < 2:
                self.data['drift_rechecks'].append(current['first'])
                eligible = self.recheck(current)
            if not eligible and (seconds > 1 or current['interrupted']):
                self.data['stop_rate'] = rate
                break
            if self.scope == 'instant' and rate <= 5:
                self.settle('checkout-primer-' + str(i))
        self.phase('verify closed inventory and coupon settlement')
        for row in self.data['stages']:
            lab.until(lambda: self.closed(row), 420, 'Wallet expiry did not reconcile')
            if self.measure_binding and row['interrupted']:
                self.finish_counters(row, self.interrupted_bind_initial, settled=True)
            if self.layout_balanced:
                layout.audit(self, row, row['final_counts'])
            if self.admission_pair:
                admission.audit(self, row)
            row['expiry_confirmed'] = True
            self.save()
        cloud_expiry.observe_returns(self)
        if self.measure_binding:
            for row in self.data['stages']:
                bind.settlement(row)
                if self.lock_pair:
                    lock.settlement(row)
        if self.expedite_pair:
            for row in self.data['stages']:
                if row['interrupted']:
                    self.observe_expedite(row, self.interrupted_initial)
                    row['expedite_path']['partial_debt'] = sample_summary(row['ledger_samples'])
                expedite.settlement(row)
        require(all(not any(row['delta'][k] for k in ('invalid', 'failed', 'split', 'quarantined'))
                    for row in self.data['stages']), 'Abnormal posting counters')
        self.data['highest_clean_input'] = max((r['rate'] for r in self.data['stages'] if r['eligible']
                                                and (self.scope != 'instant' or r['rate'] >= 5)), default=0)
        if self.scope == 'instant':
            eligible = [r for r in self.data['stages'] if r['eligible'] and r['measured_reuse']]
            short = {r['rate'] for r in eligible if r['seconds'] == 30}
            long = {r['rate'] for r in eligible if r['seconds'] == 60}
            failed = {r['rate'] for r in self.data['stages'] if not r['eligible'] and r['seconds'] >= 30}
            self.data['highest_repeated_input'] = max((short & long) - failed, default=None)
        if self.arm:
            summarize_pair(self.data)
        require(self.data['highest_clean_input'], 'No stable wallet sample')
        self.data['passed'] = True
        self.phase('finished')


def main():
    scope, arms = wallet_plan(os.environ['SUITE'])
    previous = None
    for arm in arms:
        with ExitStack() as stack:
            runner = Wallet(stack, scope, arm, previous)
            try:
                runner.run()
            except Exception:
                runner.data['passed'] = False
                runner.diagnostics()
                runner.save()
                raise
            previous = runner.data


if __name__ == '__main__':
    main()
