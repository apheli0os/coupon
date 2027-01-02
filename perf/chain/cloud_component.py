import json
import os
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_background as background
import cloud_checkout as lab
import cloud_merchant_drain as merchant
import cloud_profile as profile
from cloud_capture_trace import verify_http_trace
from cloud_paths import CAPTURE_QUEUE_EXITS, capture_counters
from cloud_checkout import require

DRIVER = 'perf/chain/cloud-component.cjs'
PLAN = ((1, 1), (20, 5), (80, 20), (160, 20), (320, 20), (640, 20), (1000, 20), (2000, 20), (4000, 20))
POLL_ARMS = {'component-pay-poll': ('default', 'long'), 'component-pay-poll-reverse': ('long', 'default')}
WORKER_ARMS = {'component-pay-workers': (1, 2), 'component-pay-workers-reverse': (2, 1)}
WIDTH_ARMS = {'component-pay-width': (16, 32), 'component-pay-width-reverse': (32, 16)}
SUBMIT_ARMS = {'component-pay-submit': ('redis', 'local'), 'component-pay-submit-reverse': ('local', 'redis')}
ASSIST_ARMS = {'component-pay-assist': (1, 2), 'component-pay-assist-reverse': (2, 1)}
MERCHANT_ARMS = {'component-pay-merchant': (16, 32), 'component-pay-merchant-reverse': (32, 16)}
ASSIST_TRIALS = ASSIST_ARMS.keys() | MERCHANT_ARMS.keys()
CAPTURE_TRIALS = WORKER_ARMS.keys() | WIDTH_ARMS.keys() | SUBMIT_ARMS.keys() | ASSIST_TRIALS
WORKER_PLAN = (*PLAN[:-2], (1500, 20), (2000, 20))


def payment_plan(suite):
    return WORKER_PLAN if suite in CAPTURE_TRIALS else PLAN


def payment_arm(suite, second):
    require(suite == 'component-pay' or suite in POLL_ARMS or suite in CAPTURE_TRIALS, 'Unknown direct payment experiment')
    arm = POLL_ARMS[suite][second] if suite in POLL_ARMS else None
    if suite in CAPTURE_TRIALS:
        arm = 'long'
    workers = 2 if suite in MERCHANT_ARMS else ASSIST_ARMS.get(suite, WORKER_ARMS.get(suite, (1, 1)))[second]
    return dict(experiment=suite, second_stack=second, order_port=lab.listener_ports(second)[0]['order'],
                batched=arm is not None or second, fetch_arm=arm,
                submit_scope=SUBMIT_ARMS.get(suite, (None, None))[second],
                capture_workers=workers, capture_assist=suite in ASSIST_TRIALS and workers == 2,
                batch_limit=MERCHANT_ARMS.get(suite, (16, 16))[second],
                capture_queue_limit=64, capture_wait_ms=120,
                capture_batch_limit=WIDTH_ARMS.get(suite, (16, 16))[second],
                fetch_options=background.settings(arm == 'long') if arm else [])


def submit_evidence(row, scope):
    require(scope in ('redis', 'local'), 'Invalid payment submit scope')
    delta = row['delta']
    entered = delta['submit_' + scope]
    require(type(entered) is int and delta['submit_' + ('redis' if scope == 'local' else 'local')] == 0
            and row['posted'] <= entered <= row['launched'], 'Mixed or missing payment guard evidence')
    stages = {k: row['timers'].get('mall_checkout_phase:' + k) for k in (*profile.PAY_PHASES, 'pay_total')}
    if row['captured'] == row['planned']:
        require(all(t and t['count'] == row['captured'] for t in stages.values())
                and abs(sum(stages[k]['total_ms'] for k in profile.PAY_PHASES) - stages['pay_total']['total_ms'])
                <= profile.PHASE_CLOSURE_TOLERANCE_MS, 'Incomplete payment stage attribution')
    return dict(scope=scope, entered=entered, stages=stages)


def assist_evidence(row, enabled):
    started = row['delta']['assist_starts']
    issued = row['capture_evidence']['queued']
    require(type(started) is int and 0 <= started <= issued and (enabled or not started),
            'Unexpected assisted batches')
    return dict(enabled=enabled, starts=started)


def merchant_evidence(row, limit):
    delta = row['delta']
    batches, orders = delta['bulk_batches'], delta['bulk_orders']
    large, wide = delta['merchant_large_batches'], delta['merchant_large_rows']
    require(limit in (16, 32) and all(type(x) is int for x in (batches, orders, large, wide))
            and 0 <= large <= batches and 17 * large <= wide <= limit * large
            and 2 * (batches - large) <= orders - wide <= 16 * (batches - large)
            and 0 <= orders <= row['posted'], 'Invalid committed merchant batch evidence')
    return dict(limit=limit, batches=batches, orders=orders, large_batches=large, large_rows=wide)


def verify_arm(data, suite, second):
    require(all(data.get(k) == v for k, v in payment_arm(suite, second).items())
            and data['workload'] == 'component-pay' and data['local_session_state'] is True
            and data['workers'] == 2 and data['partitions'] == 8
            and data['guarded_capture_percent'] == 100
            and data['inflight_limit'] == 512, 'Unexpected payment configuration')
    rows = data['stages']
    plan = payment_plan(suite)
    require(3 <= len(rows) <= len(plan) and rows[0].get('replay_checked') is True
            and all(r['audit_passed'] and (r['first'], r['rate'], r['seconds'], r['planned'])
                    == (871000000 + i * 100000, rate, s, rate * s)
                    for i, (r, (rate, s)) in enumerate(zip(rows, plan)))
            and (len(rows) == len(plan) or data.get('stop_rate') == rows[-1]['rate']), 'Incomplete payment audit')
    if suite in CAPTURE_TRIALS:
        workers = data['capture_workers']
        width = data['capture_batch_limit'] if suite in WIDTH_ARMS else None
        for row in rows:
            if suite in MERCHANT_ARMS:
                require(row['poll_evidence'].get('posting') == merchant_evidence(row, data['batch_limit']),
                        'Unverified merchant posting width')
            if suite in ASSIST_TRIALS:
                require(row['poll_evidence'].get('assist') == assist_evidence(row, data['capture_assist']),
                        'Unverified batch assistance')
            if suite in SUBMIT_ARMS:
                require(row['poll_evidence'].get('submit') == submit_evidence(row, data['submit_scope']),
                        'Unverified submit scope')
            require(data.get('observed_capture_workers') == row.get('observed_capture_workers') == workers
                    and data.get('observed_capture_batch_limit') == row.get('observed_capture_batch_limit') == width
                    and row.get('capture_evidence') == capture_evidence(row, workers, width)
                    and row.get('poll_evidence', {}).get('capture') == row['capture_evidence']
                    and row['stop_reasons'] == stop_reasons(row, workers_trial=True),
                    'Unverified capture trial evidence')
        cutoff = rows[-1]['stop_reasons']
        require(not any(r['stop_reasons'] for r in rows[:-1]) and (cutoff or len(rows) == len(plan))
                and data.get('stop_rate') == (rows[-1]['rate'] if cutoff else None)
                and data.get('stop_reasons', []) == cutoff,
                'Invalid capture trial cutoff')
    if data['fetch_arm']:
        empty = {key: [0] * 8 for key in background.TOPICS}
        require(data.get('initial_offsets') == data.get('final_offsets') == empty
                and data.get('order_assignments') == {key: [1] * 8 for key in background.GROUPS}
                and data.get('merchant_assignment') == [4, 4]
                and all(data['idle_consumers']['activity'][key]['fetch'] > 0 for key in background.GROUPS)
                and all(r.get('poll_evidence') for r in rows), 'Unverified idle order consumers')


def verify_reference(base, current):
    require(base.get('phase') == 'finished' and base.get('passed') is True and 'reference' not in base
            and all(base.get(k) == current[k] for k in ('revision', 'run_id', 'run_attempt', 'cpu_set', 'cpus',
                    'machine', 'scope', 'services', 'mode', 'await_posting', 'merge_merchant_poll')),
            'Invalid payment reference')
    verify_arm(base, current['experiment'], False)
    require(all(r['settled_on_time'] for r in base['stages']), 'Unsettled payment reference')


def comparison_key(data):
    if data['experiment'] in MERCHANT_ARMS:
        return 'merchant-' + str(data['batch_limit'])
    if data['experiment'] in ASSIST_ARMS:
        return 'assist' if data['capture_assist'] else 'single'
    if data['experiment'] in SUBMIT_ARMS:
        return data['submit_scope']
    if data['experiment'] in WIDTH_ARMS:
        return 'width-' + str(data['capture_batch_limit'])
    if data['experiment'] in WORKER_ARMS:
        return 'workers-' + str(data['capture_workers'])
    return data['fetch_arm']


def order_fetches(payload):
    require(lab.assignments(payload, merchant.GROUP) == [4, 4], 'Unexpected merchant partitions')
    return background.counters(payload)


def fetch_activity(before, after, seconds):
    require(before.keys() == after.keys() and seconds > 0, 'Changed order consumer membership')
    activity = background.activity({k: after[k] - v for k, v in before.items()})
    require(seconds < 4 or all(v['fetch'] > 0 for v in activity.values()), 'Missing order fetch activity')
    for group in activity.values():
        group['per_second'] = round(group['fetch'] / seconds, 3)
    return activity


def verify_totals(row, totals, matched):
    planned = row['planned']
    require(row['launched'] <= planned and row['captured'] <= row['launched']
            and row['captured'] + sum(row['failures'].values()) == row['launched'],
            'Invalid request counts')
    orders, charges, posts, untouched = totals
    require(orders == planned and row['captured'] <= charges <= row['launched']
            and charges == posts == matched and untouched + charges == planned,
            'Unreconciled order, charge or posting')
    return charges - row['captured']


def posting_pressure(samples, count):
    previous = (0, 0, 0)
    gaps = []
    for at, charges, posted in samples:
        require(at > previous[0] and previous[1] <= charges <= count and previous[2] <= posted <= charges,
                'Invalid merchant progress')
        gaps.append(charges - posted)
        previous = (at, charges, posted)
    peak = max(gaps, default=0)
    if len(samples) < 5:
        return dict(peak=peak, measured=False, overloaded=None)
    step = len(samples) // 4
    start, end = sum(gaps[:step]) / step, sum(gaps[-step:]) / step
    slope = (end - start) / (samples[-1][0] - samples[0][0])
    over = peak > max(1, count * 0.05) or (end > start and all(
        b > a for a, b in zip(gaps[-4:-1], gaps[-3:])))
    return dict(peak=peak, measured=True, start_mean=start, end_mean=end, overloaded=over,
                net_growth_per_sample_span=round(slope, 3))


def capture_evidence(row, workers, batch_limit=None):
    delta = row['delta']
    exits = {reason: delta['capture_queue_' + reason] for reason in CAPTURE_QUEUE_EXITS}
    batches, batched = delta['capture_batches'], delta['capture_batched']
    singles, failures = delta['capture_singles'], delta['capture_failures']
    fallback, bypass, queued = delta['capture_fallback'], delta['capture_bypass'], delta['capture_queued']
    require(all(type(v) is int and v >= 0 for v in (*exits.values(), batches, batched, singles, failures,
                                                     fallback, bypass, queued))
            and sum(exits.values()) == bypass and queued <= row['launched']
            and 2 * batches <= batched <= (batch_limit or 16) * batches and failures != 1 and fallback != 1,
            'Unattributed capture queue exits or batches')
    if workers:
        require(batched + failures + singles + exits['interrupted'] <= queued
                and batched + failures + fallback + bypass <= queued
                and (row['captured'] != row['planned'] or queued == row['planned']),
                'Inconsistent capture queue counts')
    else:
        require(not any((queued, batched, failures, fallback, bypass)), 'Disabled capture used the queue')
    require(singles + batched == delta['guarded_committed'] == row['posted']
            and row['posted'] == row['captured'] + row['unknown_confirmed'] <= row['launched'],
            'Unattributed charge')
    if 'timers' in row:
        require(row['timers'].get('mall_order_payment_capture_queue', {}).get('count', 0) == queued,
                'Missing capture queue timing')
    warnings = ['capture_queue_' + key for key, count in exits.items() if count]
    if failures:
        warnings.append('capture_failures')
    result = dict(workers=workers, batches=batches, batched=batched, singles=singles, fallback=fallback,
                  bypass=bypass, queue_exits=exits, queued=queued, failures=failures, warnings=warnings,
                  bypass_ratio=round(bypass / queued, 6) if queued else None, path_exercised=batched > 0)
    if batch_limit is not None:
        large, rows = delta.get('capture_large_batches'), delta.get('capture_large_rows')
        require(workers == 1 and batch_limit in (16, 32) and type(large) is int and type(rows) is int
                and 0 <= large <= batches and 17 * large <= rows <= batch_limit * large
                and 2 * (batches - large) <= batched - rows <= 16 * (batches - large),
                'Invalid large capture attribution')
        result.update(batch_limit=batch_limit, large_batches=large, large_rows=rows, path_exercised=large > 0)
    return result


def stop_reasons(row, workers_trial=False):
    reasons = []
    if row['captured'] != row['planned']:
        reasons.append(row.get('stop_at', {}).get('reason', 'incomplete_capture'))
    if not row['settled_on_time']:
        reasons.append('merchant_settlement_deadline')
    if row['seconds'] >= 16:
        if not row['steady']['eligible']:
            reasons.extend(row['steady']['reasons'] or ['ineligible_window'])
        if row['debt']['overloaded'] is not False:
            reasons.append('merchant_backlog' if row['debt']['overloaded'] else 'insufficient_ledger_samples')
    if workers_trial:
        capture = row['capture_evidence']
        if capture['queue_exits']['interrupted']:
            reasons.append('capture_queue_interrupted')
        if capture['failures']:
            reasons.append('capture_failures')
        if capture['bypass'] * 20 > capture['queued']:
            reasons.append('capture_bypass_over_5pct')
    return reasons


def poll_evidence(row, merchant_limit=None):
    delta, timers, steady = row['delta'], row['timers'], row['steady']
    calls, records = delta['poll_calls'], delta['poll_records']
    require(0 <= delta['poll_merged'] <= calls <= records and (calls > 0) == (records > 0)
            and records >= row['posted'], 'Invalid merchant poll measurements')
    commits = {phase: timers.get(f'mall_order_db_payment_commit:{phase}:ok') for phase in
               ('capture', 'capture_batch', 'apply')}
    if merchant_limit is None:
        minimum = (row['posted'] + 15) // 16
    else:
        evidence = merchant_evidence(row, merchant_limit)
        minimum = evidence['batches'] + row['posted'] - evidence['orders']
        listener = timers.get('mall_order_payment_merchant_transaction', {}).get('count', 0)
        require(listener >= minimum, 'Missing merchant transaction observations')
        minimum = listener
    for phase, count in (('capture', delta['capture_singles']), ('capture_batch', delta['capture_batches']),
                         ('apply', minimum)):
        observed = commits[phase]
        require(count >= 0 and (count == 0 or observed and observed['count'] >= count), 'Missing payment commit evidence')
    mysql = [v['count'] for k, v in row['statements'].items() if ':COMMIT:' in k]
    return dict(rate=row['rate'], capture_eligible=steady['eligible'], clean=steady['eligible'] and not row['stop_reasons'],
                middle_seconds=steady['steady_seconds'], middle_paid_tps=steady['paid_tps'], middle_http_qps=steady['http_qps'],
                effective_inflight=steady['effective_inflight'], cohort_capture_ms=row['capture_ms'],
                planned=row['planned'], launched=row['launched'], client_to_cutoff=row['client_to_cutoff'],
                captured=row['captured'], unknown_confirmed=row['unknown_confirmed'], commits=commits,
                mysql_commits=sum(mysql) if mysql else None,
                queue_ms=timers.get('mall_order_payment_capture_queue', {}).get('mean_ms'),
                capture=row['capture_evidence'], cutoff=row.get('stop_at'),
                order_fetches=row['fetches'], consumer_seconds=row['consumer_seconds'],
                cores=row['cores'], cpu_busy_pct=row['cpu_busy_pct'],
                merchant=dict(polls=calls, records=records, merged=delta['poll_merged'], posted=row['posted'],
                              debt=row['debt'], settle_observed_ms=row['settle_observed_ms']),
                stop_reasons=row['stop_reasons'])


class DirectPayment(merchant.MerchantDrain):
    def service_options(self, service, name, port):
        expected = payment_arm(self.data['experiment'], self.data['second_stack'])
        require(all(self.data.get(k) == v for k, v in expected.items()), 'Unexpected payment service settings')
        flags = super().service_options(service, name, port)
        if self.data['experiment'] in ASSIST_TRIALS:
            flags.append('--mall.order.payment.capture-assist=' + str(self.data['capture_assist']).lower())
        if self.data['experiment'] in SUBMIT_ARMS:
            flags.extend(['--mall.order.checkout-observation.enabled=true',
                          '--mall.submit.local-inflight=' + str(self.data['submit_scope'] == 'local').lower()])
        if self.data['experiment'] in WIDTH_ARMS:
            flags.append('--mall.order.payment.guarded-batch-limit=' + str(self.data['capture_batch_limit']))
        enabled = str(self.data['batched']).lower()
        return flags + ['--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true',
                        '--mall.order.payment.capture-batches=' + enabled,
                        '--mall.order.payment.guarded-batches=' + enabled,
                        '--mall.order.payment.capture-workers=' + str(self.data['capture_workers']),
                        *self.data['fetch_options']]

    def observe_idle(self, port):
        self.phase('idle order consumers')

        def assigned():
            payload = lab.fetch(port, 'prometheus')
            observed = {key: lab.assignments(payload, group) for key, group in background.GROUPS.items()}
            self.data['order_assignments'] = observed
            self.data['merchant_assignment'] = lab.assignments(payload, merchant.GROUP)
            return all(v == [1] * 8 for v in observed.values()) and self.data['merchant_assignment'] == [4, 4]

        lab.until(assigned, 50, 'Missing order consumer assignments')
        before = order_fetches(lab.fetch(port, 'prometheus'))
        start = time.monotonic()
        time.sleep(4)
        self.check_apps()
        after = order_fetches(lab.fetch(port, 'prometheus'))
        self.data['idle_consumers'] = background.idle(before, after, time.monotonic() - start)
        self.data['initial_offsets'] = background.observe_offsets(self.name)
        self.save()

    def order_counters(self, port):
        payload = lab.fetch(port, 'prometheus')
        width = self.data['capture_batch_limit'] if self.data['experiment'] in WIDTH_ARMS else None
        counters = super().order_counters(port) | capture_counters(
            payload, self.data['batched'], workers=self.data['capture_workers'], observe_queue=True, batch_limit=width)
        if width is not None:
            self.data['observed_capture_batch_limit'] = int(lab.value(payload, 'mall_order_payment_capture_guarded_batch_limit'))
        self.data['observed_capture_workers'] = int(lab.value(payload, 'mall_order_payment_capture_workers'))
        if self.data['experiment'] in MERCHANT_ARMS:
            for key in ('batches', 'rows'):
                reading = lab.value(payload, 'mall_order_payment_merchant_large_' + key + '_total')
                require(reading is not None and reading >= 0 and reading.is_integer(), 'Missing merchant width counter')
                counters['merchant_large_' + key] = int(reading)
        if self.data['experiment'] in ASSIST_TRIALS:
            starts = lab.value(payload, 'mall_order_payment_capture_assist_starts_total')
            require(lab.value(payload, 'mall_order_payment_capture_assist_enabled') == int(self.data['capture_assist'])
                    and lab.value(payload, 'mall_order_payment_capture_guarded_batch_limit') == 16
                    and starts is not None and starts >= 0 and starts.is_integer(), 'Unexpected payment assist configuration')
            counters['assist_starts'] = int(starts)
        if self.data['experiment'] in SUBMIT_ARMS:
            for scope in ('redis', 'local'):
                reading = lab.value(payload, 'mall_submit_inflight_admitted_total', f'scope="{scope}"')
                require(reading is not None and reading >= 0 and reading.is_integer(), 'Missing payment submit counter')
                counters['submit_' + scope] = int(reading)
        for outcome in ('acknowledged', 'deferred', 'failed'):
            value = lab.value(payload, 'mall_order_payment_dispatch_total', f'result="{outcome}"')
            require(value is not None and value >= 0 and value.is_integer(), 'Missing dispatch evidence')
            counters['dispatch_' + outcome] = int(value)
        return counters

    def seed(self, first, count):
        for start in range(first, first + count, 500):
            rows = ','.join(f"('{uid}',{uid},1.00,1.00,1.00,0,NOW())"
                            for uid in range(start, min(start + 500, first + count)))
            self.sql(f"""
                INSERT INTO mall_order.seckill_order(order_id,user_id,seckill_price,total_amount,pay_amount,status,create_time)
                VALUES {rows}
            """)
        require(self.totals(first, count) == [count, 0, 0, count], 'Invalid opening orders')

    def totals(self, first, count):
        scope = f'user_id BETWEEN {first} AND {first + count - 1}'
        return list(map(int, self.sql(f"""
            SELECT COUNT(*),
              (SELECT COUNT(*) FROM mall_order.local_channel_charge WHERE {scope}),
              (SELECT COUNT(*) FROM mall_order.order_payment_ledger WHERE {scope}),
              SUM(status=0 AND pay_time IS NULL AND coupon_id IS NULL AND pay_amount=1)
            FROM mall_order.seckill_order WHERE {scope}
        """).split()))

    def stage(self, first, rate, seconds):
        count = rate * seconds
        self.phase(f'No coupon, direct capture {rate}/s for {seconds}s')
        self.seed(first, count)
        env = self.driver_environment() | dict(CHECKOUT_ROUTE='direct', CHECKOUT_SCALE='true',
                                                MODE='component-pay', RUNNER_OS='Linux', RUNNER_ENVIRONMENT='github-hosted')
        capture_trial = self.data['experiment'] in CAPTURE_TRIALS
        if capture_trial:
            env['CHECKOUT_CAPTURE_WORKERS'] = str(self.data['capture_workers'])
        cmd = ['taskset', '-c', self.client, 'node', DRIVER, str(first), str(rate), str(seconds)]
        port = self.ports['order']
        initial = self.order_counters(port)
        sql = profile.statement_snapshot(self.sql)
        if self.data['fetch_arm']:
            payload = lab.fetch(port, 'prometheus')
            fetch_start = time.monotonic()
            fetches = order_fetches(payload)
            timers = profile.timer_snapshot(payload)
            cores = profile.cpu_snapshot(self.pids)
        cpu = lab.cpu_ticks()
        start = time.monotonic()
        samples = []
        query = f"""SELECT (SELECT COUNT(*) FROM mall_order.local_channel_charge WHERE user_id BETWEEN {first} AND {first+count-1}),
                           COUNT(*) FROM mall_order.order_payment_ledger WHERE user_id BETWEEN {first} AND {first+count-1}"""
        with subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, text=True) as proc:
            try:
                while True:
                    try:
                        output, _ = proc.communicate(timeout=1)
                        break
                    except subprocess.TimeoutExpired:
                        self.check_apps()
                        elapsed = time.monotonic() - start
                        require(elapsed < seconds + 20, 'Client stalled')
                        samples.append([round(elapsed, 3), *map(int, self.sql(query).split())])
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        end = time.monotonic()
        require(proc.returncode == 0, 'Capture client failed')
        row = json.loads(output)
        require((row['first'], row['rate'], row['seconds'], row['planned']) == (first, rate, seconds, count),
                'Unexpected direct cohort')
        row.update(audit_passed=False, cpu_busy_pct=lab.busy_pct(cpu, lab.cpu_ticks()), ledger_samples=samples)
        self.data['stages'].append(row)
        if self.data['fetch_arm']:
            row['cores'] = profile.core_delta(cores, profile.cpu_snapshot(self.pids))
            payload = lab.fetch(port, 'prometheus')
            row['consumer_seconds'] = round(time.monotonic() - fetch_start, 3)
            row['fetches'] = fetch_activity(fetches, order_fetches(payload), row['consumer_seconds'])
        self.save()
        row['debt'] = posting_pressure(samples, count)
        row['recovery'] = []
        while True:
            self.check_apps()
            totals = self.totals(first, count)
            matched = self.check(first, count, True)
            elapsed = time.monotonic() - end
            if totals[1] == totals[2] == matched and matched >= row['captured']:
                break
            if not row['recovery'] or elapsed >= row['recovery'][-1]['seconds'] + 4:
                pending = self.sql(f"""
                    SELECT COUNT(*),COALESCE(SUM(next_attempt <= NOW(6)),0),
                    COALESCE(MAX(TIMESTAMPDIFF(MICROSECOND,captured_at,NOW(6)) DIV 1000),0)
                    FROM mall_order.local_channel_charge WHERE user_id BETWEEN {first} AND {first+count-1}
                    AND next_attempt IS NOT NULL
                """)
                waiting, due, oldest = map(int, pending.split())
                values = self.order_counters(port)
                dispatch = {k: values[k]-initial[k] for k in initial if k.startswith('dispatch_') or
                            k in ('poll_records', 'posted', 'failed', 'quarantined')}
                row['recovery'].append(dict(seconds=round(elapsed, 3), counts=totals, matched=matched,
                                            waiting=waiting, due=due, oldest_ms=oldest, progress=dispatch))
                self.save()
            require(elapsed < 180, 'Unresolved payment during extended observation')
            time.sleep(0.5 if elapsed < 5 else 1)
        row['settle_observed_ms'] = round(elapsed * 1000, 2)
        row['settled_on_time'] = elapsed <= 60
        totals = self.totals(first, count)
        row['posted'] = totals[2]
        row['unknown_confirmed'] = verify_totals(row, totals, self.check(first, count, True))
        lab.until(lambda: self.order_counters(port)['posted'] - initial['posted'] >= totals[2],
                  8, 'Missing posting observations')
        counters = self.order_counters(port)
        delta = row['delta'] = {k: counters[k] - v for k, v in initial.items()}
        require(delta['posted'] == totals[2] and not any(delta[k] for k in ('invalid', 'quarantined', 'failed', 'split')),
                'Abnormal posting counters')
        row['statements'] = profile.statement_delta(sql, profile.statement_snapshot(self.sql))
        if self.data['fetch_arm']:
            row['timers'] = profile.timer_delta(timers, profile.timer_snapshot(lab.fetch(port, 'prometheus')))
            totals_seen = row['per_second']['totals']
            require(totals_seen['total_calls'] == totals_seen['total_arrivals'] == row['launched']
                    and totals_seen['total_paid'] == row['completed'] == row['captured']
                    and totals_seen['total_failures'] == sum(row['failures'].values()) and not totals_seen['final_inflight'],
                    'Invalid payment timeline')
        row['observed_capture_workers'] = self.data['observed_capture_workers']
        if self.data['experiment'] in WIDTH_ARMS:
            row['observed_capture_batch_limit'] = self.data['observed_capture_batch_limit']
        row['capture_evidence'] = capture_evidence(row, row['observed_capture_workers'], row.get('observed_capture_batch_limit'))
        row['audit_passed'] = True
        row['status'] = 'completed' if row['captured'] == count and row['settled_on_time'] else 'incomplete'
        row['steady'] = json.loads(lab.execute(['node', DRIVER, 'evaluate'], data=json.dumps(row)))
        row['stop_reasons'] = stop_reasons(row, capture_trial)
        if self.data['fetch_arm']:
            merchant_limit = self.data['batch_limit'] if self.data['experiment'] in MERCHANT_ARMS else None
            row['poll_evidence'] = poll_evidence(row, merchant_limit)
            if self.data['experiment'] in MERCHANT_ARMS:
                row['poll_evidence']['posting'] = merchant_evidence(row, self.data['batch_limit'])
            if self.data['experiment'] in ASSIST_TRIALS:
                row['poll_evidence']['assist'] = assist_evidence(row, self.data['capture_assist'])
            if self.data['experiment'] in SUBMIT_ARMS:
                row['poll_evidence']['submit'] = submit_evidence(row, self.data['submit_scope'])
        verify_http_trace(row)
        if first == 871000000 and row['status'] == 'completed':
            replay = json.loads(lab.execute(cmd, env=env))
            require(replay['captured'] == 1 and self.totals(first, count) == totals and self.check(first, count, True) == 1,
                    'Duplicate payment changed a settled order')
            row['replay_checked'] = True
        self.save()
        print('capture', rate, row['captured'], row['steady']['paid_tps'], row['stop_reasons'], flush=True)
        return not row['stop_reasons']

    def run(self):
        lab.check_host()
        suite = os.getenv('SUITE')
        require(os.getenv('MODE') == 'component-pay' and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
                and os.getenv('CHECKOUT_SECOND_STACK') == str(lab.SECOND_STACK).lower()
                and os.getenv('GITHUB_RUN_ID') and os.getenv('GITHUB_RUN_ATTEMPT'), 'Explicit direct capture only')
        self.data.update(payment_arm(suite, lab.SECOND_STACK))
        port = self.ports['order']
        require(port == self.data['order_port'], 'Unexpected direct payment port')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.data.update(workload='component-pay', scope='seeded-unbound-capture', services=['order'],
                         front_end='CAPTURED', gateway=False, order_polling=False,
                         local_session_state=True, run_id=os.environ['GITHUB_RUN_ID'],
                         run_attempt=os.environ['GITHUB_RUN_ATTEMPT'])
        if lab.SECOND_STACK:
            baseline = json.loads(lab.OUTPUT.read_text(encoding='utf8'))
            verify_reference(baseline, self.data)
            self.data['reference'] = baseline
        self.dependencies()
        if lab.SECOND_STACK:
            require(self.data['durability'] == baseline['durability'], 'Mismatched durability')
        self.app_environment = self.application_environment()
        self.start_service('order', 'order', port, [])
        for key in ('gateway', 'coupon', 'seckill'):
            lab.check_loopback(lab.PORTS[key])
        lab.until(lambda: lab.assignments(lab.fetch(port, 'prometheus'), merchant.GROUP) == [4, 4],
                  50, 'Missing merchant consumer assignments')
        require(lab.value(lab.fetch(port, 'prometheus'), 'mall_order_payment_merchant_batch_limit') == self.data['batch_limit'],
                'Unexpected batch limit')
        if self.data['fetch_arm']:
            self.observe_idle(port)
        for i, (rate, seconds) in enumerate(payment_plan(suite)):
            if not self.stage(871000000 + i * 100000, rate, seconds):
                self.data['stop_rate'] = rate
                self.data['stop_reasons'] = self.data['stages'][-1]['stop_reasons']
                break
        rows = self.data['stages']
        for row in rows:
            require(self.check(row['first'], row['planned'], True) == row['posted']
                    and self.totals(row['first'], row['planned'])[1:3] == [row['posted']] * 2,
                    'Final payment recheck failed')
        if self.data['fetch_arm']:
            self.data['final_offsets'] = background.observe_offsets(self.name)
        verify_arm(self.data, suite, lab.SECOND_STACK)
        self.data['highest_capture_input'] = max((r['rate'] for r in rows if r['steady']['eligible']), default=0)
        self.data['highest_clean_input'] = max((r['rate'] for r in rows if r['steady']['eligible']
                                                and r['debt']['overloaded'] is False and not r['stop_reasons']), default=0)
        if self.data['fetch_arm'] and lab.SECOND_STACK:
            self.data['comparison'] = {comparison_key(arm): [r['poll_evidence'] for r in arm['stages'] if r['seconds'] >= 16]
                                       for arm in (baseline, self.data)}
            print(json.dumps(self.data['comparison']), flush=True)
        self.data['passed'] = all(row['settled_on_time'] for row in rows)
        self.phase('finished')
        require(self.data['passed'], 'Payment settled outside the original 60 second budget')


if __name__ == '__main__':
    with ExitStack() as stack:
        runner = DirectPayment(stack)
        try:
            runner.run()
        except Exception:
            runner.diagnostics()
            raise
