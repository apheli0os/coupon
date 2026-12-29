import json
import os
import secrets
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_background
import cloud_checkout as lab
import cloud_green
import cloud_paths
import cloud_profile as profile
import cloud_expiry
from cloud_checkout import require

PLANS = {'instant': ('checkout',), 'stages': ('prepare_coupon', 'prepare_order', 'quote', 'bind', 'capture'),
         'existing': ('prepare_coupon', 'checkout')}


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


def wallet_schedule(scope):
    if scope != 'instant':
        return ((1, 1), (5, 20), (10, 20), (20, 20), (40, 20), (80, 20), (160, 20))
    return [(1, 1), (1, 20), (3, 20), (5, 20)] + [(rate, seconds) for rate in (10, 20, 40, 80, 120, 160, 200, 320, 500, 1000)
                                for seconds in (30, 60)]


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
    def __init__(self, stack, scope):
        super().__init__(stack)
        require(scope in PLANS, 'Invalid wallet scope')
        self.data.update(scope=scope, variant='preissued', experiment='component-wallet', await_delivery=True,
                         direct_expedite=False, intended_mix=None, mix_rate=None, primary='buyer_capture')
        self.scope = scope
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

    def service_options(self, service, name, port):
        flags = super().service_options(service, name, port)
        if self.scope == 'instant':
            flags.append('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true')
            if service == 'coupon':
                flags.append('--mall.coupon.issue.expedite.prefer-pending-on-full-queue=true')
            if service == 'order':
                flags += self.data['order_fetch_options']
        return flags

    def instant_counters(self, metrics):
        coupon = metrics['coupon']
        sale = metrics['seckill']
        counts = self.observed_coupon_counters(coupon)
        if self.paired_delivery:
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
        counts['remote_order_reads'] = int(profile.timer_snapshot(coupon).get(key, {}).get('count', 0))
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
        counters = self.instant_counters(metrics) if self.scope == 'instant' else None
        return timers, counters

    def measure_wallet(self, first, rate, seconds):
        count = rate * seconds
        self.phase(f'{self.scope} {rate}/s for {seconds}s')
        lab.until(self.ready, 35, 'No healthy consumers')
        env = super().driver_environment() | dict(MODE='component-wallet')
        env.pop('CHECKOUT_GREEN_PERCENT')
        env.pop('CHECKOUT_GREEN_NOTIFY')
        env['CHECKOUT_RECEIPT_PAIR'] = str(self.paired_delivery).lower()
        cmd = ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-wallet.cjs', self.scope,
               str(first), str(rate), str(seconds)]
        before = self.order_counters(self.ports['order'])
        sql = profile.statement_snapshot(self.sql)
        timers, initial = self.diagnostics_snapshot()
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
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        require(proc.returncode == 0, 'Wallet client stopped before complete cohort')
        end_cpu = lab.cpu_ticks()
        usage = profile.core_delta(cores, profile.cpu_snapshot(self.pids))
        require(usage.keys() == self.pids.keys(), 'Missing wallet process CPU data')
        schedule = {name: profile.schedule_delta(sched[name], profile.scheduler(proc.pid))
                    for name, proc in self.apps.items()}
        finished, after = self.diagnostics_snapshot()
        row = json.loads(raw)
        receipts = row.pop('receipts')
        unconfirmed = row.pop('unconfirmed')
        require((row['first'], row['rate'], row['seconds'], row['planned'], row['mode']) ==
                (first, rate, seconds, count, self.scope), 'Mismatched wallet cohort')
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
            if self.paired_delivery:
                verify_delivery(row)
        if row['interrupted']:
            require(row['template_closed'] and len(receipts) + len(unconfirmed) <= count, 'Invalid capture subset')
            row['eligible'] = False
            row['interrupted_step'] = list(row['reports'])[-1]
            row['audit'] = self.accounting(row)
            end = self.order_counters(self.ports['order'])
            row['delta'] = {k: end[k]-before[k] for k in before}
            self.save()
            return False
        require(len(receipts) == count and not unconfirmed, 'Incomplete payment receipts')
        verify_steps(row, self.scope)
        terminal = self.sample(first, count)
        points.append([round(time.monotonic()-start, 6), *terminal])
        row['debt'] = sample_summary(points)
        require(self.audit(row, receipts), 'Order or inventory totals do not reconcile')
        end = self.order_counters(self.ports['order'])
        row['delta'] = delta = {k: end[k]-before[k] for k in before}
        require(delta['posted'] == count and not any(delta[k] for k in ('quarantined', 'invalid', 'failed', 'split')),
                'Invalid merchant ledger')
        require(self.sample(first, count) == [count]*3, 'Missing credit or use')
        row['audit_passed'] = True
        row['windows'] = {}
        for name, r in row['reports'].items():
            r.update(audit_passed=True, status='completed')
            steady = json.loads(lab.execute(['node', 'perf/chain/cloud-component.cjs', 'evaluate'], data=json.dumps(r)))
            row['windows'][name] = dict(eligible=steady['eligible'], net_backlog=steady['net_backlog'],
                                        reasons=steady['reasons'], completion_tps=steady['paid_tps'],
                                        http_qps=steady['http_qps'], effective_inflight=steady['effective_inflight'])
        row['eligible'] = (all(w['eligible'] for w in row['windows'].values())
                           and row['debt']['pending_end'] <= max(1, count * 0.05))
        if self.scope == 'instant':
            row['eligible'] = (row['eligible'] and row['measured_reuse']
                               and row['debt']['pending_post_peak'] <= max(1, count * 0.05)
                               and row['debt']['pending_use_peak'] <= max(1, count * 0.05))
        self.save()
        return row['eligible']

    def fixed_window(self, rate, seconds):
        first = 570000000 + len(self.data['stages']) * 100000
        return self.measure_wallet(first, rate, seconds)

    def recheck(self, row):
        for attempt in (1, 2):
            label = f"repeat-{row['first']}-{attempt}"
            self.settle(label)
            if not cloud_paths.empty_sample(self.delivery_sample()[1]):
                return False
            confirmed = self.fixed_window(row['rate'], row['seconds'])
            current = self.data['stages'][-1]
            current['repeat_of'] = row['first']
            current['repeat_number'] = attempt
            self.save()
            if not confirmed:
                return False
        return True

    def run(self):
        lab.check_host()
        require(not lab.SECOND_STACK and os.getenv('MODE') == 'component-wallet'
                and (os.environ['SUITE'] == 'component-' + self.scope
                     or self.paired_delivery and self.scope == 'instant')
                and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Hosted wallet test required')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        self.data['drift_rechecks'] = []
        for i, (rate, seconds) in enumerate(wallet_schedule(self.scope)):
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
            row['expiry_confirmed'] = True
            self.save()
        cloud_expiry.observe_returns(self)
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
        require(self.data['highest_clean_input'], 'No stable wallet sample')
        self.data['passed'] = True
        self.phase('finished')


if __name__ == '__main__':
    with ExitStack() as stack:
        scope = os.environ['SUITE'].split('-')[-1]
        runner = Wallet(stack, 'instant' if scope == 'delivery' else scope)
        try:
            runner.run()
        except Exception:
            runner.diagnostics()
            runner.save()
            raise
