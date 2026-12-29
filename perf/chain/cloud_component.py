import json
import os
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_merchant_drain as merchant
import cloud_profile as profile
from cloud_paths import capture_counters
from cloud_checkout import require

DRIVER = 'perf/chain/cloud-component.cjs'
PLAN = ((1, 1), (20, 5), (80, 20), (160, 20), (320, 20), (640, 20), (1000, 20), (2000, 20), (4000, 20))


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


class DirectPayment(merchant.MerchantDrain):
    def service_options(self, service, name, port):
        flags = super().service_options(service, name, port)
        enabled = str(self.data['batched']).lower()
        return flags + ['--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true',
                        '--mall.order.payment.capture-batches=' + enabled,
                        '--mall.order.payment.guarded-batches=' + enabled,
                        '--mall.order.payment.capture-workers=1']

    def order_counters(self, port):
        payload = lab.fetch(port, 'prometheus')
        counters = super().order_counters(port) | capture_counters(payload, self.data['batched'])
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
        cmd = ['taskset', '-c', self.client, 'node', DRIVER, str(first), str(rate), str(seconds)]
        port = merchant.PORT
        initial = self.order_counters(port)
        sql = profile.statement_snapshot(self.sql)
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
        require(proc.returncode == 0, 'Capture client failed')
        row = json.loads(output)
        require((row['first'], row['rate'], row['seconds'], row['planned']) == (first, rate, seconds, count),
                'Unexpected direct cohort')
        row.update(audit_passed=False, cpu_busy_pct=lab.busy_pct(cpu, lab.cpu_ticks()), ledger_samples=samples)
        self.data['stages'].append(row)
        self.save()
        end = time.monotonic()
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
        if row['captured'] == count:
            require(delta['capture_singles'] + delta['capture_batched'] == delta['guarded_committed'] == count
                    and delta['capture_failures'] == 0 and 2 * delta['capture_batches'] <= delta['capture_batched']
                    <= 16 * delta['capture_batches'], 'Unattributed charge')
        row['audit_passed'] = True
        row['status'] = 'completed' if row['captured'] == count and row['settled_on_time'] else 'incomplete'
        row['steady'] = json.loads(lab.execute(['node', DRIVER, 'evaluate'], data=json.dumps(row)))
        if first == 871000000 and row['status'] == 'completed':
            replay = json.loads(lab.execute(cmd, env=env))
            require(replay['captured'] == 1 and self.totals(first, count) == totals and self.check(first, count, True) == 1,
                    'Duplicate payment changed a settled order')
            row['replay_checked'] = True
        self.save()
        print('capture', rate, row['captured'], row['steady']['paid_tps'], row['steady']['reasons'], flush=True)
        return row['status'] == 'completed' and (seconds < 16 or
            row['steady']['eligible'] and row['debt']['overloaded'] is False)

    def run(self):
        lab.check_host()
        require(os.environ.get('MODE') == os.environ.get('SUITE') == 'component-pay'
                and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Explicit direct capture only')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.data.update(workload='component-pay', scope='seeded-unbound-capture', services=['order'],
                         front_end='CAPTURED', gateway=False, order_polling=False, batch_limit=16)
        self.data.update(batched=lab.SECOND_STACK, local_session_state=True)
        if lab.SECOND_STACK:
            baseline = json.loads(lab.OUTPUT.read_text(encoding='utf8'))
            require(baseline['revision'] == self.data['revision'] and baseline['workload'] == 'component-pay'
                    and baseline['passed'] and baseline['batched'] is False and baseline['local_session_state']
                    and baseline['phase'] == 'finished', 'Invalid payment reference')
            self.data['reference'] = baseline
        self.dependencies()
        if lab.SECOND_STACK:
            require(self.data['durability'] == baseline['durability'], 'Mismatched durability')
        self.app_environment = self.application_environment()
        self.start_service('order', 'order', merchant.PORT, [])
        for key in ('gateway', 'coupon', 'seckill'):
            lab.check_loopback(lab.PORTS[key])
        lab.until(lambda: lab.assignments(lab.fetch(merchant.PORT, 'prometheus'), merchant.GROUP) == [4, 4],
                  50, 'Missing merchant consumer assignments')
        require(lab.value(lab.fetch(merchant.PORT, 'prometheus'), 'mall_order_payment_merchant_batch_limit') == 16,
                'Unexpected batch limit')
        for i, (rate, seconds) in enumerate(PLAN):
            if not self.stage(871000000 + i * 100000, rate, seconds):
                self.data['stop_rate'] = rate
                break
        rows = self.data['stages']
        for row in rows:
            require(self.check(row['first'], row['planned'], True) == row['posted']
                    and self.totals(row['first'], row['planned'])[1:3] == [row['posted']] * 2,
                    'Final payment recheck failed')
        require(len(rows) >= 3 and rows[0].get('replay_checked'), 'Payment warmup failed')
        self.data['highest_capture_input'] = max((r['rate'] for r in rows if r['steady']['eligible']), default=0)
        self.data['highest_clean_input'] = max((r['rate'] for r in rows if r['steady']['eligible']
                                                and r['debt']['overloaded'] is False), default=0)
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
