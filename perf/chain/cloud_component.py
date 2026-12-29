import json
import os
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_merchant_drain as merchant
import cloud_profile as profile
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


class DirectPayment(merchant.MerchantDrain):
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
        def settled():
            totals = self.totals(first, count)
            return totals[1] == totals[2] and totals[1] >= row['captured'] and self.check(first, count, True) == totals[1]
        lab.until(settled, 60, 'Merchant ledger failed to catch up')
        row['settle_observed_ms'] = round((time.monotonic() - end) * 1000, 2)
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
        row['audit_passed'] = True
        row['status'] = 'completed' if row['captured'] == count else 'incomplete'
        row['steady'] = json.loads(lab.execute(['node', DRIVER, 'evaluate'], data=json.dumps(row)))
        if first == 871000000 and row['status'] == 'completed':
            replay = json.loads(lab.execute(cmd, env=env))
            require(replay['captured'] == 1 and self.totals(first, count) == totals and self.check(first, count, True) == 1,
                    'Duplicate payment changed a settled order')
            row['replay_checked'] = True
        self.save()
        print('capture', rate, row['captured'], row['steady']['paid_tps'], row['steady']['reasons'], flush=True)
        return row['status'] == 'completed' and (seconds < 16 or row['steady']['eligible'])

    def run(self):
        lab.check_host()
        require(not lab.SECOND_STACK and os.environ.get('MODE') == os.environ.get('SUITE') == 'component-pay'
                and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Explicit direct capture only')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.data.update(workload='component-pay', scope='seeded-unbound-capture', services=['order'],
                         front_end='CAPTURED', gateway=False, order_polling=False, batch_limit=16)
        self.dependencies()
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
        self.data['highest_clean_input'] = max((r['rate'] for r in rows if r['steady']['eligible']), default=0)
        self.data['passed'] = True
        self.phase('finished')


if __name__ == '__main__':
    with ExitStack() as stack:
        runner = DirectPayment(stack)
        try:
            runner.run()
        except Exception:
            runner.diagnostics()
            raise
