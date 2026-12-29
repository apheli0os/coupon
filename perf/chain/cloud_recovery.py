import json
import os
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_merchant_drain as merchant
from cloud_checkout import require

FIRST = merchant.WAVES[0][0]
COUNT = merchant.WAVES[0][1]
LATE = 109


def verify_curve(curve, n):
    require(curve and curve[0] == [0, 0] and curve[-1][1] == n and
            all(t < u and a <= b for (t, a), (u, b) in zip(curve, curve[1:])), 'Invalid recovery observations')
    return {f'p{p}': next(ms for ms, count in curve if count * 100 >= n * p) for p in (50, 95, 99, 100)}


class Recovery(merchant.MerchantDrain):
    def service_options(self, service, name, port):
        return super().service_options(service, name, port) + [
            '--mall.local-payments.retry-ms=' + str(self.data['interval_ms']),
            '--mall.local-payments.recovery-pages=' + str(self.data['pages'])]

    def drain(self, start, n):
        self.phase(f'Recover {n} due charges')
        scope = f'user_id BETWEEN {start} AND {start+n-1}'
        before = self.order_counters(merchant.PORT)
        row = dict(count=n, observations=[[0, 0]], audited=False)
        self.data['stages'].append(row)
        tick = time.monotonic()
        touched = self.sql(f"""
            UPDATE mall_order.local_channel_charge SET next_attempt=NOW(6)
            WHERE {scope} AND next_attempt>NOW(6);
            SELECT ROW_COUNT()
        """)
        require(int(touched) == n, 'Wrong recovery cohort')
        while True:
            self.check_apps()
            matched = self.check(start, n, True)
            elapsed = round(1000 * (time.monotonic()-tick), 2)
            row['observations'].append([elapsed, matched])
            if matched == n:
                break
            if elapsed >= 90000:
                self.save()
                raise RuntimeError('Recovery stalled')
            time.sleep(0.25)
        row['completion_ms'] = verify_curve(row['observations'], n)
        end = self.order_counters(merchant.PORT)
        row['delta'] = delta = {k: end[k] - v for k, v in before.items()}
        require(delta['posted'] == n and delta['poll_records'] >= n and
                not any(delta[k] for k in ('invalid', 'quarantined', 'failed', 'split')), 'Recovery ledger imbalance')
        row['audited'] = True
        self.save()

    def run(self):
        lab.check_host()
        require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch' and
                os.environ.get('SUITE') == os.environ.get('MODE') == 'component-recovery',
                'Explicit hosted recovery only')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.data.update(workload='component-recovery', scope='isolated-captured-retry', batch_limit=16,
                         interval_ms=5000, pages=4 if lab.SECOND_STACK else 1, services=['order'])
        if lab.SECOND_STACK:
            previous = json.loads(lab.OUTPUT.read_text(encoding='utf8'))
            require(previous['revision'] == self.data['revision'] and previous['workload'] == self.data['workload']
                    and previous['interval_ms'] == 5000 and previous['pages'] == 1 and previous['passed'], 'No exact recovery reference')
            self.data['reference'] = previous
        self.dependencies()
        if lab.SECOND_STACK:
            require(self.data['reference']['durability'] == self.data['durability'], 'Durability changed')
        self.app_environment = self.application_environment()
        self.start_service('order', 'order', merchant.PORT, [])
        lab.until(lambda: lab.assignments(lab.fetch(merchant.PORT, 'prometheus'), merchant.GROUP) == [4, 4],
                  50, 'No merchant workers')
        require(lab.value(lab.fetch(merchant.PORT, 'prometheus'), 'mall_order_payment_merchant_batch_limit') == 16,
                'Merchant batch mismatch')
        require(lab.value(lab.fetch(merchant.PORT, 'prometheus'), 'mall_order_recovery_payment_pages')
                == self.data['pages'], 'Recovery page bound was not applied')
        self.prepare(FIRST, COUNT)
        self.drain(FIRST, LATE)
        self.drain(FIRST+LATE, COUNT-LATE)
        self.phase('replay settled charges')
        before = self.order_counters(merchant.PORT)
        previous = before['poll_records']
        self.feed(''.join(merchant.messages(FIRST, COUNT).splitlines(keepends=True)[:merchant.REPLAYS]))
        lab.until(lambda: merchant.synced(self.kafka('consumer-groups', ['--describe', '--group', merchant.GROUP]),
                                         previous + merchant.REPLAYS), 40, 'Recovery replay offsets did not drain')
        end = self.order_counters(merchant.PORT)
        self.data['replay'] = {k: end[k]-v for k, v in before.items()}
        merchant.validate_counts(self.data['replay'], 0, merchant.REPLAYS)
        require(self.check(FIRST, COUNT, True) == COUNT, 'Duplicate posting changed settled orders')
        self.data['passed'] = True
        self.phase('finished')


if __name__ == '__main__':
    with ExitStack() as stack:
        runner = Recovery(stack)
        try:
            runner.run()
        except Exception:
            runner.diagnostics()
            runner.save()
            raise
