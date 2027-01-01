import errno
import json
import os
import re
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_background as background
import cloud_checkout as lab
import cloud_claims
import cloud_expiry
import cloud_paths
import cloud_profile as profile
from cloud_checkout import require


def matches(actual, receipts, first, count):
    rows = {tuple(map(str, rec)) for rec in receipts}
    return (len(actual) == len(rows) == len(receipts) == count and set(actual) == rows
            and {a[0] for a in rows} == {str(uid) for uid in range(first, first + count)}
            and len({a[1] for a in rows}) == len({a[2:4] for a in rows}) == len({a[4] for a in rows}) == count)


def payment_bounds(row, unconfirmed):
    launched, completed = row['launched'], row['completed']
    cohort = set(range(row['first'], row['first'] + launched))
    missing, lost = unconfirmed['missing'], unconfirmed['lostCaptures']
    n = launched - completed
    require(0 < n <= 512 and row['failures'] == {'timeout': n}
            and len(missing) == row.get('recovered') and row['calls'].get('pay', 0) == launched - len(missing)
            and n == len(missing) + len(lost) == len(set(missing + lost)) and set(missing + lost) <= cohort,
            'Unresolved order or contradictory payment evidence')
    attempted = cohort.difference(missing)
    return attempted.difference(lost), attempted


def lifecycle_orders_match(receipts, actual, states):
    if len(receipts) != 3 or len(actual) != 3 or states not in ([2, 0, 1], [2, 2, 1]):
        return False
    for receipt, row, status in zip(receipts, actual, states):
        expected = [str(receipt[0]), str(receipt[1]), str(status), str(int(status == 2)), '0',
                    'RELEASED' if status == 2 else 'CREATED', str(int(status != 2))]
        expected += ['1.00', '1.00', 'PAID'] if status == 1 else ['NULL'] * 3
        if row != expected:
            return False
    return True


def wait_for_reuse(ports, ephemeral):
    def ready():
        try:
            lab.check_lab_ports(ports, ephemeral, lab.check_loopback)
            return True
        except RuntimeError as error:
            if isinstance(error.__cause__, OSError) and error.__cause__.errno == errno.EADDRINUSE:
                return False
            raise
    lab.until(ready, 75, 'Previous isolated listeners did not become available')


def fetch_arms(suite):
    if suite == 'component-poll':
        return ('default', 'long')
    if suite == 'component-poll-reverse':
        return ('long', 'default')
    require(suite in ('component-create', 'component-plain', 'component-cancel'), 'Unexpected order experiment')
    return (None,)


def fetch_schedule():
    return [(1, 1), (5, 20), (10, 20), (20, 20), (40, 20), (80, 20), (160, 20), (320, 20), (640, 20)]


def transaction_phases(before, after):
    result = {}
    for app in ('order', 'seckill'):
        timers = profile.timer_delta(before[app], after[app])
        prefix = 'mall_order_kafka_durable_batch_phase:' if app == 'order' else profile.FENCE_TIMER + ':purchase:'
        result[app] = {key[len(prefix):]: values for key, values in timers.items() if key.startswith(prefix)}
    return result


def visibility_counters(metrics):
    readings = cloud_paths.first_signal_counters(metrics)
    return {key.removeprefix('first_signal_'): value for key, value in readings.items()
            if key.startswith('first_signal_')}


def visibility_delta(before, after, row):
    values = {key: after[key] - val for key, val in before.items()}
    reads = row['calls'].get('result', 0)
    initial = row['awaited_orders']
    require(min(values.values()) >= 0 and sum(values.values()) == initial <= row['launched'] <= reads
            and row['launched'] - initial <= row['calls'].get('admission', 0),
            'Missing or duplicate initial order query')
    return dict(**values, without_wait=row['launched'] - initial, repeat_reads=reads - row['launched'])


def schedule():
    return [(1, 1), (5, 20), (40, 20), (80, 20), (160, 20), (320, 20), (640, 20)]


class Orders(lab.Runner):
    def __init__(self, stack, scope, arm=None, previous=None, lanes=1, mode='target'):
        super().__init__(stack, lanes, mode)
        require(scope in ('plain', 'create', 'cancel'), 'Unknown order scope')
        self.ports = {k: lab.PORTS[k] for k in ('order', 'seckill')}
        self.data.update(workload='component-orders', scope=scope, services=sorted(self.ports), gateway=False,
                         completion='CAPTURED' if scope == 'plain' else 'order_visible', gateway_observation=False,
                         await_delivery=False, identity_reuse=False, combined_quota=False)
        self.receipts = {}
        self.bounds = {}
        self.arm = arm
        if arm is not None:
            require(scope == 'plain' and arm in ('default', 'long'), 'Invalid fetch comparison')
            self.data.update(fetch_arm=arm, fetch_options=background.settings(arm == 'long'))
            if previous is not None:
                require(previous['passed'] and previous['phase'] == 'finished'
                        and previous['revision'] == self.data['revision'] and previous['fetch_arm'] != arm,
                        'Invalid first fetch comparison')
                self.data['first_arm'] = previous

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if service == 'order' and self.arm:
            options.extend(self.data['fetch_options'])
        if service == 'seckill':
            options += ['--spring.cloud.sentinel.enabled=false', '--spring.cloud.sentinel.filter.enabled=false',
                        '--mall.seckill.result.await-creation=true', '--mall.seckill.result.extended-wait-percent=100',
                        f'--mall.sentinel.seckill-max-concurrent={cloud_claims.UNREACHABLE_LIMIT}']
        return options + ['--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true']

    def ready(self):
        self.check_apps()
        sales = lab.fetch(self.ports['seckill'], 'prometheus')
        order = lab.fetch(self.ports['order'], 'prometheus')
        return (lab.value(sales, 'mall_seckill_admission_backlog_healthy') == 1
                and lab.value(sales, 'mall_seckill_kafka_durable_protection_healthy') == 1
                and sum(lab.order_assignment(order)) == 8
                and sum(lab.assignments(sales, 'seckill-sold-counter-group')) >= 8)

    def command(self, *args, payload=None, timeout=90):
        env = self.driver_environment() | dict(CHECKOUT_SCALE='true', CHECKOUT_ROUTE='direct', MODE='component-orders',
                                               SUITE=os.environ['SUITE'],
                                               RUNNER_ENVIRONMENT='github-hosted', RUNNER_OS='Linux')
        cmd = ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-orders.cjs', *map(str, args)]
        return json.loads(lab.execute(cmd, env, payload, timeout=timeout))

    def verify(self, row, paid, released=False):
        act, first, count = row['activity'], row['first'], row['launched']
        charged = """o.status=1 AND o.stock_restored=0 AND r.state='CREATED' AND s.quantity=1
            AND c.captured_amount=1 AND c.refunded_at IS NULL AND c.next_attempt IS NULL
            AND l.state='PAID' AND l.captured_amount=1 AND l.refunded_at IS NULL AND l.refunded_amount=0
            AND l.reason='SETTLED' AND l.paid_at=c.captured_at AND o.pay_time=c.captured_at"""
        unpaid = ("o.status=2 AND o.stock_restored=1 AND r.state='RELEASED' AND s.quantity=0" if released else
                  "o.status=0 AND o.stock_restored=0 AND r.state='CREATED' AND s.quantity=1")
        unpaid += ' AND o.pay_time IS NULL AND c.order_id IS NULL AND l.order_id IS NULL'
        partial = act in self.bounds
        state = f'(({charged}) OR ({unpaid}))' if partial else charged if paid else unpaid
        facts = self.sql(f"""
            SELECT o.user_id,o.order_id,r.kafka_partition,r.kafka_offset,
                   CONCAT(r.admission_epoch,':',r.allocation_slot,':',r.allocation_version),o.status
            FROM mall_order.seckill_order o
            JOIN mall_order.seckill_kafka_durable_record r ON r.order_id=o.order_id AND r.user_id=o.user_id
            JOIN mall_seckill.seckill_sold_contribution s ON s.activity_id=o.activity_id AND s.order_id=o.order_id
            LEFT JOIN mall_order.local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id
            LEFT JOIN mall_order.order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id
            WHERE o.activity_id={act} AND r.activity_id=o.activity_id
              AND r.request_key=CONCAT('plain-',o.activity_id,'-',o.user_id)
              AND o.stock_bucket=-3 AND o.event_flags=0
              AND o.coupon_id IS NULL AND o.pay_amount=1 AND o.total_amount=1 AND o.discount_amount=0 AND {state}
        """)
        values = [tuple(v.split('\t')) for v in facts.splitlines()]
        statuses = {'1', '2' if released else '0'} if partial else {'1' if paid else '0'}
        if (any(len(v) != 6 or v[-1] not in statuses for v in values)
                or not matches([v[:-1] for v in values], self.receipts[act], first, count)):
            return False
        captured = {int(v[0]) for v in values if v[-1] == '1'}
        if partial:
            confirmed, attempted = self.bounds[act]
            if not confirmed <= captured <= attempted:
                return False
        cohort = f'user_id BETWEEN {first} AND {first+row["planned"]-1}'
        totals = self.sql(f"""
            SELECT total_stock, sold_count,
            (SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id={act}),
            (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_record WHERE activity_id={act}),
            (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_quarantine),
            (SELECT COUNT(*) FROM mall_order.local_channel_charge WHERE {cohort}),
            (SELECT COUNT(*) FROM mall_order.order_payment_ledger WHERE {cohort}),
            (SELECT COUNT(*) FROM mall_coupon.coupon_settlement WHERE {cohort})
            FROM mall_seckill.seckill_activity WHERE id={act}
        """)
        row['counts'] = list(map(int, totals.split()))
        total = len(captured)
        if row['counts'] != [row['planned'], total if released else count, count, count, 0, total, total, 0]:
            return False
        if partial:
            self.bounds[act] = (captured, captured)
            row['verified_payments'] = total
        return True

    def closing(self, row, released=False):
        act, first = row['activity'], row['first']
        require(re.fullmatch('[1-9][0-9]{0,18}', str(act)) and type(first) is int
                and 560000000 <= first < 590000000, 'Unexpected closure identity')
        facts = self.sql(f"""
            SELECT a.status,a.sold_count,i.total_stock,i.available,q.quantity,q.closed
            FROM mall_seckill.seckill_activity a JOIN mall_seckill.sku_activity_allocation q ON q.activity_id=a.id
            JOIN mall_seckill.sku_inventory i ON i.product_code='BENCH-{first}'
            WHERE a.id={act} AND BINARY a.product_code='BENCH-{first}'
                AND BINARY q.product_code='BENCH-{first}' AND BINARY i.product_code='BENCH-{first}'
        """)
        row['closing_inventory'] = list(map(int, facts.split()))
        n, sold = row['planned'], row['verified_payments'] if released else row['launched']
        return row['closing_inventory'] == [2, sold, n, n-sold, n, 1]

    def measure_order(self, index, rate, seconds):
        first = 560000000 + index * 100000
        mode = self.data['scope']
        self.phase(f'{mode} {rate}/s over {seconds}s')
        lab.until(self.ready, 30, 'Consumers not ready')
        initial = self.order_counters(self.ports['order'])
        before = self.read_timers()
        if self.arm:
            fetch = background.counters(lab.fetch(self.ports['order'], 'prometheus'))
            visibility = visibility_counters(lab.fetch(self.ports['seckill'], 'prometheus'))
            sched = {name: profile.scheduler(proc.pid) for name, proc in self.apps.items()}
            cores = profile.cpu_snapshot(self.pids)
        sql = profile.statement_snapshot(self.sql)
        cpu = lab.cpu_ticks()
        row = self.command(mode, first, rate, seconds, timeout=seconds+90)
        require((row['first'], row['rate'], row['seconds'], row['planned'], row['mode']) ==
                (first, rate, seconds, rate*seconds, mode) and re.fullmatch('[1-9][0-9]{0,18}', row['activity']),
                'Invalid order cohort')
        act = row['activity']
        self.receipts[act] = row.pop('receipts')
        unconfirmed = row.pop('unconfirmed', None)
        row['cpu_busy_pct'] = lab.busy_pct(cpu, lab.cpu_ticks())
        row['statements'] = profile.statement_delta(sql, profile.statement_snapshot(self.sql))
        if self.arm:
            row['cores'] = profile.core_delta(cores, profile.cpu_snapshot(self.pids))
            row['scheduler'] = {name: profile.schedule_delta(sched[name], profile.scheduler(proc.pid))
                                for name, proc in self.apps.items()}
            end_fetch = background.counters(lab.fetch(self.ports['order'], 'prometheus'))
            require(fetch.keys() == end_fetch.keys(), 'Consumer membership changed')
            row['fetches'] = background.activity({k: v-fetch[k] for k, v in end_fetch.items()})
            end_visibility = visibility_counters(lab.fetch(self.ports['seckill'], 'prometheus'))
            row['visibility_observed'] = {k: end_visibility[k] - v for k, v in visibility.items()}
        row['transaction_phases'] = transaction_phases(before, self.read_timers())
        row['audit_passed'] = False
        self.data['stages'].append(row)
        self.save()
        recovered = row.get('recovered', 0)
        require(row['launched'] == len(self.receipts[act]), 'Missing original receipts')
        if mode == 'plain' and unconfirmed is not None:
            self.bounds[act] = payment_bounds(row, unconfirmed)
        else:
            require(row['completed'] + recovered == row['launched']
                    and (not row['failures'] or mode == 'create' and row['failures'] == {'timeout': recovered}),
                    'Incomplete orders require review')
        if self.arm:
            row['visibility'] = visibility_delta(visibility, end_visibility, row)
        lab.until(lambda: self.verify(row, mode == 'plain'), 40, 'Order or payment records differ')
        if mode == 'create':
            finished = self.command('settle', payload=json.dumps(self.receipts[act]), timeout=300)
            require(finished == row['launched'], 'Settlement cohort mismatch')
            lab.until(lambda: self.verify(row, True), 45, 'Deferred payment audit failed')
            row['off_clock_payments'] = finished
        end = self.order_counters(self.ports['order'])
        delta = row['delta'] = {k: end[k]-initial[k] for k in initial}
        require(delta['posted'] == row.get('verified_payments', row['launched'])
                and not any(delta[k] for k in ('invalid','quarantined','failed','split')),
                'Merchant anomalies')
        totals = row['per_second']['totals']
        require(sum(row['calls'].values()) == totals['total_calls'] and totals['total_paid'] == row['completed']
                and totals['final_inflight'] == 0, 'Request counts differ')
        row['audit_passed'] = True
        row['status'] = 'completed' if row['completed'] == row['planned'] else 'incomplete'
        steady = json.loads(lab.execute(['node', 'perf/chain/cloud-component.cjs', 'evaluate'], data=json.dumps(row)))
        row['window'] = dict(eligible=steady['eligible'], reasons=steady['reasons'], http_qps=steady['http_qps'],
                             completion_tps=steady['paid_tps'], net_backlog=steady['net_backlog'],
                             effective_inflight=steady['effective_inflight'])
        require(not steady['eligible'] or row['window']['effective_inflight'] is not None, 'Missing occupancy')
        self.save()
        return row['status'] == 'completed' and (seconds < 16 or steady['eligible'])

    def observe_expiry(self, row):
        unpaid = row['launched'] - row['verified_payments']
        if unpaid == 0:
            return
        remaining = cloud_expiry.order_deadline(self, row['activity'])
        row['unpaid_recovery'] = dict(remaining_seconds=remaining, cancelled=unpaid, complete=False)
        self.phase('observe unpaid releases after closure')
        time.sleep(remaining)
        lab.until(lambda: self.closing(row, True) and self.verify(row, True, True), 150,
                  'Unpaid order, stock release or payment evidence differs after expiry')
        row['unpaid_recovery']['complete'] = True
        self.save()

    def cancel_lifecycle(self):
        self.phase('reserve three independent buyers')
        cohort = self.command('reserve-lifecycle')
        act = cohort['activity']
        first = 589000000
        require(re.fullmatch('[1-9][0-9]{0,18}', str(act)), 'Invalid activity')
        rows = cohort['receipts']
        self.receipts[act] = rows
        row = dict(activity=act, first=first, planned=3, launched=3)
        lab.until(lambda: self.verify(row, False), 45, 'Missing original unpaid orders')
        require([r[0] for r in rows] == [first, first + 1, first + 2], 'Unexpected buyer order')
        require(self.command('settle', payload=json.dumps(rows[2:])) == 1, 'Failed to capture protected order')
        self.data.update(completion='cancelled_and_credited', observations=[])
        self.phase('release during sale')
        require(self.command('cancel', *rows[0][:2]) is True, 'First cancellation not accepted')
        self.observe_returns(act, rows, 1, False)
        self.phase('reconcile returned activity stock')
        self.observe_returns(act, rows, 1, True)
        self.phase('release after closure')
        require(self.command('cancel', *rows[1][:2]) is True, 'Second cancellation not accepted')
        self.observe_returns(act, rows, 2, True)
        self.data['passed'] = True
        self.phase('finished')

    def observe_returns(self, activity, rows, returned, closed):
        expected = [2] * returned + [0] * (2 - returned) + [1]
        def observed():
            evidence = self.sql(f"""
                SELECT o.user_id,o.order_id,o.status,o.stock_restored,o.event_flags,d.state,s.quantity,
                       c.captured_amount,l.captured_amount,l.state
                  FROM mall_order.seckill_order o
                  JOIN mall_order.seckill_kafka_durable_record d ON d.order_id=o.order_id AND d.user_id=o.user_id
                  JOIN mall_seckill.seckill_sold_contribution s ON s.order_id=o.order_id AND s.activity_id=o.activity_id
                  LEFT JOIN mall_order.local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id
                  LEFT JOIN mall_order.order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id
                 WHERE o.activity_id={activity} AND d.activity_id=o.activity_id
                   AND c.refunded_at IS NULL AND l.refunded_at IS NULL ORDER BY o.user_id
            """)
            actual = [line.split() for line in evidence.splitlines()]
            if not lifecycle_orders_match(rows, actual, expected):
                return False
            stock = self.sql(f"""
                SELECT a.status,a.sold_count,i.total_stock,i.available,q.closed,
                  (SELECT COUNT(*) FROM mall_seckill.seckill_admission_receipt r
                    WHERE r.activity_id=a.id AND r.active=FALSE AND r.retry_at IS NULL),
                  (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_quarantine WHERE activity_id=a.id)
                  FROM mall_seckill.seckill_activity a
                  JOIN mall_seckill.sku_activity_allocation q ON q.activity_id=a.id AND q.quantity=3
                  JOIN mall_seckill.sku_inventory i ON BINARY i.product_code=BINARY q.product_code
                 WHERE a.id={activity} AND BINARY a.product_code='BENCH-589000000'
            """)
            snapshot = list(map(int, stock.split()))
            if snapshot != [2 if closed else 1, 3-returned, 3, returned if closed else 0, int(closed), returned-1, 0]:
                return False
            prefix = 'seckill:{' + str(activity) + '}:stock:'
            buckets = lab.execute(['docker', 'exec', self.redis, 'redis-cli', '--raw', 'MGET',
                                   *[prefix + str(i) for i in range(16)]]).splitlines()
            if len(buckets) != 16 or sum(map(int, buckets)) != (0 if closed else 1):
                return False
            self.data['observations'].append(dict(closed=closed, returned=returned, sold=snapshot[1],
                                                  available=snapshot[3], late_credits=snapshot[5], paid=1))
            self.save()
            return True
        lab.until(observed, 155 if closed and returned == 1 else 45, 'Unconfirmed stock release or paid order drift')

    def run(self):
        lab.check_host()
        require(not lab.SECOND_STACK and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
                and os.environ.get('MODE') == 'component-orders' and os.environ['SUITE'] in
                ('component-create', 'component-plain', 'component-cancel', 'component-poll', 'component-poll-reverse'),
                'Explicit isolated order test required')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        if os.environ['SUITE'] in ('component-poll', 'component-poll-reverse') and 'first_arm' in self.data:
            wait_for_reuse(lab.LAB_PORTS, ephemeral)
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        for k in ('coupon', 'gateway'):
            lab.check_loopback(lab.PORTS[k])
        limits = cloud_paths.local_rule(lab.fetch(self.ports['seckill'], 'prometheus'), 'mall_seckill_local', 'qps')
        require(limits == dict(concurrency=cloud_claims.UNREACHABLE_LIMIT, qps=0), 'Reachable Sentinel rule')
        self.data['observed_limits'] = limits
        self.data['assignments'] = lab.assignments(lab.fetch(self.ports['seckill'], 'prometheus'),
                                                   'seckill-sold-counter-group')
        if self.data['scope'] == 'cancel':
            self.cancel_lifecycle()
            return
        if self.arm:
            self.data['initial_offsets'] = background.observe_offsets(self.name)
        for i, (rate, seconds) in enumerate(fetch_schedule() if self.arm else schedule()):
            if not self.measure_order(i, rate, seconds):
                self.data['stop_rate'] = rate
                break
        self.phase('reconcile closed inventory')
        for row in self.data['stages']:
            lab.until(lambda: self.closing(row), 155, 'Activity did not return exact inventory')
            require(self.verify(row, True), 'Payment record changed at closure')
            row['closed'] = True
            self.save()
            if 'verified_payments' in row:
                self.observe_expiry(row)
        if self.arm:
            n = sum(r['launched'] for r in self.data['stages'])
            self.data['final_offsets'] = background.observe_offsets(self.name, n)
        self.data['highest_observed_input'] = max((r['rate'] for r in self.data['stages'] if r['window']['eligible']), default=0)
        self.data['passed'] = self.data['highest_observed_input'] > 0
        self.phase('finished')
        require(self.data['passed'], 'No complete order window')


def main():
    suite = os.environ['SUITE']
    previous = None
    for arm in fetch_arms(suite):
        with ExitStack() as stack:
            runner = Orders(stack, 'plain' if arm else suite.split('-')[-1], arm, previous)
            try:
                runner.run()
            except Exception:
                runner.data['passed'] = False
                runner.diagnostics()
                raise
            previous = runner.data


if __name__ == '__main__':
    main()
