import json
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_profile as profile
from cloud_checkout import require

TOPIC = 'payment-captured-v1'
GROUP = 'order-merchant-posting-v1'
PORT = lab.PORTS['order']
WAVES = ((870000000, 512), (870100000, 16384))
REPLAYS = 64


def messages(first, count):
    require((first, count) in WAVES or (first == WAVES[-1][0] and count == REPLAYS),
            'Unexpected merchant cohort')
    return ''.join(f'{uid}|{json.dumps(dict(userId=uid, orderId=str(uid)))}\n'
                   for uid in range(first, first + count))


def progress_window(points, count):
    require(points and points[0] == [0, 0] and points[-1][1] == count, 'Unfinished merchant wave')
    require(all(t2 > t1 and n2 >= n1 for (t1, n1), (t2, n2) in zip(points, points[1:])),
            'Non-monotone merchant observations')
    start = next(item for item in points if item[1] * 10 >= count)
    end = next(item for item in points if item[1] * 10 >= 9 * count)
    if end[0] - start[0] < 1000 or (end[1] - start[1]) * 2 < count:
        return None
    return dict(start=start, end=end, tps=round((end[1] - start[1]) * 1000 / (end[0] - start[0]), 3))


def synced(output, records, group=GROUP, topic=TOPIC):
    offsets = {}
    for line in output.splitlines():
        cols = line.split()
        if cols[:2] != [group, topic]:
            continue
        if len(cols) < 6 or not all(v.isdecimal() for v in cols[2:6]):
            return False
        partition, current, last, lag = map(int, cols[2:6])
        if partition in offsets or lag or current != last:
            return False
        offsets[partition] = current
    return set(offsets) == set(range(8)) and sum(offsets.values()) == records


def validate_counts(delta, posted, sent):
    require(all(v >= 0 for v in delta.values()) and delta['posted'] == posted
            and delta['poll_records'] == sent and 0 <= delta['bulk_orders'] <= posted
            and not any(delta[k] for k in ('invalid', 'failed', 'quarantined', 'split')),
            'Merchant counts or duplicate handling failed')


def merchant_options(options, batch):
    flag = '--mall.order.payment.merchant-batch-size='
    require(batch in (8, 16, 32) and [x for x in options if x.startswith(flag)] == [flag + '8'],
            'Ambiguous merchant batch configuration')
    return [flag + str(batch) if x.startswith(flag) else x for x in options]


def verify_reference(base, current):
    require(base.get('workload') == 'merchant-drain' and base.get('phase') == 'finished'
            and base.get('passed') is True and base.get('batch_limit') == 8 and 'reference' not in base
            and all(base[k] == current[k] for k in ('revision', 'cpu_set', 'workers', 'partitions', 'scope'))
            and [r['sent'] for r in base['stages']] == [512, 16384, REPLAYS]
            and all(r['audited'] for r in base['stages'])
            and base['stages'][-1]['delta']['posted'] == 0, 'Invalid merchant comparison base')


def batch_evidence(row, limit):
    transaction = row['timers']['mall_order_payment_merchant_transaction']
    committed = row['timers']['mall_order_db_payment_commit:apply:ok']
    count = transaction['count']
    require(count == committed['count'] and count > 0, 'Missing merchant commit observations')
    n = row['expected_posts']
    counters = row['delta']
    inserts = row['sql'].get('mall_order:INSERT:order_payment_ledger', {}).get('count', 0)
    require(row['ledger_rows_added'] == row['handler_inserts'] == counters['posted'] == n,
            'Ledger insert rows disagree')
    if row['replay']:
        require(not inserts and counters['bulk_batches'] == counters['bulk_orders'] == 0, 'Duplicate ledger write')
        return
    batches = counters['bulk_batches']
    bulk = counters['bulk_orders']
    require(0 <= 2 * batches <= bulk <= limit * batches and count == batches + n - bulk
            and batches <= inserts <= count, 'Ledger transaction totals disagree')
    row['insert_digest_gap'] = count - inserts
    row['posts_per_commit'] = round(n / count, 4)
    row['transaction_ms_per_post'] = round(transaction['total_ms'] / n, 4)
    if n == WAVES[-1][1]:
        require(row['middle'] and row['producer_exit_ms'] <= row['middle']['start'][0],
                'Missing independent middle drain window')


class MerchantDrain(lab.Runner):
    def __init__(self, stack):
        super().__init__(stack, 1, 'payment-paired')
        self.data.update(workload='merchant-drain', posting_pair=False, partitions=8,
                         scope='synthetic-captured-no-coupon', workers=2, batch_limit=16 if lab.SECOND_STACK else 8)
        self.bootstrap = self.name + '-1:9094'

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        return merchant_options(options, self.data['batch_limit']) + [
            '--mall.order.payment.merchant-workers=2', '--mall.kafka.topic.partitions=8']

    def prepare(self, first, count):
        require((first, count) in WAVES, 'Unexpected capture fixture')
        for base in range(first, first + count, 512):
            rows = ','.join(f"('{uid}',{uid},1.00,1.00,1.00,3,NOW())" for uid in range(base, base + 512))
            self.sql(f"""
                USE mall_order;
                START TRANSACTION;
                INSERT INTO seckill_order(order_id,user_id,seckill_price,total_amount,pay_amount,status,create_time)
                VALUES {rows};
                INSERT INTO local_channel_charge(user_id,order_id,captured_amount,captured_at,next_attempt)
                SELECT user_id,order_id,pay_amount,NOW(6),NOW(6) + INTERVAL 1 HOUR FROM seckill_order
                WHERE user_id BETWEEN {base} AND {base + 511} AND status=3;
                COMMIT;
            """)
        require(self.check(first, count, False) == count, 'Invalid staged charge')

    def check(self, first, count, paid):
        state = ("""o.status=1 AND o.pay_time=c.captured_at AND l.paid_at=c.captured_at AND l.state='PAID'
                    AND l.reason='SETTLED' AND l.captured_amount=1 AND l.refunded_at IS NULL
                    AND l.refunded_amount=0 AND c.next_attempt IS NULL""" if paid else
                 """o.status=3 AND o.pay_time IS NULL AND l.order_id IS NULL AND c.next_attempt>NOW()""")
        return int(self.sql(f"""
            SELECT COUNT(*) FROM mall_order.seckill_order o
            JOIN mall_order.local_channel_charge c ON o.order_id=c.order_id AND o.user_id=c.user_id
            LEFT JOIN mall_order.order_payment_ledger l ON o.order_id=l.order_id AND o.user_id=l.user_id
            WHERE o.user_id BETWEEN {first} AND {first + count - 1} AND o.order_id=CAST(o.user_id AS CHAR)
              AND o.pay_amount=1 AND c.captured_amount=1 AND c.refunded_at IS NULL AND o.event_flags=0
              AND o.coupon_id IS NULL AND {state}
        """))

    def kafka(self, tool, args, data=None):
        return lab.execute(['docker', 'exec', '-i', self.name + '-1', f'/opt/kafka/bin/kafka-{tool}.sh',
                            '--bootstrap-server', self.bootstrap, *args], data=data, timeout=45)

    def feed(self, payload):
        self.kafka('console-producer', ['--topic', TOPIC, '--property', 'parse.key=true',
                   '--property', 'key.separator=|', '--producer-property', 'acks=all',
                   '--producer-property', 'enable.idempotence=true', '--producer-property', 'linger.ms=5'], payload)
        return time.monotonic()

    def order_counters(self, port):
        counters = super().order_counters(port)
        batches = lab.value(lab.fetch(port, 'prometheus'), 'mall_order_payment_merchant_bulk_batches_total')
        require(batches is not None and batches >= 0 and batches.is_integer(), 'Missing committed merchant batches')
        counters['bulk_batches'] = int(batches)
        return counters

    def ledger_counts(self):
        result = self.sql('''
            SELECT (SELECT COUNT(*) FROM mall_order.order_payment_ledger), COUNT_INSERT
            FROM performance_schema.table_io_waits_summary_by_table
            WHERE OBJECT_SCHEMA='mall_order' AND OBJECT_NAME='order_payment_ledger'
        ''')
        counts = list(map(int, result.split()))
        require(len(counts) == 2, 'Ledger handler evidence unavailable')
        return counts

    def wave(self, first, count, previous, replay=False):
        if not replay:
            self.prepare(first, count)
        sent = REPLAYS if replay else count
        payload = messages(first, sent)
        row = dict(sent=sent, expected_posts=0 if replay else count, replay=replay, audited=False)
        self.data['stages'].append(row)
        row['assignment'] = lab.assignments(lab.fetch(PORT, 'prometheus'), GROUP)
        require(row['assignment'] == [4, 4], 'Unexpected merchant partitions')
        self.phase('duplicate delivery' if replay else 'merchant wave ' + str(count))
        opening_rows, opening_inserts = self.ledger_counts()
        initial = self.order_counters(PORT)
        timers = profile.timer_snapshot(lab.fetch(PORT, 'prometheus'))
        sql = profile.statement_snapshot(self.sql)
        query = f"""SELECT COUNT(*) FROM mall_order.order_payment_ledger
                    WHERE user_id BETWEEN {first} AND {first + count - 1} AND state='PAID'"""
        require(int(self.sql(query)) == (count if replay else 0), 'Invalid opening ledger')
        points = row['progress_ms'] = [[0, 0]] if not replay else []
        with ThreadPoolExecutor(max_workers=1) as pool:
            start = time.monotonic()
            producer = pool.submit(self.feed, payload)
            while not replay:
                self.check_apps()
                if producer.done():
                    producer.result()
                posted = int(self.sql(query))
                ms = round((time.monotonic() - start) * 1000, 3)
                points.append([ms, posted])
                require(ms < 90000 and points[-2][1] <= posted <= count, 'Ledger drain stalled')
                if posted == count:
                    break
                time.sleep(0.2)
            row['producer_exit_ms'] = round((producer.result() - start) * 1000, 3)
        if not replay:
            row['middle'] = progress_window(points, count)
            row['feed_to_visible_tps'] = round(1000 * count / points[-1][0], 3)
        expected = previous + sent
        lab.until(lambda: synced(self.kafka('consumer-groups', ['--describe', '--group', GROUP]), expected),
                  40, 'Merchant offsets did not drain')
        row['committed_offsets'] = expected
        lab.until(lambda: self.check(first, count, True) == count, 60, 'Payment or paid-event verification failed')
        final = self.order_counters(PORT)
        delta = row['delta'] = {k: v - initial[k] for k, v in final.items()}
        validate_counts(delta, row['expected_posts'], sent)
        row['timers'] = profile.timer_delta(timers, profile.timer_snapshot(lab.fetch(PORT, 'prometheus')))
        row['sql'] = profile.statement_delta(sql, profile.statement_snapshot(self.sql))
        closing_rows, closing_inserts = self.ledger_counts()
        row.update(ledger_rows_added=closing_rows - opening_rows, handler_inserts=closing_inserts - opening_inserts)
        batch_evidence(row, self.data['batch_limit'])
        row['audited'] = True
        self.save()
        print(json.dumps({k: v for k, v in row.items() if k not in ('timers', 'sql', 'progress_ms')}), flush=True)

    def run(self):
        lab.check_host()
        if lab.SECOND_STACK:
            reference = json.loads(lab.OUTPUT.read_text(encoding='utf8'))
            verify_reference(reference, self.data)
            self.data['reference'] = reference
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        if lab.SECOND_STACK:
            require(self.data['reference']['durability'] == self.data['durability'], 'Mismatched persistence')
        self.app_environment = self.application_environment()
        self.start_service('order', 'order', PORT, [])
        status = self.kafka('topics', ['--describe', '--topic', TOPIC]).replace(' ', '')
        require(all(s in status for s in ('PartitionCount:8', 'ReplicationFactor:3', 'min.insync.replicas=2')),
                'Unexpected capture topic')
        lab.until(lambda: lab.assignments(lab.fetch(PORT, 'prometheus'), GROUP) == [4, 4],
                  50, 'Merchant consumers are not ready')
        actual = lab.value(lab.fetch(PORT, 'prometheus'), 'mall_order_payment_merchant_batch_limit')
        require(actual == self.data['batch_limit'], 'Merchant batch size was not applied')
        self.data['observed_limit'] = int(actual)
        total = 0
        for first, count in WAVES:
            self.wave(first, count, total)
            require(self.data['stages'][-1]['delta']['bulk_orders'] > 0, 'Bulk merchant posting not exercised')
            total += count
        self.wave(*WAVES[-1], total, replay=True)
        require(all(self.check(a, n, True) == n for a, n in WAVES), 'Final ledger mismatch')
        self.data['passed'] = True
        self.phase('finished')


if __name__ == '__main__':
    with ExitStack() as stack:
        runner = MerchantDrain(stack)
        try:
            runner.run()
        except Exception:
            runner.diagnostics()
            raise
