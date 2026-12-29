import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_merchant_drain as drain
import cloud_profile as profile
from cloud_checkout import require


TOPIC = 'order-paid-topic'
GROUP = 'coupon-order-paid-group'
TYPE = 'com.mall.common.message.OrderPaidMessage'
WAVES = ((875000000, 512), (875100000, 16384))
REPLAY = 64
MODE = 'component-redemption'
PAIRS = {'component-redemption-pair': ('locked', 'guarded'), 'component-redemption-reverse': ('guarded', 'locked')}
TABLES = ('coupon_settlement', 'user_coupon')


def arm_settings(suite, second):
    require(suite in PAIRS or (suite == MODE and not second), 'Unknown redemption comparison')
    arm = PAIRS[suite][second] if suite in PAIRS else 'locked'
    return dict(experiment=suite, arm=arm, guarded_redemption=arm == 'guarded', second_stack=second,
                coupon_port=lab.listener_ports(second)[0]['coupon'])


def service_snapshot(payload, guarded):
    prefix = 'mall_coupon_settlement_'
    assignment = lab.assignments(payload, GROUP)
    enabled = lab.value(payload, prefix + 'guarded_enabled')
    require(assignment == [4, 4], 'Redemption consumer assignment changed')
    require(enabled == int(guarded), 'Unexpected guarded redemption setting')
    counts = {}
    for name in ('batches', 'rows', 'fallbacks'):
        amount = lab.value(payload, prefix + 'guarded_' + name + '_total')
        require(amount is not None and amount.is_integer() and amount >= 0 and (guarded or amount == 0),
                'Invalid guarded redemption counter')
        counts['guarded_' + name] = int(amount)
    timer = prefix + 'redemption_duration_seconds_'
    calls, seconds = lab.value(payload, timer + 'count'), lab.value(payload, timer + 'sum')
    require(calls is not None and calls.is_integer() and calls >= 0 and seconds is not None and seconds >= 0,
            'Missing redemption service timer')
    return assignment, bool(enabled), counts | dict(service_calls=int(calls), service_seconds=seconds)


def transaction_summary(statements):
    def count(verb, table=None):
        return sum(item['count'] for key, item in statements.items()
                   if key.startswith('mall_coupon:' + verb + ':') and (table is None or key.endswith(':' + table)))

    return dict(commits=count('COMMIT'), rollbacks=count('ROLLBACK'), settlement_reads=count('SELECT', TABLES[0]),
                settlement_updates=count('UPDATE', TABLES[0]), wallet_updates=count('UPDATE', TABLES[1]))


def wave_evidence(row, guarded):
    delta, n, replay = row['delta'], row['sent'], row['replay']
    batches, rows, fallbacks = (delta['guarded_' + key] for key in ('batches', 'rows', 'fallbacks'))
    calls, seconds = delta['service_calls'], delta['service_seconds']
    require(0 < calls <= n and seconds > 0 and min(batches, rows, fallbacks) >= 0, 'Invalid redemption service delta')
    expected = 0 if replay else n
    require(row['mutations'] == row['writes'] == dict.fromkeys(TABLES, expected), 'Unexpected wallet or settlement writes')
    if guarded:
        require(rows == expected and (batches, fallbacks) == ((0, calls) if replay else (calls, 0)),
                'Guarded redemption did not match delivered records')
    else:
        require(batches == rows == fallbacks == 0, 'Unexpected guarded redemption in control')
    sql = transaction_summary(row['sql'])
    require(sql['commits'] >= calls and sql['rollbacks'] >= fallbacks, 'Missing redemption transaction evidence')
    if not replay:
        require(min(sql['settlement_updates'], sql['wallet_updates']) >= calls, 'Missing redemption SQL updates')
    return dict(transactions=sql, service=dict(count=calls, total_ms=round(1000*seconds, 3),
                mean_ms=round(1000*seconds/calls, 3), ms_per_message=round(1000*seconds/n, 6)),
                path_exercised=batches > 0, fallback_exercised=fallbacks > 0)


def visible_window(points, producer_exit_ms, count):
    require(producer_exit_ms > 0, 'Invalid producer exit time')
    middle = drain.progress_window(points, count)
    visible = points[-1][0]
    return dict(middle=middle, middle_after_producer=bool(middle and middle['start'][0] >= producer_exit_ms),
                feed_to_visible_ms=visible, feed_to_visible_tps=round(1000*count/visible, 3),
                visible_by_producer_exit=visible <= producer_exit_ms,
                producer_exit_to_visible_ms=round(max(0, visible - producer_exit_ms), 3))


def verify_arm(data, suite, second):
    require(all(data.get(k) == v for k, v in arm_settings(suite, second).items())
            and data['observed_guarded_redemption'] is data['guarded_redemption']
            and data['initial_offsets'] == [0] * 8 and data['consumer_count'] == 2 and data['partitions'] == 8
            and data['delivery_topic'] == TOPIC and len(data['stages']) == len(WAVES) + 1,
            'Invalid redemption arm')
    offset = 0
    for index, (first, count) in enumerate((*WAVES, (WAVES[-1][0], REPLAY))):
        row = data['stages'][index]
        offset += count
        require(row['audited'] and row['first'] == first and row['sent'] == count and row['replay'] is (index == len(WAVES))
                and row['committed_offsets'] == offset and row['assignment'] == [4, 4]
                and row['offsets_confirmed_ms'] >= row['producer_exit_ms'] > 0
                and row['producer_exit_to_offsets_ms'] == round(row['offsets_confirmed_ms'] - row['producer_exit_ms'], 3)
                and row['evidence'] == wave_evidence(row, data['guarded_redemption']), 'Incomplete redemption audit')
        if row['replay']:
            require(not row['points'] and not any(k in row for k in ('middle', 'feed_to_visible_ms',
                    'producer_exit_to_visible_ms', 'feed_to_visible_tps')), 'Replay has no new redemptions')
        else:
            window = visible_window(row['points'], row['producer_exit_ms'], count)
            require(row['offsets_confirmed_ms'] >= window['feed_to_visible_ms']
                    and all(row.get(k) == v for k, v in window.items()),
                    'Invalid redemption timing')


def verify_reference(base, current):
    keys = ('revision', 'run_id', 'run_attempt', 'cpu_set', 'cpus', 'machine', 'workload', 'scope', 'services',
            'mode', 'java', 'processors_per_service', 'application_compilation_flags')
    require(base.get('passed') is True and base.get('phase') == 'finished' and 'reference' not in base
            and all(base.get(k) == current[k] for k in keys), 'Invalid redemption reference')
    verify_arm(base, current['experiment'], False)


def initial_offsets(raw):
    values = {}
    for line in raw.splitlines():
        topic, partition, end = line.strip().split(':')
        require(topic == TOPIC and partition.isdecimal() and int(partition) not in values and end == '0',
                'Nonempty or invalid redemption topic')
        values[int(partition)] = int(end)
    require(set(values) == set(range(8)), 'Missing redemption partitions')
    return [values[k] for k in range(8)]


def comparison(data):
    fields = ('sent', 'replay', 'producer_exit_ms', 'feed_to_visible_ms', 'producer_exit_to_visible_ms',
              'visible_by_producer_exit', 'middle_after_producer', 'committed_offsets', 'offsets_confirmed_ms',
              'producer_exit_to_offsets_ms', 'delta', 'evidence', 'writes')
    return [{key: row.get(key) for key in fields} for row in data['stages']]


def messages(first, count):
    require((first, count) in WAVES or (first == WAVES[-1][0] and count == REPLAY),
            'Unknown redemption wave')
    rows = []
    for uid in range(first, first + count):
        event = dict(orderId=str(uid), userId=uid, couponId=uid + 10000000, payTime='2026-01-01T12:00:00')
        rows.append(f'__TypeId__:{TYPE}\t{uid}\t' + json.dumps(event, separators=(',', ':')))
    return '\n'.join(rows) + '\n'


class Redemption(lab.Runner):
    def __init__(self, stack):
        super().__init__(stack, 1, 'warmed')
        self.bootstrap = self.name + '-1:9094'
        self.data.update(workload='component-redemption', scope='seeded-locked-wallet', services=['coupon'],
                         partitions=8, consumer_count=2, delivery_topic=TOPIC)

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port) + [
            '--spring.kafka.listener.concurrency=2', '--mall.kafka.topic.partitions=8',
            '--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true']
        if self.data.get('experiment') in PAIRS:
            options.append('--mall.coupon.settlement.guarded-redemption=' + str(self.data['guarded_redemption']).lower())
        return options

    def observe_service(self, row):
        payload = lab.fetch(self.data['coupon_port'], 'prometheus')
        assignment, enabled, counts = service_snapshot(payload, self.data['guarded_redemption'])
        self.data['observed_guarded_redemption'] = enabled
        row['assignment'] = assignment
        return counts

    def kafka(self, tool, args, body=None):
        return lab.execute(['docker', 'exec', '-i', self.name + '-1', f'/opt/kafka/bin/kafka-{tool}.sh',
                            '--bootstrap-server', self.bootstrap, *args], data=body, timeout=90)

    def feed(self, body):
        self.kafka('console-producer', ['--topic', TOPIC, '--property', 'parse.headers=true',
                   '--property', 'parse.key=true', '--producer-property', 'acks=all',
                   '--producer-property', 'enable.idempotence=true', '--producer-property', 'linger.ms=5'], body)
        return time.monotonic()

    def prepare(self, first, count):
        require((first, count) in WAVES, 'Unexpected settlement fixture')
        self.sql(f"""
            INSERT INTO mall_coupon.coupon_template
                (id,name,type,discount_value,total,received,start_time,end_time,status,create_time,update_time)
            VALUES ({first},'Redeem',1,0.10,{count},{count},NOW()-INTERVAL 1 HOUR,NOW()+INTERVAL 1 DAY,1,NOW(),NOW())
        """)
        for base in range(first, first+count, 512):
            values = ','.join(f"({u+10000000},{u},{first},1,0.10,3,'{u}',NOW()+INTERVAL 1 DAY,NOW(),NOW())"
                              for u in range(base, base+512))
            self.sql(f"""
                USE mall_coupon;
                START TRANSACTION;
                INSERT INTO user_coupon
                    (id,user_id,template_id,type,discount_value,status,order_id,expire_time,create_time,update_time)
                VALUES {values};
                INSERT INTO coupon_settlement
                    (id,user_id,order_id,user_coupon_id,template_id,status,order_amount,discount_amount,pay_amount,
                     lock_time,create_time,update_time)
                SELECT user_id,user_id,order_id,id,template_id,0,1.00,0.10,0.90,NOW(),NOW(),NOW()
                FROM user_coupon WHERE template_id={first} AND user_id BETWEEN {base} AND {base+511};
                COMMIT;
            """)
        require(self.check(first, count, False), 'Incomplete staged coupons')

    def check(self, first, count, final):
        condition = ('s.status=1 AND w.status=1 AND s.settle_time IS NOT NULL AND w.use_time IS NOT NULL'
                     if final else 's.status=0 AND w.status=3 AND s.settle_time IS NULL AND w.use_time IS NULL')
        actual = self.sql(f"""
            SELECT COUNT(*),COUNT(DISTINCT w.user_id),
                (SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={first}),
                (SELECT COUNT(*) FROM mall_coupon.coupon_settlement WHERE template_id={first}),
                COALESCE((SELECT received FROM mall_coupon.coupon_template WHERE id={first} AND total={count}),-1)
            FROM mall_coupon.coupon_settlement s
              JOIN mall_coupon.user_coupon w ON s.user_id=w.user_id AND s.user_coupon_id=w.id
                AND s.order_id=w.order_id AND s.template_id=w.template_id
            WHERE s.template_id={first} AND w.user_id BETWEEN {first} AND {first+count-1}
              AND w.id=w.user_id+10000000 AND s.id=w.user_id AND s.order_id=CAST(w.user_id AS CHAR)
              AND w.type=1 AND w.discount_value=0.10 AND w.merchant_id IS NULL AND s.refund_id IS NULL
              AND s.issuer_merchant_id IS NULL AND s.order_merchant_id IS NULL
              AND s.order_amount=1.00 AND s.pay_amount=0.90 AND s.discount_amount=0.10 AND {condition}
        """)
        return list(map(int, actual.split())) == [count]*5

    def mutations(self):
        lines = self.sql("""
            SELECT OBJECT_NAME,COUNT_UPDATE,COUNT_WRITE FROM performance_schema.table_io_waits_summary_by_table
            WHERE OBJECT_SCHEMA='mall_coupon' AND OBJECT_NAME IN ('coupon_settlement','user_coupon')
        """)
        counts = {k: (int(updated), int(written)) for k, updated, written in (line.split() for line in lines.splitlines())}
        require(set(counts) == set(TABLES), 'Missing row mutation counters')
        return counts

    def wave(self, first, count, previous, replay=False):
        if not replay:
            self.prepare(first, count)
        n = REPLAY if replay else count
        body = messages(first, n)
        row = dict(first=first, sent=n, replay=replay, audited=False)
        self.data['stages'].append(row)
        self.phase('redemption replay' if replay else 'redeem ' + str(count))
        initial = self.observe_service(row)
        before = self.mutations()
        sql = profile.statement_snapshot(self.sql)
        points = row['points'] = [] if replay else [[0, 0]]
        with ThreadPoolExecutor(max_workers=1) as executor:
            start = time.monotonic()
            producer = executor.submit(self.feed, body)
            while not replay:
                self.check_apps()
                if producer.done():
                    producer.result()
                observed = int(self.sql(f"""
                    SELECT COUNT(*) FROM mall_coupon.coupon_settlement WHERE template_id={first} AND status=1
                """))
                elapsed = round(1000*(time.monotonic()-start), 3)
                require(points[-1][1] <= observed <= count and elapsed < 100000, 'Settlement flow stalled')
                points.append([elapsed, observed])
                if observed == count:
                    break
                time.sleep(0.15)
            row['producer_exit_ms'] = round(1000*(producer.result()-start), 3)
        if not replay:
            row.update(visible_window(points, row['producer_exit_ms'], count))
        lab.until(lambda: drain.synced(self.kafka('consumer-groups', ['--describe', '--group', GROUP]),
                                      previous+n, GROUP, TOPIC), 50, 'Unconfirmed redemption offsets')
        row['offsets_confirmed_ms'] = round(1000 * (time.monotonic() - start), 3)
        row['producer_exit_to_offsets_ms'] = round(row['offsets_confirmed_ms'] - row['producer_exit_ms'], 3)
        row['committed_offsets'] = previous+n
        final = self.observe_service(row)
        row['delta'] = {key: final[key] - value for key, value in initial.items()}
        row['sql'] = profile.statement_delta(sql, profile.statement_snapshot(self.sql))
        require(self.check(first, count, True), 'Incomplete or mismatched redemption')
        after = self.mutations()
        row['mutations'] = {k: after[k][0] - before[k][0] for k in TABLES}
        row['writes'] = {k: after[k][1] - before[k][1] for k in TABLES}
        row['evidence'] = wave_evidence(row, self.data['guarded_redemption'])
        row['audited'] = True
        self.save()

    def run(self):
        lab.check_host()
        suite = os.getenv('SUITE')
        require(os.getenv('MODE') == MODE and os.getenv('CHECKOUT_SECOND_STACK', 'false') == str(lab.SECOND_STACK).lower()
                and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Isolated redemption required')
        self.data.update(arm_settings(suite, lab.SECOND_STACK))
        if suite in PAIRS:
            require(os.getenv('GITHUB_RUN_ID') and os.getenv('GITHUB_RUN_ATTEMPT'), 'Missing redemption run identity')
            self.data.update(run_id=os.environ['GITHUB_RUN_ID'], run_attempt=os.environ['GITHUB_RUN_ATTEMPT'])
        port = lab.PORTS['coupon']
        require(port == self.data['coupon_port'], 'Unexpected redemption service port')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        if lab.SECOND_STACK:
            reference = json.loads(lab.OUTPUT.read_text(encoding='utf8'))
            verify_reference(reference, self.data)
            self.data['reference'] = reference
        self.dependencies()
        if lab.SECOND_STACK:
            require(self.data['durability'] == reference['durability'], 'Redemption durability changed')
        self.app_environment = self.application_environment()
        self.start_service('coupon', 'coupon', port, [])
        lab.until(lambda: lab.assignments(lab.fetch(port, 'prometheus'), GROUP) == [4, 4],
                  60, 'Unexpected redemption consumer assignment')
        for service in ('gateway', 'order', 'seckill'):
            lab.check_loopback(lab.PORTS[service])
        summary = self.kafka('topics', ['--describe', '--topic', TOPIC]).replace(' ', '')
        require('PartitionCount:8' in summary and 'ReplicationFactor:3' in summary, 'Wrong redemption topology')
        self.data['initial_offsets'] = initial_offsets(self.kafka('get-offsets', ['--topic', TOPIC]))
        total = 0
        for first, count in WAVES:
            self.wave(first, count, total)
            total += count
        self.wave(*WAVES[-1], total, replay=True)
        require(all(self.check(a, n, True) for a, n in WAVES), 'Final redemption recheck failed')
        verify_arm(self.data, suite, lab.SECOND_STACK)
        if lab.SECOND_STACK:
            self.data['comparison'] = {arm['arm']: comparison(arm) for arm in (reference, self.data)}
            print(json.dumps(self.data['comparison']), flush=True)
        self.data['passed'] = True
        self.phase('finished')


if __name__ == '__main__':
    with ExitStack() as stack:
        runner = Redemption(stack)
        try:
            runner.run()
        except Exception:
            runner.diagnostics()
            runner.save()
            raise
