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
        return super().service_options(service, name, port) + [
            '--spring.kafka.listener.concurrency=2', '--mall.kafka.topic.partitions=8',
            '--spring.datasource.hikari.data-source-properties[useLocalSessionState]=true']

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
                (SELECT received FROM mall_coupon.coupon_template WHERE id={first})
            FROM mall_coupon.coupon_settlement s
              JOIN mall_coupon.user_coupon w ON s.user_id=w.user_id AND s.user_coupon_id=w.id
                AND s.order_id=w.order_id AND s.template_id=w.template_id
            WHERE s.template_id={first} AND w.user_id BETWEEN {first} AND {first+count-1}
              AND w.id=w.user_id+10000000 AND s.id=w.user_id AND s.order_id=CAST(w.user_id AS CHAR)
              AND s.order_amount=1.00 AND s.pay_amount=0.90 AND s.discount_amount=0.10 AND {condition}
        """)
        return list(map(int, actual.split())) == [count]*5

    def mutations(self):
        lines = self.sql("""
            SELECT OBJECT_NAME,COUNT_UPDATE FROM performance_schema.table_io_waits_summary_by_table
            WHERE OBJECT_SCHEMA='mall_coupon' AND OBJECT_NAME IN ('coupon_settlement','user_coupon')
        """)
        counts = {k: int(v) for k, v in (line.split() for line in lines.splitlines())}
        require(set(counts) == {'coupon_settlement', 'user_coupon'}, 'Missing row mutation counters')
        return counts

    def wave(self, first, count, previous, replay=False):
        if not replay:
            self.prepare(first, count)
        n = REPLAY if replay else count
        body = messages(first, n)
        row = dict(sent=n, replay=replay, audited=False)
        self.data['stages'].append(row)
        self.phase('redemption replay' if replay else 'redeem ' + str(count))
        before = self.mutations()
        sql = profile.statement_snapshot(self.sql)
        points = row['points'] = [] if replay else [[0, 0]]
        start = time.monotonic()
        with ThreadPoolExecutor(max_workers=1) as executor:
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
            row['middle'] = drain.progress_window(points, count)
            row['feed_to_visible_tps'] = round(1000*count/points[-1][0], 3)
        row['sql'] = profile.statement_delta(sql, profile.statement_snapshot(self.sql))
        lab.until(lambda: drain.synced(self.kafka('consumer-groups', ['--describe', '--group', GROUP]),
                                      previous+n, GROUP, TOPIC), 50, 'Unconfirmed redemption offsets')
        row['committed_offsets'] = previous+n
        require(self.check(first, count, True), 'Incomplete or mismatched redemption')
        row['mutations'] = {k: v-before[k] for k, v in self.mutations().items()}
        require(all(v == (0 if replay else n) for v in row['mutations'].values()), 'Unexpected wallet or settlement writes')
        row['audited'] = True
        self.save()

    def run(self):
        lab.check_host()
        require(os.getenv('MODE') == os.getenv('SUITE') == 'component-redemption' and not lab.SECOND_STACK
                and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Isolated redemption required')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.app_environment = self.application_environment()
        port = lab.PORTS['coupon']
        self.start_service('coupon', 'coupon', port, [])
        lab.until(lambda: lab.assignments(lab.fetch(port, 'prometheus'), GROUP) == [4, 4],
                  60, 'Unexpected redemption consumer assignment')
        for service in ('gateway', 'order', 'seckill'):
            lab.check_loopback(lab.PORTS[service])
        summary = self.kafka('topics', ['--describe', '--topic', TOPIC]).replace(' ', '')
        require('PartitionCount:8' in summary and 'ReplicationFactor:3' in summary, 'Wrong redemption topology')
        total = 0
        for first, count in WAVES:
            self.wave(first, count, total)
            total += count
        self.wave(*WAVES[-1], total, replay=True)
        require(all(self.check(a,n,True) for a,n in WAVES), 'Final redemption recheck failed')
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
