import argparse
import json
import math
import re
import sys
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_profile as profile

RATES = (10, 25, 50, 100, 200, 400, 800, 1600)


def quantiles(values):
    if not values:
        return {}
    values = sorted(values)
    return {f'p{p}': round(values[math.ceil(len(values) * p / 100) - 1], 3) for p in (50, 95, 99, 100)}


def reconcile(first, row, driver, entries):
    samples = driver['samples']
    receipts = {user: key for user, _, _, key in samples if key}
    by_user = {user: issued for user, issued, _, _ in entries}
    if len(by_user) != len(entries) or len(receipts) != len(set(receipts.values())):
        return False
    if [r[0] for r in samples] != list(range(first, first + len(samples))) or len(samples) > row['planned']:
        return False
    if len(receipts) + sum(driver['failures'].values()) != len(samples):
        return False
    if any(user < first or user >= first + len(samples) or delivered < accepted
           for user, _, accepted, delivered in entries):
        return False
    if any(by_user.get(user) != int(key) for user, key in receipts.items()):
        return False
    start = driver['epoch']
    window = row['seconds'] * 1000
    lower, upper = 5000, window - 1000
    span = (upper - lower) / 1000
    confirmed = [d - start for _, _, _, d in entries]
    elapsed = max([window, *confirmed, *[s[2] for s in samples]])
    posted = [d - start - samples[user - first][1] for user, _, _, d in entries]
    if any(ms < -2 for ms in posted):
        return False
    row.update(accepted=len(receipts), delivered=len(entries), unacknowledged=len(entries) - len(receipts),
               http_ms=quantiles([end - sent for _, sent, end, key in samples if key]),
               register_to_confirm_ms=quantiles([d - a for _, _, a, d in entries]),
               send_to_confirm_ms=quantiles(posted), within_500ms=sum(ms <= 500 for ms in posted),
               tail_ms=round(elapsed - window, 3),
               window_accepts=sum(lower <= end < upper and key is not None for _, _, end, key in samples),
               window_deliveries=sum(lower <= t < upper for t in confirmed),
               window_calls=sum(lower <= end < upper for _, _, end, _ in samples),
               middle_seconds=span, pending_at_end=sum(t >= window for t in confirmed))
    if not driver['stop'] and len(receipts) == row['planned']:
        row.update(accepted_tps=round(row['window_accepts'] / span, 3),
                   delivered_tps=round(row['window_deliveries'] / span, 3),
                   http_qps=round(row['window_calls'] / span, 3),
                   including_tail_tps=round(len(entries) * 1000 / elapsed, 3))
    return True


def buckets_match(width, total, entries, buckets):
    if width == 1:
        return not buckets
    demand = [0] * width
    for user, *_ in entries:
        demand[user % width] += 1
    return (len(buckets) == width and sum(r[1] for r in buckets) == total
            and all(k == index and quota >= issued and issued == credited == demand[k]
                    for index, (k, quota, issued, credited) in enumerate(buckets)))


def qualified(row):
    return (row['audited'] and not row['stop'] and not row['failures']
            and row['launched'] == row['accepted'] == row['delivered'] == row['planned']
            and row['within_500ms'] * 100 >= 99 * row['planned'])


class ClaimRunner(lab.Runner):
    def __init__(self, stack, buckets, workers):
        super().__init__(stack, buckets, 'capacity')
        self.measure_stages = True
        self.data.update(workload='claims', partitions=8, coupon_pool=16, inflight_limit=256,
                         issue_workers=workers, second_stack=lab.SECOND_STACK)

    def save(self):
        path = lab.OUTPUT.with_name('claims-' + str(self.data['issue_workers']) + '.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.data, indent=2, allow_nan=False), encoding='utf8')

    def launch(self):
        self.app_environment = self.application_environment()
        self.app_environment['GATEWAY_ADAPTIVE_KAFKA_ENABLED'] = 'false'
        self.app_environment['KAFKA_CONCURRENCY'] = str(self.data['issue_workers'])
        for service in ('coupon', 'gateway'):
            self.start_service(service, service, lab.PORTS[service], [])
        self.phase('claim guards')
        lab.until(self.ready, 60, 'Coupon admission controls unavailable')

    def ready(self):
        self.check_apps()
        gw = lab.fetch(lab.PORTS['gateway'], 'prometheus')
        coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        self.data['guards'] = dict(
            enforced=lab.value(gw, 'mall_gateway_adaptive_enforcing', 'route="coupon-claim"'),
            concurrency=lab.value(coupon, 'mall_coupon_claim_local_concurrency'))
        workers = self.data['issue_workers']
        self.data['assignment'] = lab.assignments(coupon, 'coupon-issue-v2-group')
        return (self.data['guards'] == dict(enforced=1, concurrency=128)
                and self.data['assignment'] == [8 // workers] * workers)

    def metrics(self):
        gw = lab.fetch(lab.PORTS['gateway'], 'prometheus')
        coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        values = self.sql("SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits',"
                          "'Innodb_row_lock_time','Innodb_data_written','Innodb_deadlocks')")
        counts = {line.split()[0]: int(line.split()[1]) for line in values.splitlines()}
        for key in ('accepted', 'delivered', 'conflict', 'dispatch_failed', 'sentinel_rejected', 'admission_overflow',
                    'admission_timeout', 'admission_split', 'retry', 'shard_failed', 'cleanup_failed'):
            counts[key] = lab.value(coupon, 'mall_coupon_issue_operations_total', f'outcome="{key}"')
        counts['gateway_rejected'] = lab.value(gw, 'mall_gateway_adaptive_rejected_total',
                                               'route="coupon-claim"', 'reason="concurrency"')
        for phase in ('admission', 'delivery'):
            for kind in ('sum', 'count'):
                counts[phase + '_' + kind] = lab.value(coupon, 'mall_coupon_issue_batch_size_' + kind, f'phase="{phase}"')
        return (counts, profile.timer_snapshot(coupon), profile.statement_snapshot(self.sql),
                lab.value(gw, 'mall_gateway_adaptive_limit', 'route="coupon-claim"'))

    def drain(self, template, expected):
        def complete():
            self.check_apps()
            numbers = self.sql(f"""
                SELECT COUNT(*), COUNT(delivered_at) FROM mall_coupon.coupon_claim_issue
                WHERE template_id={template}
            """)
            issued, done = map(int, numbers.split())
            return issued >= expected and done == issued
        lab.until(complete, 42, 'Unsettled issuance')

    def audit_claims(self, row, first, driver, template):
        details = self.sql(f"""
            SELECT i.user_id,i.claim_id,CAST(UNIX_TIMESTAMP(i.accepted_at)*1000 AS SIGNED),
                   CAST(UNIX_TIMESTAMP(i.delivered_at)*1000 AS SIGNED)
            FROM mall_coupon.coupon_claim_issue i JOIN mall_coupon.user_coupon w
            ON w.template_id=i.template_id AND w.id=i.claim_id AND w.user_id=i.user_id
            WHERE i.template_id={template} AND i.user_ordinal=1 AND i.retry_at IS NULL
            AND i.request_key=CONCAT('issue-',i.user_id) AND w.status=0 AND w.order_id IS NULL
        """)
        entries = [list(map(int, line.split())) for line in details.splitlines()]
        inventory = list(map(int, self.sql(f"""
            SELECT total, received, (SELECT COUNT(*) FROM mall_coupon.coupon_claim_issue WHERE template_id={template}),
                   (SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={template})
            FROM mall_coupon.coupon_template WHERE id={template}
        """).split()))
        rows = self.sql(f"""
            SELECT bucket_id,quota,issued,confirmed FROM mall_coupon.coupon_template_bucket
            WHERE template_id={template} ORDER BY bucket_id
        """)
        buckets = [list(map(int, line.split())) for line in rows.splitlines()]
        prefix = 'coupon:{' + str(template) + '}:'
        redis = lab.execute(['docker', 'exec', self.redis, 'redis-cli', '--raw', 'EVAL',
                             "return {redis.call('GET',KEYS[1]) or 'missing',redis.call('HLEN',KEYS[2]),"
                             "redis.call('EXISTS',KEYS[3],KEYS[4],KEYS[5])}", '5',
                             *[prefix + k for k in ('stock', 'claims', 'claim:payloads', 'claim:requests', 'claim:due')]])
        row.update(inventory=inventory, redis=redis.splitlines(), bucket_counts=buckets)
        return (reconcile(first, row, driver, entries) and inventory == [row['planned'], *([len(entries)] * 3)]
                and buckets_match(self.lanes, row['planned'], entries, buckets)
                and row['redis'] == [str(row['planned'] - len(entries)), str(len(entries)), '0'])

    def stage(self, kind, rate, seconds):
        index = len(self.data['stages'])
        first = 800000000 + 100000 * index
        self.phase(f'{kind} {rate}/s for {seconds}s')
        row = dict(kind=kind, rate=rate, seconds=seconds, planned=rate * seconds, audited=False, qualified=False)
        self.data['stages'].append(row)
        self.save()
        before, timers, statements, limit = self.metrics()
        cpu, processes = lab.cpu_ticks(), profile.cpu_snapshot(self.pids)
        raw = lab.execute(['taskset', '-c', self.client, 'node', 'perf/chain/cloud-claims.cjs', str(first),
                           str(rate), str(seconds)], self.driver_environment(), timeout=seconds + 25)
        driver = json.loads(raw)
        row.update({k: driver[k] for k in ('peak', 'delay_ms', 'stop', 'failures')})
        row.update(launched=len(driver['samples']), cpu=lab.busy_pct(cpu, lab.cpu_ticks()),
                   cores=profile.core_delta(processes, profile.cpu_snapshot(self.pids)))
        self.save()
        lab.require(re.fullmatch(r'[1-9]\d{0,18}', driver['template']), 'Invalid coupon template')
        template = int(driver['template'])
        if row['stop']:
            time.sleep(3)
        self.drain(template, sum(1 for r in driver['samples'] if r[3]))
        after, finish, end, last = self.metrics()
        row['gateway_limits'] = [limit, last]
        row['delta'] = {k: round(after[k] - v, 3) for k, v in before.items() if v is not None and after[k] is not None}
        row['timers'] = profile.timer_delta(timers, finish)
        row['sql'] = profile.statement_delta(statements, end)
        row['audited'] = self.audit_claims(row, first, driver, template)
        row['qualified'] = qualified(row)
        self.save()
        print(json.dumps({k: v for k, v in row.items() if k not in ('timers', 'sql')}), flush=True)
        lab.require(row['audited'], 'Coupon accounting mismatch')
        return row['qualified']

    def run(self):
        self.phase('claims listener preflight')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        self.stage('warmup', 10, 15)
        warm = self.data['stages'][0]
        lab.require(not warm['stop'] and warm['delivered'] == warm['planned'], 'Warmup failed')
        self.data['confirmed_rate'] = confirm_capacity(self.stage)
        self.data['passed'] = self.data['confirmed_rate'] is not None
        self.phase('finished')
        lab.require(self.data['passed'], 'No repeated issuance rate met the delivery objective')


def confirm_capacity(stage, pause=time.sleep):
    passed = []
    for rate in RATES:
        if not stage('probe', rate, 30):
            break
        passed.append(rate)
    for rate in reversed(passed[-2:]):
        pause(6)
        if stage('repeat', rate, 60):
            return rate
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--buckets', type=int, choices=(1, 8), required=True)
    parser.add_argument('--workers', type=int, choices=(1, 2), required=True)
    args = parser.parse_args()
    lab.check_host()
    lab.require(lab.SECOND_STACK == (args.workers == 1), 'Unexpected port set')
    with ExitStack() as stack:
        runner = ClaimRunner(stack, args.buckets, args.workers)
        try:
            runner.run()
        except Exception as error:
            runner.diagnostics()
            print('Failure during', runner.data.get('phase'), type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)


if __name__ == '__main__':
    main()
