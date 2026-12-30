import argparse
import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_claims as claims
import cloud_issuer_threads as issuer
import cloud_profile as profile


RATES = (100, 200, 400, 800, 1200, 1600)
BATCHES = (64, 128, 256)
CLIENT_LIMIT = 256
PARTITIONS = 8
TOPIC = 'coupon-issue-v2'
GROUP = TOPIC + '-group'
OPERATIONS = ('accepted', 'delivered', 'retry', 'dispatch_failed', 'cleanup_failed', 'recovery_error',
              'admission_overflow', 'admission_timeout', 'sentinel_rejected', 'conflict', 'shard_failed')
LOCAL_PREFIX = 'mall_coupon_issue_local_dispatch_'


def template_index(offset, buckets, templates):
    return offset // buckets % templates


def demands(count, buckets, templates):
    totals = [0] * templates
    for offset in range(count):
        totals[template_index(offset, buckets, templates)] += 1
    return totals


def kafka_offsets(raw):
    partitions = {}
    for line in raw.splitlines():
        fields = line.split()
        if fields[:2] != [GROUP, TOPIC]:
            continue
        lab.require(len(fields) >= 6 and fields[2].isdigit() and fields[4].isdigit(),
                    'Invalid coupon consumer offsets')
        partition, end = int(fields[2]), int(fields[4])
        lab.require(partition not in partitions and partition in range(PARTITIONS), 'Invalid coupon partition')
        current, lag = fields[3], fields[5]
        if current == lag == '-':
            partitions[partition] = dict(end=end, committed=None, lag=end)
        else:
            lab.require(current.isdigit() and lag.isdigit() and int(current) + int(lag) == end,
                        'Inconsistent coupon offset or lag')
            partitions[partition] = dict(end=end, committed=int(current), lag=int(lag))
    lab.require(len(partitions) == PARTITIONS, 'Incomplete coupon consumer offsets')
    return [partitions[index] for index in range(PARTITIONS)]


def metric(payload, name, *tags):
    value = lab.value(payload, name, *tags)
    lab.require(value is not None and value >= 0, 'Missing coupon metric ' + name)
    return value


def queues(payload, local):
    result = dict(admission_active=metric(payload, 'mall_coupon_issue_admission_active'),
                  admission_peak=metric(payload, 'mall_coupon_issue_admission_peak'),
                  publisher_depth=lab.value(payload, 'mall_coupon_issue_publisher_depth'),
                  pending_observed=lab.value(payload, 'mall_coupon_issue_pending'))
    if local:
        result.update(local_depth=metric(payload, LOCAL_PREFIX + 'depth'),
                      local_active=metric(payload, LOCAL_PREFIX + 'active'),
                      local_oldest_seconds=metric(payload, LOCAL_PREFIX + 'oldest_seconds'))
    return result


def idle(snapshot):
    return all(snapshot.get(key) in (None, 0) for key in ('admission_active', 'publisher_depth', 'local_depth', 'local_active'))


def counters(payload, local):
    values = {k: metric(payload, 'mall_coupon_issue_operations_total', f'outcome="{k}"') for k in OPERATIONS}
    for key in ('count', 'sum', 'max'):
        for phase in ('admission', 'delivery'):
            values[f'{phase}_batch_{key}'] = metric(payload, 'mall_coupon_issue_batch_size_' + key, f'phase="{phase}"')
        values[f'kafka_fetch_{key}'] = metric(payload, 'mall_coupon_issue_fetch_records_' + key)
        if local:
            values[f'local_batch_{key}'] = metric(payload, LOCAL_PREFIX + 'batch_' + key)
    if local:
        for worker in range(4):
            values[f'worker_{worker}'] = metric(payload, LOCAL_PREFIX + 'assigned_total', f'worker="{worker}"')
        for stage in ('decode', 'delivery', 'shutdown'):
            values['local_failure_' + stage] = metric(payload, LOCAL_PREFIX + 'failures_total', f'stage="{stage}"')
        for reason in ('full', 'stopping'):
            values['local_fallback_' + reason] = metric(payload, LOCAL_PREFIX + 'fallbacks_total', f'reason="{reason}"')
    return values


def audit(row, driver, first, parts, buckets):
    count = len(parts)
    planned = demands(row['planned'], buckets, count)
    receipts = driver['samples'] if driver else []
    sent = demands(len(receipts), buckets, count)
    acknowledged = [0] * count
    for i, sample in enumerate(receipts):
        if sample[3]:
            acknowledged[template_index(i, buckets, count)] += 1
    all_entries, summaries = [], []
    correct = True
    for index, (entries, inventory, bucket_rows, redis) in enumerate(parts):
        n = len(entries)
        all_entries.extend(entries)
        summaries.append(dict(index=index, planned=planned[index], launched=sent[index], acknowledged=acknowledged[index],
                              matched_wallet=n, inventory=inventory, bucket_counts=bucket_rows,
                              redis_stock=int(redis[0]) if redis and redis[0].isdigit() else None,
                              redis_claims=int(redis[1]) if len(redis) == 3 and redis[1].isdigit() else None,
                              redis_pending_keys=int(redis[2]) if len(redis) == 3 and redis[2].isdigit() else None))
        correct = (correct and inventory == [planned[index], n, n, n]
                   and claims.buckets_match(buckets, planned[index], entries, bucket_rows)
                   and redis == [str(planned[index] - n), str(n), '0']
                   and all(template_index(user - first, buckets, count) == index for user, *_ in entries))
    row['templates'] = summaries
    row['matched_wallet'] = len(all_entries)
    row['inventory_reconciled'] = correct
    if driver is None:
        return False
    matched = claims.reconcile(first, row, driver, all_entries)
    return correct and matched


def qualified(row, local):
    stats = row.get('delta', {})
    checked = row.get('audited') and row.get('idle_drained')
    full = row.get('planned') == row.get('launched') == row.get('accepted') == row.get('delivered')
    if not checked or not full or row.get('stop') or row.get('failures') or row.get('past_window_writes'):
        return False
    delivered = row['delivered']
    if not row.get('events_reconciled') or row.get('observer_errors') or row.get('delay_ms', 101) > 100:
        return False
    if row.get('kind') == 'fixed' and (min(row['within_500ms'], row['scheduled_within_500ms']) * 100 < 99 * row['planned']
                                      or row['tail_ms'] > 1000):
        return False
    if row['observed_writes'] != delivered or stats['accepted'] != delivered or stats['delivered'] != delivered:
        return False
    if any(stats[key] for key in OPERATIONS if key not in ('accepted', 'delivered')):
        return False
    if any(stats[key] for key in stats if key.startswith(('local_failure_', 'local_fallback_'))):
        return False
    if local:
        routed = [stats[f'worker_{worker}'] for worker in range(4)]
        return (sum(routed) == stats['local_batch_sum'] == delivered
                and stats['kafka_fetch_sum'] == row['kafka_produced'] == 0)
    return stats['kafka_fetch_sum'] >= delivered and row['kafka_produced'] >= delivered


class IssuanceProfile(lab.Runner):
    def __init__(self, stack, args):
        super().__init__(stack, 1, 'capacity')
        self.local = args.dispatch == 'local'
        self.args = args
        self.path = lab.OUTPUT.with_name(f'issuance-profile-{args.dispatch}-{args.buckets}-{args.batch}-{args.templates}.json')
        self.data.update(workload='issuance-profile', dispatch=args.dispatch, buckets=args.buckets, partitions=PARTITIONS,
                         batch=args.batch, templates=args.templates, client_limit=CLIENT_LIMIT, consumer_workers=2,
                         local_workers=4, local_capacity_per_worker=256, linger_ms=12, payment=False)
        self.measure_stages = True

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix('.tmp')
        temporary.write_text(json.dumps(self.data, indent=2, allow_nan=False) + '\n', encoding='utf8')
        temporary.replace(self.path)

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        options[options.index('--spring.profiles.active=dev')] = '--spring.profiles.active=dev,issuance'
        return options + [
            f'--mall.coupon.issue.batch-size={self.args.batch}',
            f'--mall.coupon.issue.batch-linger-ms={self.data["linger_ms"]}',
            f'--mall.coupon.issue.max-inflight={CLIENT_LIMIT}',
            f'--mall.sentinel.coupon-claim-max-concurrent={CLIENT_LIMIT}',
            f'--server.tomcat.threads.max={CLIENT_LIMIT}',
            f'--spring.kafka.consumer.max-poll-records={self.args.batch}',
            f'--mall.coupon.issue.local-dispatch.enabled={str(self.local).lower()}',
            f'--mall.coupon.issue.local-dispatch.batch-size={self.args.batch}',
            f'--mall.coupon.issue.local-dispatch.workers={self.data["local_workers"]}',
            f'--mall.coupon.issue.local-dispatch.capacity-per-worker={self.data["local_capacity_per_worker"]}',
        ]

    def launch(self):
        self.app_environment = self.application_environment()
        self.app_environment['KAFKA_CONCURRENCY'] = str(self.data['consumer_workers'])
        self.start_service('coupon', 'coupon', lab.PORTS['coupon'], [])
        self.phase('coupon publisher and consumer readiness')
        lab.until(self.ready, 60, 'Coupon publisher or consumer not ready')

    def ready(self):
        payload = self.payload()
        if lab.assignments(payload, GROUP) != [PARTITIONS // self.data['consumer_workers']] * self.data['consumer_workers']:
            return False
        depth = lab.value(payload, LOCAL_PREFIX + 'depth')
        if (depth is not None) != self.local:
            return False
        self.data['guards'] = dict(batch=metric(payload, 'mall_coupon_issue_batch_limit'),
                                   admission=metric(payload, 'mall_coupon_issue_admission_capacity'),
                                   sentinel=metric(payload, 'mall_coupon_claim_local_concurrency'),
                                   linger=metric(payload, 'mall_coupon_issue_batch_linger_ms'))
        lab.require(self.data['guards'] == dict(batch=self.args.batch, admission=CLIENT_LIMIT,
                                               sentinel=CLIENT_LIMIT, linger=self.data['linger_ms']),
                    'Coupon settings did not apply')
        return idle(queues(payload, self.local))

    def payload(self):
        self.check_apps()
        return lab.fetch(lab.PORTS['coupon'], 'prometheus')

    def offsets(self):
        raw = lab.execute(['docker', 'exec', self.name + '-1', '/opt/kafka/bin/kafka-consumer-groups.sh',
                           '--bootstrap-server', self.name + '-1:9094', '--describe', '--group', GROUP,
                           '--timeout', '7000'], timeout=15)
        return kafka_offsets(raw)

    def client_call(self, operation, first, rate, *ids, timeout):
        env = self.driver_environment()
        env.update(CLAIM_DIRECT='true', CLAIM_CAPACITY_RUN='true',
                   RUNNER_ENVIRONMENT=os.environ['RUNNER_ENVIRONMENT'], RUNNER_OS=os.environ['RUNNER_OS'])
        command = ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-issuance-profile.cjs', operation,
                   str(first), str(self.args.buckets), str(self.args.templates), str(rate), *ids]
        return json.loads(lab.execute(command, env, timeout=timeout))

    def commit_point(self):
        query = issuer.COMMIT_COUNTERS.decode('ascii')
        start = time.monotonic()
        fields = self.sql(query).split()
        lab.require(len(fields) == 11 and all(v.isascii() and v.isdigit() for v in fields), 'Invalid database observations')
        return (*map(int, fields), round((time.monotonic() - start) * 1000, 3))

    def progress(self, ids):
        selected = ','.join(ids)
        fields = self.sql(f'''SELECT COUNT(*),COUNT(delivered_at),COUNT(retry_at),
            (SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id IN ({selected}))
            FROM mall_coupon.coupon_claim_issue WHERE template_id IN ({selected})''').split()
        lab.require(len(fields) == 4 and all(v.isascii() and v.isdigit() for v in fields), 'Invalid ledger totals')
        return dict(zip(('issued', 'confirmed', 'retry_scheduled', 'wallet'), map(int, fields)))

    def credit_evidence(self, row, ids):
        selected = ','.join(ids)
        expected = row['matched_wallet']
        cutoff = time.monotonic() + 30
        while True:
            fields = self.sql(f'''SELECT COUNT(*),COUNT(i.credited_event_sent_at),COUNT(n.claim_id),
                COUNT(i.credited_event_due_at),COUNT(i.credited_event_lease_token)
                FROM mall_coupon.coupon_claim_issue i
                LEFT JOIN mall_coupon.coupon_credit_notice n
                  ON i.claim_id=n.claim_id AND i.template_id=n.template_id AND i.user_id=n.user_id
                WHERE i.template_id IN ({selected}) AND i.delivered_at IS NOT NULL''').split()
            lab.require(len(fields) == 5 and all(field.isdecimal() for field in fields), 'Invalid credit event evidence')
            evidence = list(map(int, fields))
            row['events'] = dict(zip(('confirmed', 'acknowledged', 'notices', 'due', 'leased'), evidence))
            if evidence == [expected, expected, expected, 0, 0]:
                count = self.sql(f'SELECT COUNT(*) FROM mall_coupon.coupon_credit_notice WHERE template_id IN ({selected})')
                return count == str(expected)
            if time.monotonic() >= cutoff:
                return False
            time.sleep(.5)

    def observe(self, row, start):
        try:
            sample = queues(self.payload(), self.local)
        except (OSError, RuntimeError, ValueError):
            row['observer_errors'] += 1
            return None
        row['queue_samples'].append(dict(elapsed_ms=round((time.monotonic() - start) * 1000, 3), **sample))
        return sample

    def drain(self, row, ids, start, receipts, ambiguous):
        begin = time.monotonic()
        previous = None
        while time.monotonic() - begin < 42:
            ledger = self.progress(ids)
            snapshot = self.observe(row, start)
            full = ledger['confirmed'] == ledger['wallet'] == ledger['issued'] >= receipts and not ledger['retry_scheduled']
            row['ledger'] = ledger
            if full and snapshot and idle(snapshot) and ledger == previous and (not ambiguous or time.monotonic() - begin >= 4):
                row['idle_drained'] = True
                break
            previous = ledger if full and snapshot and idle(snapshot) else None
            time.sleep(1)
        row['audit_wait_ms'] = round((time.monotonic() - begin) * 1000, 3)

    def stage(self, kind, rate, seconds):
        first = 800000000 if kind == 'smoke' else 800100000
        row = dict(kind=kind, rate=rate, seconds=seconds, planned=rate * seconds, audited=False,
                   idle_drained=False, qualified=False, observer_errors=0, queue_samples=[])
        self.data['stages'].append(row)
        self.phase(kind + ' issuance')
        try:
            self.measure(row, first)
        finally:
            samples = row['queue_samples']
            row['queue_max'] = {key: max((sample[key] for sample in samples if sample.get(key) is not None), default=None)
                                for key in samples[0] if key != 'elapsed_ms'} if samples else {}
            self.save()
            compact = {key: value for key, value in row.items() if key != 'queue_samples'}
            compact.update(dispatch=self.args.dispatch, buckets=self.args.buckets, batch=self.args.batch,
                           template_count=self.args.templates, revision=self.data['revision'])
            print('issuance-result ' + json.dumps(compact, separators=(',', ':'), allow_nan=False), flush=True)
        lab.require(row['qualified'], 'Issuance stage missed its accounting or path checks')

    def measure(self, row, first):
        rate, seconds = row['rate'], row['seconds']
        ids = self.client_call('setup', first, rate, timeout=35)
        lab.require(isinstance(ids, list) and len(ids) == self.args.templates
                    and all(isinstance(value, str) and re.fullmatch('[1-9][0-9]{0,18}', value)
                            and int(value) < 2**63 for value in ids)
                    and len(set(ids)) == len(ids),
                    'Invalid profile template layout')
        initial_offsets = self.offsets()
        before = self.payload()
        initial_counts = counters(before, self.local)
        commit_start = self.commit_point()
        ticks = lab.cpu_ticks()
        server_cpu = profile.cpu_snapshot(self.pids)
        tcp = issuer.observe_tcp()
        start = time.monotonic()
        driver = None
        with ThreadPoolExecutor(max_workers=1) as pool:
            job = pool.submit(self.client_call, 'send', first, rate, *ids, timeout=seconds + 15)
            while True:
                try:
                    driver = job.result(timeout=1)
                    break
                except FutureTimeout:
                    self.observe(row, start)
                except (RuntimeError, ValueError, OSError, subprocess.TimeoutExpired) as error:
                    row['client_error'] = type(error).__name__
                    break
        row['send_observation_ms'] = round((time.monotonic() - start) * 1000, 3)
        row['cpu_busy_pct'] = lab.busy_pct(ticks, lab.cpu_ticks())
        row['process_cpu_cores'] = profile.core_delta(server_cpu, profile.cpu_snapshot(self.pids))
        row['host_tcp_delta'] = issuer.tcp_delta(tcp, issuer.observe_tcp())
        receipts = 0
        if driver is not None:
            receipts = sum(sample[3] is not None for sample in driver['samples'])
            row.update({k: driver[k] for k in ('peak', 'delay_ms', 'stop', 'failures', 'transport', 'stop_at', 'client_cpu_cores')})
            row.update(launched=len(driver['samples']), acknowledged=receipts, client_limit=driver['client_limit'],
                       observed_writes=driver['observed_writes'], past_window_writes=driver['past_window_writes'])
            lab.require(row['client_limit'] == CLIENT_LIMIT and 0 <= row['peak'] <= CLIENT_LIMIT
                        and all(0 <= sent < seconds * 1000 and sent <= completed
                                for _, sent, completed, _ in driver['samples']), 'Unexpected load boundary')
        self.drain(row, ids, start, receipts, driver is None or bool(row.get('failures')))
        parts = [claims.ClaimRunner.template_evidence(self, int(value)) for value in ids]
        row['audited'] = audit(row, driver, first, parts, self.args.buckets)
        row['events_reconciled'] = self.credit_evidence(row, ids)
        last = self.payload()
        final_counts = counters(last, self.local)
        row['delta'] = {k: final_counts[k] - v for k, v in initial_counts.items() if not k.endswith('_max')}
        row['batch_recent_max'] = {k: final_counts[k] for k in final_counts if k.endswith('_max')}
        lab.require(all(value >= 0 for value in row['delta'].values()), 'Coupon counter reset')
        row['timers'] = profile.timer_delta(profile.timer_snapshot(before), profile.timer_snapshot(last))
        commit_end = self.commit_point()
        row['database'] = issuer.commit_intervals([(commit_start[0], {'commits': commit_start}),
                                                    (commit_end[0], {'commits': commit_end})],
                                                   commit_start[0], commit_end[0])
        row['kafka_before'] = initial_offsets
        row['kafka_after'] = self.offsets()
        if row['idle_drained'] and any(item['lag'] for item in row['kafka_after']):
            row['kafka_after'] = self.offsets()
        produced = [b['end'] - a['end'] for a, b in zip(initial_offsets, row['kafka_after'])]
        lab.require(min(produced) >= 0, 'Coupon topic offset reset')
        row['kafka_produced'] = sum(produced)
        row['idle_drained'] = (row['idle_drained'] and idle(queues(self.payload(), self.local))
                               and all(not item['lag'] for item in row['kafka_after']))
        row['qualified'] = qualified(row, self.local)

    def run(self):
        self.phase('issuance listener preflight')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        ports = (lab.PORTS['coupon'], lab.MYSQL_PORT, lab.REDIS_PORT, *lab.BROKER_PORTS)
        lab.check_lab_ports(ports, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        self.stage('smoke', 10, 15)
        if self.args.rate:
            self.stage('fixed', self.args.rate, 30)
        self.phase('drained')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dispatch', choices=('kafka', 'local'), required=True)
    parser.add_argument('--buckets', type=int, choices=(1, 4), default=1)
    parser.add_argument('--batch', type=int, choices=BATCHES, default=64)
    parser.add_argument('--templates', type=int, choices=(1, 4), default=1)
    parser.add_argument('--rate', type=int, choices=RATES)
    args = parser.parse_args()
    lab.check_host()
    lab.require(not os.environ.get('DOCKER_CONTEXT'), 'Requires the runner-local Docker context')
    lab.require(os.environ.get('CHECKOUT_SECOND_STACK', 'false') == 'false', 'Only the primary isolated stack is allowed')
    runner = None
    try:
        with ExitStack() as stack:
            runner = IssuanceProfile(stack, args)
            try:
                runner.run()
            except Exception:
                runner.diagnostics()
                raise
    except Exception as error:
        print('Issuance profile failed during', runner.data['phase'] if runner else 'initialization',
              type(error).__name__, str(error)[:140] if isinstance(error, RuntimeError) else '', flush=True)
        return 1
    runner.data['passed'] = True
    runner.phase('finished')
    return 0


if __name__ == '__main__':
    sys.exit(main())
