import argparse
import collections
import json
import os
import select
import subprocess
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_claims as claims
import cloud_profile as profile


def options(base, service, name, port, replicas):
    lab.require(replicas in (1, 2), 'Expected one or two issuers')
    flags = [v for v in base if not v.startswith('--server.port=')]
    if service == 'gateway':
        lab.require(name == 'gateway' and port == lab.PORTS['gateway'], 'Unknown gateway')
        flags.extend(['--spring.cloud.loadbalancer.configurations=health-check',
                      '--spring.cloud.loadbalancer.health-check.path.default=/actuator/health/readiness',
                      '--spring.cloud.loadbalancer.health-check.interval=1s',
                      '--spring.cloud.loadbalancer.health-check.refetch-instances=true',
                      '--spring.cloud.loadbalancer.health-check.refetch-instances-interval=2s',
                      '--spring.cloud.loadbalancer.health-check.update-results-list=false',
                      '--spring.cloud.loadbalancer.eager-load.clients[0]=mall-coupon-service'])
        if replicas == 2:
            flags.append('--spring.cloud.discovery.client.simple.instances.mall-coupon-service[1].uri='
                         + f'http://127.0.0.1:{lab.PEER_PORT}')
    else:
        nodes = {'coupon': (lab.PORTS['coupon'], 1)}
        if replicas == 2:
            nodes.update(peer=(lab.PEER_PORT, 2), returned=(lab.PEER_PORT, 3))
        lab.require(service == 'coupon' and name in nodes and port == nodes[name][0], 'Unknown issuer')
        flags = [v for v in flags if not v.startswith('--spring.datasource.hikari.maximum-pool-size=')]
        flags.extend(['--server.shutdown=graceful', '--spring.lifecycle.timeout-per-shutdown-phase=20s',
                      '--management.endpoint.health.probes.enabled=true', '--mall.coupon.issue.batch-size=64',
                      f'--mall.worker-id={nodes[name][1]}',
                      f'--spring.datasource.hikari.maximum-pool-size={16 // replicas}',
                      f'--spring.kafka.listener.concurrency={2 // replicas}'])
    return flags + [f'--server.port={port}']


def issuer_state(text):
    return dict(assigned=lab.assignments(text, 'coupon-issue-v2-group'),
                capacity=lab.value(text, 'mall_coupon_issue_admission_capacity'),
                sentinel=lab.value(text, 'mall_coupon_claim_local_concurrency'),
                connections=lab.value(text, 'hikaricp_connections_max'))


def validate_members(members, replicas):
    if len(members) not in (1, replicas):
        return False
    workers = 2 // replicas
    share = 8 // (workers * len(members))
    return all(node == dict(assigned=[share] * workers, capacity=128, sentinel=128, connections=16 // replicas)
               for node in members)


def verify_route(row, names):
    counts = [row['delta']['routed_' + name] for name in names]
    lab.require(all(count >= 0 for count in counts) and sum(counts) == row['delivered'],
                'Issuer registrations differ from durable credit count')
    if row['qualified'] or row['kind'] == 'warmup':
        lab.require(row['quota_headers'] == row['accepted'], 'Missing gateway quota evidence')
        lab.require(all(count > 0 for count in counts), 'Healthy member never issued a coupon')
    row['routed'] = dict(zip(names, counts))


def recovered(observation):
    return (observation['seen'] >= 10 and observation['elapsed_ms'] >= 29000
            and 5 <= observation['consecutive'] <= observation['seen'] - observation['failures']
            and 0 <= observation['failures'] < observation['seen'])


def partition_counter(payload, mode):
    enabled = lab.value(payload, 'mall_coupon_issue_partition_enabled')
    count = lab.value(payload, 'mall_coupon_issue_partition_routed_total')
    if mode == 'bucket':
        lab.require(enabled == 1 and count is not None and count >= 0, 'Bucket partition routing unavailable')
        return count
    lab.require(enabled is None and count is None, 'Unexpected producer routing')
    return 0


def sample_waits(stop, sql):
    total = collections.Counter()
    samples = 0
    active = 0
    while not stop.wait(1):
        edges = profile.lock_wait_snapshot(sql)
        samples += 1
        if edges:
            active += 1
            total.update(edges)
    return dict(samples=samples, with_waits=active, edges=dict(total))


class Replicas(claims.ClaimRunner):
    def __init__(self, stack, variant, buckets=None, partitioning=None):
        lab.require(partitioning is None or (variant == 'twin' and buckets == 8 and partitioning in ('native', 'bucket')),
                    'Routing comparison requires two instances and eight buckets')
        lab.require(buckets is None or (variant == 'twin' and buckets in (1, 8)), 'Expected a paired issuer layout')
        super().__init__(stack, buckets or 1, 2, False, 0, 75, None, 0, 'standard')
        self.trace_locks = buckets is not None
        self.replicas = 1 if variant == 'single' else 2
        self.members = {'coupon': lab.PORTS['coupon']}
        self.data.update(variant='issuers-' + variant, issuer_replicas=self.replicas, worker_ids=[1],
                         connections_per_instance=16 // self.replicas, batch_size=64)
        if self.trace_locks:
            self.data['variant'] = 'stripes-' + str(buckets)
        self.partitioning = partitioning
        self.data['partitioning'] = partitioning
        if partitioning:
            self.data['variant'] = 'routing-' + partitioning
        self.first_stage = None
        self.issuer_environment = None

    def service_options(self, service, name, port):
        base = super().service_options(service, name, port)
        selected = options(base, service, name, port, self.replicas)
        if service == 'coupon' and self.partitioning == 'bucket':
            selected.append('--mall.coupon.issue.partition-by-bucket=true')
        return selected

    def start_service(self, service, name, port, recording):
        if name == 'coupon':
            self.issuer_environment = self.app_environment.copy()
        super().start_service(service, name, port, recording)
        if name == 'coupon' and self.replicas == 2:
            self.add_peer('peer', 2)

    def add_peer(self, name, worker):
        lab.require(self.issuer_environment is not None, 'Primary issuer configuration missing')
        self.members[name] = lab.PEER_PORT
        self.data['worker_ids'].append(worker)
        previous = self.app_environment
        try:
            self.app_environment = self.issuer_environment.copy()
            super().start_service('coupon', name, lab.PEER_PORT, [])
        finally:
            self.app_environment = previous

    def ready(self):
        self.check_apps()
        gateway = lab.fetch(lab.PORTS['gateway'], 'prometheus')
        self.data['enforced'] = lab.value(gateway, 'mall_gateway_adaptive_enforcing', 'route="coupon-claim"')
        payloads = {name: lab.fetch(port, 'prometheus') for name, port in self.members.items()}
        if self.partitioning == 'bucket':
            if any(lab.value(p, 'mall_coupon_issue_partition_enabled') != 1 for p in payloads.values()):
                return False
        states = {k: issuer_state(payload) for k, payload in payloads.items()}
        self.data['membership'] = states
        return self.data['enforced'] == 1 and validate_members(list(states.values()), self.replicas)

    def issuer_counters(self, coupon):
        counts = super().issuer_counters(coupon)
        if self.partitioning:
            counts['partitioned'] = partition_counter(coupon, self.partitioning)
        return counts

    def metrics(self):
        counts, timers, sql, limit, gw = super().metrics()
        counts['routed_coupon'] = counts['accepted']
        for name, port in self.members.items():
            if name == 'coupon':
                continue
            payload = lab.fetch(port, 'prometheus')
            extra = self.issuer_counters(payload)
            counts['routed_' + name] = extra['accepted']
            for key, value in extra.items():
                lab.require(value is not None and counts.get(key) is not None, 'Missing peer metric')
                counts[key] += value
            for key, series in profile.timer_snapshot(payload).items():
                shared = timers.setdefault(key, {})
                for kind, value in series.items():
                    shared[kind] = shared.get(kind, 0) + value
        return counts, timers, sql, limit, gw

    def audit_claims(self, row, first, driver, template):
        if self.first_stage is None and self.data['variant'] == 'issuers-handoff':
            self.first_stage = (row, first, driver, template)
        return super().audit_claims(row, first, driver, template)

    def issue_traffic(self, row, first, rate, seconds):
        if not self.trace_locks or row['kind'] == 'warmup':
            return super().issue_traffic(row, first, rate, seconds)
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            observer = pool.submit(sample_waits, stop, self.sql)
            try:
                return super().issue_traffic(row, first, rate, seconds)
            finally:
                stop.set()
                row['lock_samples'] = observer.result(timeout=55)

    def stage(self, kind, rate, seconds):
        lab.require(self.ready(), 'Coupon assignments changed before stage')
        result = super().stage(kind, rate, seconds)
        row = self.data['stages'][-1]
        row['membership'] = self.data['membership']
        verify_route(row, list(self.members))
        if self.partitioning == 'bucket':
            lab.require(row['delta']['partitioned'] == row['delivered'] and row['delta']['dispatch_failed'] == 0,
                        'Primary sends did not use bucket routing')
        if result and self.trace_locks and kind != 'warmup':
            lab.require(row['lock_samples']['samples'] >= seconds // 2, 'Insufficient database lock observations')
        lab.require(self.ready() and self.data['membership'] == row['membership'], 'Issuer disappeared during stage')
        self.save()
        return result

    def withdraw_peer(self, peer):
        peer.terminate()
        return peer.wait(timeout=40)

    def observe_exit(self, command, env, sample):
        with tempfile.TemporaryFile() as data:
            data.write(json.dumps(dict(sample, observe=True)).encode())
            data.seek(0)
            with subprocess.Popen(command, env=env, stdin=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True) as observer:
                try:
                    ready, _, _ = select.select([observer.stdout], [], [], 10)
                    lab.require(ready and observer.stdout.readline().strip() == 'ready', 'Receipt observer not ready')
                    peer = self.apps['peer']
                    started = time.monotonic()
                    code = self.withdraw_peer(peer)
                    elapsed = round(1000 * (time.monotonic() - started), 3)
                    lab.require(code in (0, 143, -15), 'Issuer was not withdrawn normally')
                    self.apps.pop('peer')
                    self.pids.pop('peer')
                    self.members.pop('peer')
                    output, _ = observer.communicate(timeout=40)
                    lab.require(observer.returncode == 0, 'Receipt observer failed')
                    observation = json.loads(output)
                finally:
                    lab.stop_app(observer)
        self.data['withdrawal'] = dict(observation, shutdown_ms=elapsed, uninterrupted=observation['failures'] == 0,
                                       recovered=recovered(observation))
        self.save()
        lab.require(recovered(observation) and elapsed + 1000 < observation['elapsed_ms'], 'Receipt reads did not recover')

    def exercise_handoff(self):
        lab.require(self.first_stage is not None, 'No durable receipt set')
        row, _, driver, template = self.first_stage
        sample = dict(template=str(template), rows=[[s[0], s[3]] for s in driver['samples'][:8]])
        command = ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-issuer-replay.cjs']
        env = dict(self.driver_environment(), RUNNER_ENVIRONMENT=os.environ['RUNNER_ENVIRONMENT'])
        self.phase('reading receipts while peer withdraws')
        self.observe_exit(command, env, sample)
        for state in ('survivor', 'rejoined'):
            self.phase(state)
            if state == 'rejoined':
                self.add_peer('returned', 3)
            lab.until(self.ready, 60, 'Issuer assignment did not settle')
            time.sleep(4)
            result = json.loads(lab.execute(command, env, data=json.dumps(sample), timeout=15))
            lab.require(result == dict(matched=8), 'Replay lost original receipt')
            self.data[state + '_matches'] = result['matched']
            lab.require(super().audit_claims(*self.first_stage), 'Original accounts changed after retries')
            lab.require(self.stage(state, 10, 15), 'New buyers did not meet delivery objective after handoff')
        lab.require(row['audited'] and self.data['withdrawal']['failures'] == 0, 'Receipt interruption during withdrawal')

    def run(self):
        self.phase('issuer replica preflight')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        self.stage('warmup', 10, 60)
        warm = self.data['stages'][0]
        lab.require(not warm['stop'] and warm['delivered'] == warm['planned'], 'Issuer warmup failed')
        if self.data['variant'] == 'issuers-handoff':
            self.exercise_handoff()
        else:
            rates = (25, 50, 100, 200, 400, 600, 800, 1000, 1200, 1600)
            self.data['confirmed_rate'] = claims.direct_capacity(self.measure_direct, rates=rates)
            lab.require(self.data['confirmed_rate'] is not None, 'No verified protected rate')
        self.data['passed'] = True
        self.phase('finished')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--layout', required=True, choices=('single', 'twin', 'handoff'))
    parser.add_argument('--buckets', type=int, choices=(1, 8))
    parser.add_argument('--partitioning', choices=('native', 'bucket'))
    args = parser.parse_args()
    lab.check_host()
    with ExitStack() as stack:
        runner = Replicas(stack, args.layout, args.buckets, args.partitioning)
        try:
            runner.run()
        except Exception as error:
            runner.diagnostics()
            print('Replica test stopped during', runner.data['phase'], type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            raise SystemExit(1)
        finally:
            claims.publish_summary(runner.data)


if __name__ == '__main__':
    main()
