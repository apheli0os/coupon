import argparse
import base64
import collections
import json
import math
import os
import platform
import re
import secrets
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import ExitStack
from pathlib import Path

import cloud_profile as profile


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / 'target' / 'checkout-cloud.json'
TOPIC = 'seckill-kafka-durable-v1'
GROUP = 'order-kafka-durable-v1-group'


def listener_ports(second):
    offset = 1000 if second else 0
    services = {'order': 23183, 'seckill': 23182, 'coupon': 23181, 'gateway': 23180}
    return ({service: port + offset for service, port in services.items()},
            23184 + offset, 23406 + offset, 23479 + offset, tuple(port + offset for port in (23491, 23492, 23493)))


SECOND_STACK = os.environ.get('CHECKOUT_SECOND_STACK') == 'true'
PORTS, PEER_PORT, MYSQL_PORT, REDIS_PORT, BROKER_PORTS = listener_ports(SECOND_STACK)
ORDER_DRAIN_MS = 3500
LAB_PORTS = (*PORTS.values(), PEER_PORT, MYSQL_PORT, REDIS_PORT, *BROKER_PORTS)
RATES = (5, 10, 20, 40, 80, 160, 320, 640)
TARGET_RATES = (*RATES, 1280, 2560, 4000, 5120, 8192)
TARGET_TPS = 4000
TARGET_INFLIGHT = 3600
PAYMENT_RUNS = ('payment', 'merchant-reference', 'merchant-merged', 'merchant-signal', 'payment-paired')
LAYOUT_RUNS = {'layout-base': (1, 1), 'layout-orders': (8, 1), 'layout-coupons': (1, 8),
               'layout-both': (8, 8), 'layout-optimized': (1, 1)}
STACKED_RUNS = {'layout-both-quota': (8, 8), 'layout-both-all': (8, 8)}
ALL_LAYOUT_RUNS = LAYOUT_RUNS | STACKED_RUNS
PRIORITY_RUNS = {'priority-control': 'shadow', 'priority-on': 'enforce'}
PRIORITY_MODES = {'off': 0, 'shadow': -1, 'enforce': 1}
EFFICIENCY_RUNS = {'efficiency-control': 8, 'efficiency-workers': 2}
PAIRED_STACKS = (*PRIORITY_RUNS, *EFFICIENCY_RUNS)
EIGHT_LANE_RUNS = (*PAIRED_STACKS, 'creation-pair')
OBSERVED_LAYOUTS = (*ALL_LAYOUT_RUNS, 'target', 'bound-capture', *EIGHT_LANE_RUNS)
OPTIMIZED_PRICING_RUNS = ('layout-optimized', 'layout-both-all')
OUTBOX_COALESCE_RUNS = ('layout-both-all',)
PAGE_RUNS = ('page-pair', 'page-inline')
QUOTA_RUNS = ('gateway-quota', 'target', 'bound-capture', *STACKED_RUNS, *EIGHT_LANE_RUNS)
DELIVERY_RUNS = ('gateway-delivery', 'gateway-combined', *QUOTA_RUNS, *LAYOUT_RUNS, *PAGE_RUNS)
REUSE_RUNS = ('gateway-reuse', *DELIVERY_RUNS)
GATEWAY_RUNS = ('gateway-reference', *REUSE_RUNS)
WORKLOADS = ('smoke', 'capacity', 'profile', 'paired', 'split', 'warmed', 'replica', *PAYMENT_RUNS, *GATEWAY_RUNS)


def require(check, message):
    if not check:
        raise RuntimeError(message)


def check_lab_ports(ports, ephemeral_range, bind):
    low, high = ephemeral_range
    require(0 < low <= high <= 65535, 'Invalid local port range')
    require(len(set(ports)) == len(ports) and all(1024 <= p <= 65535 and not low <= p <= high for p in ports),
            'Lab listener overlaps another listener or ephemeral ports')
    for port in ports:
        try:
            bind(port)
        except OSError as err:
            raise RuntimeError(f'Lab listener unavailable on loopback port {port}') from err


def check_loopback(port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(('127.0.0.1', port))


def execute(args, env=None, data=None, timeout=50):
    proc = subprocess.run(args, input=data, capture_output=True, env=env, text=True, timeout=timeout)
    if proc.returncode:
        hint = proc.stderr.strip()
        category = next((s for s in ('Too Many Requests', 'manifest unknown', 'connection refused',
                                     'out of memory', 'Access denied', 'Unknown column', 'doesn\'t exist',
                                     'not found', 'TimeoutException', 'UnknownTopicOrPartitionException') if s in hint), None)
        if args[0] in ('node', 'taskset') and re.fullmatch('[a-z0-9_]{1,64}', hint):
            category = hint
        match = re.search(r'ERROR [0-9]+ \([A-Z0-9]+\)', hint)
        if match:
            category = match.group()
        raise RuntimeError(f'{args[0]} {args[1]} exited {proc.returncode} ({category or "see phase"})')
    return proc.stdout.strip()


def until(check, timeout, description):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if check():
                return
        except (OSError, ValueError, subprocess.TimeoutExpired):
            pass
        time.sleep(1)
    raise RuntimeError(description)


def cpu_ticks():
    lines = Path('/proc/stat').read_text().splitlines()
    return {x.split()[0]: list(map(int, x.split()[1:9])) for x in lines if x.startswith('cpu')}


def busy_pct(before, after):
    loads = {}
    for cpu, a in before.items():
        b = after[cpu]
        delta = sum(b) - sum(a)
        if delta > 0:
            loads[cpu] = round(100 * (1 - (sum(b[3:5]) - sum(a[3:5])) / delta), 2)
    return loads


def broker_settings(name, node, cluster):
    return dict(CLUSTER_ID=cluster, KAFKA_NODE_ID=str(node), KAFKA_PROCESS_ROLES='broker,controller',
                KAFKA_CONTROLLER_QUORUM_VOTERS=','.join(f'{i}@{name}-{i}:9093' for i in (1, 2, 3)),
                KAFKA_LISTENERS='EXT://:9092,CONTROLLER://:9093,INTERNAL://:9094',
                KAFKA_ADVERTISED_LISTENERS=f'EXT://127.0.0.1:{BROKER_PORTS[node - 1]},INTERNAL://{name}-{node}:9094',
                KAFKA_LISTENER_SECURITY_PROTOCOL_MAP='EXT:PLAINTEXT,CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT',
                KAFKA_CONTROLLER_LISTENER_NAMES='CONTROLLER', KAFKA_INTER_BROKER_LISTENER_NAME='INTERNAL',
                KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR='3', KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS='8',
                KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR='3', KAFKA_TRANSACTION_STATE_LOG_MIN_ISR='2',
                KAFKA_MIN_INSYNC_REPLICAS='2', KAFKA_DEFAULT_REPLICATION_FACTOR='3', KAFKA_NUM_PARTITIONS='8',
                KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE='false', KAFKA_LOG_DIRS='/tmp/kraft-combined-logs',
                KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS='0', KAFKA_LOG_CLEANER_DEDUPE_BUFFER_SIZE='4194304',
                KAFKA_HEAP_OPTS='-Xms96m -Xmx320m -XX:ActiveProcessorCount=2', KAFKA_LOG_INDEX_SIZE_MAX_BYTES='1048576')


def stop_app(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def fetch(port, path):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}/actuator/{path}', timeout=3) as response:
        return response.read().decode()


def value(text, name, *tags):
    for line in text.splitlines():
        if line.startswith((name + '{', name + ' ')) and all(tag in line for tag in tags):
            result = float(line.split()[-1])
            return result if math.isfinite(result) else None
    return None


def boot_plan(mode):
    ramp = [('primer', 1, 20), ('primer', 3, 20)] if mode in PAIRED_STACKS else []
    if mode == 'replica':
        return [('single', 1, 1), ('primer', 1, 20), ('warmup', 3, 20)]
    return [('single', 1, 1), *ramp, ('warmup', 5, 20)]


def drain_ready(mode, servers, busy, lag, healthy):
    if lag != 0 or not healthy:
        return False
    if mode not in PAIRED_STACKS:
        return True
    cores = [busy.get('cpu' + number) for number in servers.split(',')]
    return all(v is not None and 0 <= v <= 100 for v in cores) and sum(cores) <= 80 * len(cores)


def compilation_flags(mode):
    require(mode in WORKLOADS, 'Unexpected measurement mode')
    return ['-XX:TieredStopAtLevel=1', '-XX:CICompilerCount=1'] if mode in ('smoke', 'replica') else []


def compiler_ticks(pid):
    ticks = {}
    for name in Path(f'/proc/{pid}/task').glob('*/comm'):
        try:
            if name.read_text().startswith(('C1 Compiler', 'C2 Compiler')):
                fields = name.with_name('stat').read_text().rsplit(')', 1)[1].split()
                ticks[name.parent.name] = int(fields[11]) + int(fields[12])
        except (FileNotFoundError, ProcessLookupError):
            continue
    return ticks


def layout_buckets(mode, lanes):
    expected, buckets = (8, 8) if mode in EIGHT_LANE_RUNS else ALL_LAYOUT_RUNS.get(mode, (lanes, lanes))
    require(lanes == expected and lanes in (1, 8), 'Inconsistent activity layout')
    return buckets


def record_service_cost(result, before, after, clk, elapsed):
    result['service_cpu_ms'] = {k: 1000 * (ticks - before[k]) / clk for k, ticks in after.items()}
    result['measured_seconds'] = elapsed


def activity_buckets(mode, lanes, redis_issuance=False):
    if redis_issuance:
        require(mode == 'smoke' and lanes in (1, 4, 8), 'Inconsistent Redis wallet layout')
        return 1
    return layout_buckets(mode, lanes)


def outbox_wake_delay_ms(mode):
    return 100 if mode in OUTBOX_COALESCE_RUNS else 0


def pricing_flags(service, mode, *, profile=None):
    if mode not in OBSERVED_LAYOUTS:
        return []
    enabled = str(mode in OPTIMIZED_PRICING_RUNS if profile is None else profile['optimized_pricing']).lower()
    bind = str(profile['combined_binding']).lower() if profile and 'combined_binding' in profile else enabled
    delay = outbox_wake_delay_ms(mode) if profile is None else profile['outbox_wake_delay_ms']
    if service == 'order':
        return [f'--mall.order.coupon.guarded-bind={bind}',
                f'--mall.order.outbox-wake-delay-ms={delay}']
    if service == 'coupon':
        return [f'--mall.coupon.lock.combined-prefetch={bind}',
                f'--mall.coupon.issue.optimistic-confirm={enabled}',
                f'--mall.coupon.issue.batch-quota-read={enabled}']
    return []


def preparation_rate(mode, count):
    if mode == 'bound-capture':
        require(count in (200, 800, 3200, 4000), 'Unexpected bound capture cohort')
        return 8
    maximum, rate = (3200, 8) if mode == 'payment-paired' else (1600, 5)
    require(0 < count <= maximum and count % rate == 0, 'Preparation cohort out of bounds')
    return rate


def flags(service, lanes, buckets=None):
    common = ['--spring.profiles.active=dev', '--server.address=127.0.0.1', f'--server.port={PORTS[service]}',
              '--spring.cloud.nacos.discovery.enabled=false', '--spring.cloud.nacos.config.enabled=false',
              '--spring.cloud.service-registry.auto-registration.enabled=false', '--spring.flyway.enabled=false',
              '--logging.level.root=WARN', '--mall.kafka.topic.replicas=3', '--spring.kafka.producer.acks=all',
              '--spring.kafka.producer.properties[enable.idempotence]=true',
              '--spring.datasource.hikari.minimum-idle=4',
              '--spring.datasource.hikari.maximum-pool-size=' + ('32' if service == 'order' else '16')]
    for peer in ('order', 'coupon', 'seckill'):
        common.append(f'--spring.cloud.discovery.client.simple.instances.mall-{peer}-service[0].uri=http://127.0.0.1:{PORTS[peer]}')
    if service in ('order', 'seckill'):
        common.append(f'--mall.seckill.kafka-durable.activity-partitions={lanes}')
    extra = {
        'order': ['--spring.kafka.listener.concurrency=8', '--mall.order.kafka-durable.batch-enabled=true',
                  '--mall.order.kafka-durable.batch-redis=true', '--mall.order.kafka-durable.segment-limit=16',
                  '--mall.order.payment.async-posting=true', '--mall.order.payment.merchant-batch-size=8',
                  '--mall.order.payment.merchant-bulk-sql=true', '--mall.order.payment.capture-linger-ms=1',
                  '--mall.order.payment.combined-read=true', '--mall.order.payment.combined-capture=true'],
        'coupon': [f'--mall.coupon.issue.bucket-count={lanes if buckets is None else buckets}'],
        'seckill': ['--mall.seckill.kafka-durable.share-queued-reads=true'],
        'gateway': ['--mall.gateway.adaptive.kafka.policy=progressive'],
    }
    return common + extra[service]


BLOCK_CAUSES = ('order_overdue', 'sales_overdue', 'order_uncovered', 'sales_uncovered',
                'unavailable', 'stale', 'recovering')
GATE_ROUTES = ('seckill-buy', 'coupon-claim', 'order-confirmed-pay')


RESULT_FAILURES = ('auth_dependency', 'breaker_open', 'timeout', 'no_instance', 'transport', 'upstream_status', 'other')


def result_counters(payload):
    counts = {}
    for reason in RESULT_FAILURES:
        reading = value(payload, 'mall_gateway_result_unavailable_total', f'reason="{reason}"')
        require(reading is not None and reading >= 0 and reading.is_integer(), 'Missing result failure counter')
        counts['result_503_' + reason] = int(reading)
    return counts


def result_evidence(row):
    client = row.get('client_result_503')
    principal = sum(n for k, n in row.get('failures', {}).items() if k.startswith('result_http_503_') or k == 'result_not_forwarded')
    require(type(client) is int and principal <= client <= row['requests'].get('result', 0), 'Invalid result response counts')
    changes = row.get('delta', {})
    if not all('result_503_' + reason in changes for reason in RESULT_FAILURES):
        return dict(client=client, first_failure=principal, gateway=None, reasons=None)
    reasons = {reason: changes['result_503_' + reason] for reason in RESULT_FAILURES}
    require(min(reasons.values()) >= 0, 'Result counters reset inside observation')
    return dict(client=client, first_failure=principal, gateway=sum(reasons.values()), reasons=reasons)


def pressure_counters(payload):
    counts = {}
    for reason in BLOCK_CAUSES:
        rejected = value(payload, 'mall_gateway_adaptive_kafka_blocked_total', f'reason="{reason}"')
        require(rejected is not None, 'Missing delivery gate attribution')
        counts['blocked_' + reason] = int(rejected)
    for route in GATE_ROUTES:
        for scope in ('route', 'activity') if route == 'seckill-buy' else ('route',):
            saturated = value(payload, 'mall_gateway_adaptive_saturated_total', f'route="{route}"', f'scope="{scope}"')
            require(saturated is not None, 'Missing route saturation attribution')
            counts[route + '_saturated_' + scope] = int(saturated)
    return counts


def sample_routes(payload, seconds):
    row = dict(at=round(seconds, 3))
    for route in GATE_ROUTES:
        limit = value(payload, 'mall_gateway_adaptive_limit', f'route="{route}"')
        active = value(payload, 'mall_gateway_adaptive_inflight', f'route="{route}"')
        require(limit is not None and limit > 0 and active is not None and active >= 0, 'Missing admission sample')
        row[route] = [int(active), int(limit)]
    share = value(payload, 'mall_gateway_payment_intake_percent')
    if share is not None:
        require(25 <= share <= 100, 'Invalid intake share')
        row['intake_percent'] = int(share)
    return row


def priority_counters(payload, mode):
    setting = PRIORITY_RUNS.get(mode, mode if mode in PRIORITY_MODES else 'off')
    expected = PRIORITY_MODES[setting]
    require(value(payload, 'mall_gateway_payment_priority_mode') == expected, 'Unexpected payment priority mode')
    if not expected:
        return {}
    share = value(payload, 'mall_gateway_payment_intake_percent')
    require(share is not None and 25 <= share <= 100, 'Missing intake pressure observation')
    result = {}
    for route in ('seckill-buy', 'coupon-claim'):
        for name, metric, label in (('shed', 'rejected', 'reason'), ('observed', 'would_reject', 'scope')):
            reading = value(payload, 'mall_gateway_adaptive_' + metric + '_total',
                            f'route="{route}"', f'{label}="payment_pressure"')
            require(reading is not None and reading >= 0, 'Missing intake counter')
            require(not reading or (name == 'shed') == (expected == 1), 'Intake policy mismatch')
            result[route + '_priority_' + name] = int(reading)
    return result


SIGNAL_REASONS = ('early', 'late_near', 'late_far', 'saturated', 'duplicate', 'cancelled')


def receipt_signal_counters(payload):
    counts = {}
    for reason in SIGNAL_REASONS:
        observed = value(payload, 'mall_coupon_issue_receipt_signal_total', f'reason="{reason}"')
        require(observed is not None and observed >= 0 and observed.is_integer(), 'Invalid delivery signal counter')
        counts['signal_' + reason] = int(observed)
    return counts


def order_assignment(payload):
    return assignments(payload, GROUP)


def assignments(payload, group):
    clients = {}
    for line in payload.splitlines():
        if not line.startswith('kafka_consumer_coordinator_assigned_partitions{'):
            continue
        match = re.search(r'\bclient_id="consumer-' + re.escape(group) + r'-(\d+)"', line)
        if match:
            assigned = float(line.split()[-1])
            require(assigned.is_integer() and assigned >= 0 and match[1] not in clients, 'Invalid consumer assignment')
            clients[match[1]] = int(assigned)
    return sorted(clients.values())


def efficiency_options(options, service, mode):
    if mode not in EFFICIENCY_RUNS:
        return options
    if service == 'coupon':
        return [*options, '--mall.coupon.issue.delivery-grace-percent=50']
    if service != 'order':
        return options
    setting = '--spring.kafka.listener.concurrency='
    previous = [option for option in options if option.startswith(setting)]
    require(previous == [setting + '8'], 'Unexpected reference concurrency')
    return [setting + str(EFFICIENCY_RUNS[mode]) if option.startswith(setting) else option for option in options]


def gateway_flags(mode):
    if mode not in GATEWAY_RUNS:
        return []
    options = ['--mall.gateway.payment-observation.enabled=true',
               '--mall.gateway.identity-cache.enabled=' + str(mode in REUSE_RUNS).lower()]
    if mode in QUOTA_RUNS:
        options.append('--mall.gateway.combined-quota.enabled=true')
    if mode in PRIORITY_RUNS:
        options.append('--mall.gateway.payment-priority.mode=' + PRIORITY_RUNS[mode])
    return options


def identity_counters(payload, mode):
    if mode not in GATEWAY_RUNS:
        return {}
    reuse = mode in REUSE_RUNS
    require(value(payload, 'mall_gateway_identity_cache_enabled') == int(reuse),
            'Unexpected identity reuse setting')
    counters = {}
    if reuse:
        for metric in ('hits', 'misses'):
            reading = value(payload, 'mall_gateway_identity_cache_' + metric + '_total')
            require(reading is not None and reading >= 0, 'Missing identity lookup counter')
            counters['identity_' + metric] = int(reading)
    if mode in QUOTA_RUNS:
        require(value(payload, 'mall_gateway_quota_combined_enabled') == 1,
                'Unexpected combined quota setting')
        for metric in ('checked', 'reused'):
            reading = value(payload, 'mall_gateway_quota_combined_' + metric + '_total')
            require(reading is not None and reading >= 0, 'Missing combined quota counter')
            counters['quota_combined_' + metric] = int(reading)
    return counters


def verify_gateway_observation(row, mode):
    if mode not in GATEWAY_RUNS or row['kind'] != 'probe' or row['paid'] != row['planned']:
        return
    timers = row['timers']['gateway']
    pieces = [timers.get('mall_gateway_payment_stage:' + phase, {})
              for phase in (*profile.PAYMENT_PHASES, 'total')]
    require(all(part.get('count') == row['paid'] for part in pieces), 'Missing complete payment intervals')
    require(abs(sum(part['total_ms'] for part in pieces[:-1]) - pieces[-1]['total_ms']) <= 0.01,
            'Overlapping or incomplete payment intervals')
    if mode in REUSE_RUNS:
        require(row['delta']['identity_hits'] > 0 and row['delta']['identity_misses'] >= row['paid'],
                'Unrepresentative identity reuse cohort')
    if mode in QUOTA_RUNS:
        require(row['delta']['quota_combined_checked'] >= row['paid']
                and row['delta']['quota_combined_reused'] == row['delta']['quota_combined_checked'],
                'Unrepresentative combined quota cohort')


def refusing_traffic(port):
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{port}/actuator/health/readiness', timeout=0.5):
            return False
    except urllib.error.HTTPError as error:
        with error:
            if error.code != 503:
                return False
            try:
                return json.load(error).get('status') == 'OUT_OF_SERVICE'
            except (ValueError, AttributeError, OSError):
                return False
    except OSError:
        return False


def replica_flags(service, name, port, lanes):
    options = [v for v in flags(service, lanes) if not v.startswith(('--server.port=', '--spring.kafka.listener.concurrency='))]
    options.extend([f'--server.port={port}', '--server.shutdown=graceful',
                    '--spring.lifecycle.timeout-per-shutdown-phase=20s',
                    '--management.endpoint.health.probes.enabled=true',
                    f'--spring.cloud.discovery.client.simple.instances.mall-order-service[1].uri=http://127.0.0.1:{PEER_PORT}',
                    '--spring.cloud.loadbalancer.configurations=health-check',
                    '--spring.cloud.loadbalancer.health-check.path.default=/actuator/health/readiness',
                    '--spring.cloud.loadbalancer.health-check.interval=1s',
                    '--spring.cloud.loadbalancer.health-check.refetch-instances=true',
                    '--spring.cloud.loadbalancer.health-check.refetch-instances-interval=2s',
                    '--spring.cloud.loadbalancer.health-check.update-results-list=false'])
    targets = {
        'gateway': ['order', 'seckill', 'coupon'],
        'order': ['coupon', 'seckill'],
        'coupon': ['order'],
        'seckill': ['order'],
    }
    options.extend(f'--spring.cloud.loadbalancer.eager-load.clients[{i}]=mall-{peer}-service'
                   for i, peer in enumerate(targets[service]))
    if service == 'order':
        options.extend([f'--mall.order.readiness-drain-ms={ORDER_DRAIN_MS}',
                        '--spring.kafka.listener.concurrency=4', '--mall.order.payment.merchant-workers=2',
                        '--mall.worker-id=' + {'order': '3', 'second': '13', 'returned': '14'}[name]])
    return options


def record_checks(payload):
    keys = ('mall_internal_http_seconds_count', 'mall_internal_http_seconds_sum')
    tokens = ('destination="mall-order-service"', 'operation="kafkaDurableRecordCount"')
    result = {}
    for status in ('200', '401', '403', '404', '500', '502', '503', '504', 'none'):
        count, elapsed = (value(payload, key, *tokens, f'status="{status}"') for key in keys)
        if count is not None and count > 0 and elapsed is not None:
            result[status] = dict(count=int(count), total_ms=round(1000 * elapsed, 3))
    return result


def order_members(apps):
    return {name: (PORTS['order'] if name == 'order' else PEER_PORT)
            for name in ('order', 'second', 'returned') if name in apps}


def replica_evidence(rows, watch):
    expected = [{'order', 'second'}, {'order'}, {'order', 'returned'}]
    refused_at = watch.get('refusing_at_ms')
    if (watch.get('uninterrupted') is not True or watch.get('failures') != {}
            or not isinstance(refused_at, (int, float)) or not 0 <= refused_at <= watch.get('shutdown_ms', 0) - 1000
            or watch.get('shutdown_ms', 0) < ORDER_DRAIN_MS
            or len(rows) != 3 or watch.get('consecutive', 0) < 5 or watch.get('elapsed_ms', 0) < 30000
            or not 0 < watch.get('shutdown_ms', 0) < watch['elapsed_ms'] - 1500
            or watch.get('seen', 0) != watch['consecutive']):
        return False
    for row, active in zip(rows, expected):
        if set(row['replicas']) != active or not eligible(row) or row.get('scope') != 'journey':
            return False
        for key in ('captures', 'postings'):
            completed = [counters[key] for counters in row['replicas'].values()]
            if min(completed) <= 0 or sum(completed) != row['planned']:
                return False
    return True


def issuer_heap_args(data, service):
    initial = data.get('issuer_initial_mib', 128) if service == 'coupon' else 128
    require(type(initial) is int and initial in (128, 384)
            and (initial == 128 or data.get('issuer_sql') == 'issued' or data.get('issuer_target')),
            'Unexpected initial issuer heap')
    return [f'-Xms{initial}m', '-Xmx384m']


def issuer_heap_limits(flags, initial):
    result = {}
    for label in ('InitialHeapSize', 'MaxHeapSize'):
        values = re.findall(r'(?:^|\s)-XX:' + label + r'=(\d+)(?=\s|$)', flags)
        require(len(values) == 1, 'Missing JVM heap measurements')
        result[label] = int(values[0])
    require(result['InitialHeapSize'] == initial * 1024**2 and result['MaxHeapSize'] == 384 * 1024**2,
            'Unexpected runtime heap sizes')
    return result


def issuer_redo_options(data):
    if 'issuer_redo_mib' not in data:
        return []
    size = data['issuer_redo_mib']
    require(type(size) is int and size in (100, 512)
            and (data.get('issuer_sql') == 'issued' or data.get('issuer_target')), 'Unsafe redo comparison')
    return [f'--innodb-redo-log-capacity={size}M']


class Runner:
    redis_issuance = False

    def __init__(self, stack, lanes, mode):
        self.stack = stack
        self.name = 'checkout-' + secrets.token_hex(6)
        self.password = secrets.token_hex(24)
        self.data = dict(revision=os.environ['GITHUB_SHA'], cpus=os.cpu_count(), machine=platform.machine(),
                         mode='redis-kafka-durable', partitions=lanes,
                         buckets=activity_buckets(mode, lanes, self.redis_issuance),
                         stages=[], passed=False)
        self.lanes = lanes
        cpus = sorted(os.sched_getaffinity(0))
        require(len(cpus) >= 3, 'Runner needs at least three logical CPUs')
        self.servers = ','.join(map(str, cpus[:-1]))
        self.client = str(cpus[-1])
        self.data['cpu_set'] = dict(client=self.client, services=self.servers)
        self.compilation = compilation_flags(mode)
        self.data.update(java='17', processors_per_service=2, workload=mode, application_compilation_flags=self.compilation)
        self.apps = {}
        self.ports = PORTS
        self.profiling = mode in ('profile', 'paired', 'split', *PAYMENT_RUNS) and mode != 'payment-paired'
        self.measure_stages = self.profiling or mode in GATEWAY_RUNS or mode == 'payment-paired'
        self.data['creation_pair'] = mode == 'creation-pair'
        self.data['delivery_pair'] = mode in EFFICIENCY_RUNS
        self.data['order_consumers'] = EFFICIENCY_RUNS.get(mode)
        self.data['posting_pair'] = mode == 'payment-paired'
        self.data['page_reads'] = mode in PAGE_RUNS
        self.data['optimized_pricing'] = mode in OPTIMIZED_PRICING_RUNS
        self.data['outbox_wake_delay_ms'] = outbox_wake_delay_ms(mode)
        self.gateway_mode = mode
        self.data['payment_priority'] = PRIORITY_RUNS.get(mode, 'off')
        self.data['identity_reuse'] = mode in REUSE_RUNS
        self.data['combined_quota'] = mode in QUOTA_RUNS
        self.data['await_delivery'] = mode in DELIVERY_RUNS
        self.data['gateway_observation'] = mode in GATEWAY_RUNS
        self.data['first_coupon_read_ms'] = 400 if mode in ('paired', 'split', 'warmed', 'replica', *GATEWAY_RUNS) else 800
        self.data['focused_quote'] = mode in ('replica', *GATEWAY_RUNS)
        self.data['inflight_limit'] = 8192 if mode == 'target' else 512
        self.data['merge_merchant_poll'] = mode in ('merchant-merged', 'merchant-signal', 'payment-paired',
                                                     'replica', *GATEWAY_RUNS)
        self.data['await_posting'] = mode in ('merchant-signal', 'gateway-combined', *QUOTA_RUNS, 'payment-paired', *LAYOUT_RUNS, *PAGE_RUNS)
        self.data['guarded_capture_percent'] = capture_percent(mode)
        self.pids = {}
        self.sample_windows = []
        self.expected_receipts = {}
        self.unconfirmed = {}
        self.directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))

    def phase(self, name):
        print(name, flush=True)
        self.data['phase'] = name
        self.save()

    def save(self):
        output = OUTPUT.with_name('checkout-control.json') if self.data['workload'] in ('priority-control', 'efficiency-control') else OUTPUT
        if self.data.get('route') == 'direct':
            output = OUTPUT.with_name('checkout-direct.json')
        elif self.data.get('experiment') == 'checkout-intake' and not self.data['second_stack']:
            output = OUTPUT.with_name('checkout-shadow.json')
        elif self.data.get('experiment') == 'checkout-background' and not self.data['second_stack']:
            output = OUTPUT.with_name('checkout-background.json')
        elif self.data.get('experiment') == 'checkout-jdbc' and not self.data['second_stack']:
            output = OUTPUT.with_name('checkout-jdbc.json')
        elif self.data.get('experiment') in ('checkout-tuned', 'checkout-dispatch', 'checkout-capture', 'checkout-notify', 'checkout-wallet', 'checkout-charges', 'checkout-sales', 'checkout-ledger', 'checkout-node', 'checkout-lean', 'checkout-budget', 'checkout-bind', 'checkout-quote', 'checkout-recheck', 'checkout-signal', 'checkout-protect', 'checkout-relay') and not self.data['second_stack']:
            output = OUTPUT.with_name('checkout-baseline.json')
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(self.data, indent=2, allow_nan=False), encoding='utf8')

    def container_cpus(self, suffix):
        return self.servers

    def start(self, suffix, image, port, config, *args):
        alias = self.name + '-' + suffix
        env_args = [item for key in config for item in ('-e', key)]
        cmd = ['docker', 'run', '-d', '--rm', '--name', alias, '--network', self.name, '--cpuset-cpus', self.container_cpus(suffix),
               '--log-opt', 'max-size=8m', '--log-opt', 'max-file=2', '-p', '127.0.0.1:' + port, *env_args, image, *args]
        cid = execute(cmd, os.environ | config, timeout=160)
        require(re.fullmatch('[0-9a-f]{64}', cid), 'Unexpected container identity')
        self.stack.callback(execute, ['docker', 'rm', '-f', cid])
        if self.measure_stages:
            self.pids[suffix] = int(execute(['docker', 'inspect', '--format', '{{.State.Pid}}', cid]))
        return alias

    def sql(self, query):
        return execute(['mysql', '--no-defaults', '--protocol=TCP', '--host=127.0.0.1', f'--port={MYSQL_PORT}',
                        '--user=root', '--batch', '--skip-column-names', '--connect-timeout=4',
                        '--default-character-set=utf8mb4'], os.environ | {'MYSQL_PWD': self.password}, query)

    def dependencies(self):
        self.phase('isolated dependencies')
        execute(['docker', 'network', 'create', self.name])
        self.stack.callback(execute, ['docker', 'network', 'rm', self.name])
        self.mysql = self.start('mysql', 'mysql:8.0', f'{MYSQL_PORT}:3306',
                                dict(MYSQL_ROOT_PASSWORD=self.password, MYSQL_ROOT_HOST='%', TZ='Asia/Shanghai'),
                                '--default-time-zone=+08:00', '--innodb-buffer-pool-size=256M', '--sync-binlog=1',
                                '--innodb-flush-log-at-trx-commit=1', '--innodb-doublewrite=ON', '--log-bin=binlog',
                                *issuer_redo_options(self.data))
        self.redis = self.start('redis', 'redis:7.2-alpine', f'{REDIS_PORT}:6379', {}, 'redis-server', '--appendonly', 'yes',
                                '--appendfsync', 'everysec', '--maxmemory-policy', 'noeviction')
        cluster = base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip('=')
        for node in (1, 2, 3):
            self.start(str(node), 'apache/kafka:3.7.2', f'{BROKER_PORTS[node - 1]}:9092', broker_settings(self.name, node, cluster))
        self.phase('database initialization')
        def mysql_ready():
            try:
                return self.sql('SELECT 1') == '1'
            except RuntimeError:
                return False
        until(mysql_ready, 90, 'MySQL unavailable')
        self.sql((ROOT / 'sql/init.sql').read_text(encoding='utf8'))
        if 'issuer_redo_mib' in self.data:
            capacity = self.sql("SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_capacity_resized'").split()
            require(len(capacity) == 2 and int(capacity[1]) == self.data['issuer_redo_mib'] * 1024**2,
                    'InnoDB redo capacity was not applied')
            self.data['issuer_redo_bytes'] = int(capacity[1])
        durability = self.sql('SELECT @@log_bin,@@sync_binlog,@@innodb_flush_log_at_trx_commit,@@innodb_doublewrite')
        require(durability in ('1\t1\t1\tON', '1\t1\t1\t1'), 'Unexpected MySQL durability')
        redis_info = execute(['docker', 'exec', self.redis, 'redis-cli', 'CONFIG', 'GET', 'appendonly', 'appendfsync']).splitlines()
        require(dict(zip(redis_info[::2], redis_info[1::2])) == {'appendonly': 'yes', 'appendfsync': 'everysec'}, 'AOF mismatch')
        self.data['durability'] = dict(mysql=durability.split(), redis='AOF everysec', acks='all', replicas=3, min_isr=2)
        self.phase('three brokers')
        def cluster_ready():
            try:
                status = execute(['docker', 'exec', self.name + '-1', '/opt/kafka/bin/kafka-broker-api-versions.sh',
                                  '--bootstrap-server', self.name + '-1:9094'], timeout=18)
                return len(re.findall(r'\(id: \d+ rack:', status)) == 3
            except RuntimeError:
                return False
        until(cluster_ready, 100, 'Kafka quorum unavailable')

    def application_environment(self):
        bootstrap = ','.join('127.0.0.1:' + str(port) for port in BROKER_PORTS)
        self.jwt = secrets.token_hex(48)
        env = dict(PATH=os.environ['PATH'], JAVA_HOME=os.environ['JAVA_HOME'], HOME=str(self.directory),
                   JWT_SECRET=self.jwt, MALL_INTERNAL_KEY=secrets.token_hex(32), MYSQL_PORT=str(MYSQL_PORT), REDIS_PORT=str(REDIS_PORT),
                   DB_PASSWORD=self.password, KAFKA_BOOTSTRAP=bootstrap, SECKILL_ADMISSION_MODE=self.data['mode'],
                   GATEWAY_ADAPTIVE_KAFKA_ENABLED='true', GATEWAY_ADAPTIVE_ENABLED='true', GATEWAY_ADAPTIVE_MODE='enforce',
                   GATEWAY_ADAPTIVE_KAFKA_POLICY='progressive', GATEWAY_ADAPTIVE_KAFKA_TOPIC=TOPIC,
                   GATEWAY_ADAPTIVE_KAFKA_GROUP=GROUP)
        return env

    def launch(self):
        env = self.application_environment()
        recording = []
        if self.profiling:
            settings = self.directory / 'checkout.jfc'
            settings.write_text(profile.PROFILE, encoding='utf8')
            recording = [f'-XX:StartFlightRecording=name=checkout,settings={settings},maxsize=64m']
        self.app_environment = env
        for service, port in self.ports.items():
            self.start_service(service, service, port, recording)
            if service == 'order' and self.data['workload'] == 'replica':
                self.start_service('order', 'second', PEER_PORT, [])
        self.phase('delivery and replication guards')
        until(self.ready, 105, 'Application protection not ready')

    def service_options(self, service, name, port):
        options = (replica_flags(service, name, port, self.lanes) if self.data['workload'] == 'replica'
                   else flags(service, self.lanes, self.data['buckets']))
        return options

    def service_environment(self, service):
        return self.app_environment

    def start_service(self, service, name, port, recording):
        self.phase('starting ' + name)
        module = 'mall-gateway' if service == 'gateway' else f'mall-{service}-service'
        jar = ROOT / module / 'target' / (module + '-1.0.0-SNAPSHOT.jar')
        require(jar.is_file(), 'Missing application jar')
        work = self.directory / name
        work.mkdir()
        output = self.stack.enter_context((work / 'service.log').open('wb'))
        options = self.service_options(service, name, port)
        options.extend(pricing_flags(service, self.data['workload'], profile=self.data))
        options = efficiency_options(options, service, self.data['workload'])
        if service == 'seckill' and (self.data['creation_pair'] or self.data['delivery_pair']):
            options.append('--mall.seckill.result.await-creation=true')
        if service == 'coupon' and self.data['await_delivery']:
            options.append('--mall.coupon.issue.await-delivery=true')
        if service == 'gateway':
            options.extend(gateway_flags(self.gateway_mode))
        if service == 'order':
            options.append('--mall.order.payment.guarded-capture-percent=' + str(self.data['guarded_capture_percent']))
            options.append('--mall.order.payment.await-posting=' + str(self.data['await_posting']).lower())
            options.append('--mall.order.payment.merchant-merge-poll=' + str(self.data['merge_merchant_poll']).lower())
            if self.measure_stages:
                options.append('--mall.order.db-observation.enabled=true')
        cmd = ['taskset', '-c', self.servers, 'java', *self.compilation, *recording, *issuer_heap_args(self.data, service), '-Xss512k', '-XX:MaxDirectMemorySize=128m', '-XX:ActiveProcessorCount=2',
               '-Duser.timezone=Asia/Shanghai', '-Dfile.encoding=UTF-8', '-Duser.home=' + str(work),
               '-Dcsp.sentinel.log.dir=' + str(work), '-jar', str(jar), *options]
        app = subprocess.Popen(cmd, cwd=work, env=self.service_environment(service), stdout=output, stderr=subprocess.STDOUT)
        self.apps[name] = app
        self.pids[name] = app.pid
        self.stack.callback(stop_app, app)
        def healthy():
            self.check_apps()
            return json.loads(fetch(port, 'health'))['status'] == 'UP'
        until(healthy, 100, 'Application not healthy')
        if service == 'coupon' and 'issuer_initial_mib' in self.data:
            flags = execute(['jcmd', str(app.pid), 'VM.flags'])
            self.data['issuer_heap'] = issuer_heap_limits(flags, self.data['issuer_initial_mib'])

    def withdraw_replica(self, row):
        self.phase('withdraw second order instance')
        self.check_apps()
        record = self.expected_receipts[row['activity']][0]
        cmd = self.driver_command(record[0], 1, 1, 'observe')
        env = self.driver_environment()
        with tempfile.TemporaryFile() as data:
            data.write(json.dumps(record).encode())
            data.seek(0)
            with subprocess.Popen(cmd, cwd=ROOT, env=env, stdin=data, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) as observer:
                try:
                    ready, _, _ = select.select([observer.stdout], [], [], 12)
                    require(ready and observer.stdout.readline().strip() == 'ready', 'Ledger observer not ready')
                    victim = self.apps.pop('second')
                    self.pids.pop('second')
                    start = time.monotonic()
                    victim.terminate()
                    refused_at = None
                    while time.monotonic() - start < ORDER_DRAIN_MS / 1000 and victim.poll() is None:
                        if refusing_traffic(PEER_PORT):
                            refused_at = round((time.monotonic() - start) * 1000, 3)
                            break
                        time.sleep(0.1)
                    code = victim.wait(timeout=max(1, 45 - (time.monotonic() - start)))
                    require(code in (0, 143, -15), 'Order process did not shut down normally')
                    latency = round((time.monotonic() - start) * 1000, 3)
                    out, _ = observer.communicate(timeout=40)
                    require(observer.returncode == 0, 'Ledger verification failed during withdrawal')
                    observation = json.loads(out)
                finally:
                    stop_app(observer)
        observation['shutdown_ms'] = latency
        observation['refusing_at_ms'] = refused_at
        observation['uninterrupted'] = not observation['failures']
        observation['recovered'] = observation['consecutive'] >= 5
        self.data['withdrawal'] = observation
        self.save()
        require(observation['recovered'], 'Ledger reads did not recover')
        self.settle('survivor')

    def check_apps(self):
        require(all(proc.poll() is None for proc in self.apps.values()), 'Application exited')

    def ready(self):
        self.check_apps()
        gw = fetch(PORTS['gateway'], 'prometheus')
        sale = fetch(PORTS['seckill'], 'prometheus')
        checks = dict(admitting=value(gw, 'mall_gateway_adaptive_kafka_admitting'),
                      order=value(gw, 'mall_gateway_delivery_ready', f'group="{GROUP}"'),
                      sales=value(gw, 'mall_gateway_delivery_ready', 'group="seckill-sold-counter-group"'),
                      adaptive=value(gw, 'mall_gateway_adaptive_enforcing', 'route="seckill-buy"'),
                      healthy=value(sale, 'mall_seckill_admission_backlog_healthy'),
                      protection=value(sale, 'mall_seckill_kafka_durable_protection_healthy'))
        if self.data['workload'] == 'replica':
            for member, port in order_members(self.apps).items():
                checks[member + '_ready'] = int(json.loads(fetch(port, 'health/readiness'))['status'] == 'UP')
        if self.data['delivery_pair']:
            expected = self.data['order_consumers']
            assigned = order_assignment(fetch(PORTS['order'], 'prometheus'))
            self.data['order_assignment'] = assigned
            checks['order_assignments'] = int(assigned == [8 // expected] * expected)
        self.data['guards'] = checks
        return all(n == 1 for n in checks.values())

    def diagnostics(self):
        errors = {}
        if 'seckill' in self.apps:
            try:
                metrics = fetch(PORTS['seckill'], 'prometheus')
                self.data['order_record_checks'] = record_checks(metrics)
            except (OSError, ValueError):
                self.data['order_record_checks'] = None
        for file in self.directory.glob('*/service.log'):
            log = file.read_text(encoding='utf8', errors='replace')
            categories = ('Address already in use', 'already in use', 'OutOfMemoryError', 'Connection refused',
                          'unable to create native thread', 'Permission denied', 'No space left', 'port was already in use')
            errors[file.parent.name] = dict(types=list(dict.fromkeys(re.findall(r'\b[A-Za-z]+(?:Exception|Error)\b', log)))[-10:],
                                            signals=[tag for tag in categories if tag.lower() in log.lower()],
                                            exit_code=self.apps[file.parent.name].poll() if file.parent.name in self.apps else None)
        self.data['diagnostics'] = errors
        self.save()

    def observed_gateway_counters(self, payload):
        return {}

    def gateway_counters(self):
        gateway = fetch(PORTS['gateway'], 'prometheus')
        counts = self.observed_gateway_counters(gateway)
        counts.update(identity_counters(gateway, self.data['workload']))
        counts.update(pressure_counters(gateway))
        counts.update(result_counters(gateway))
        priority_mode = self.data.get('payment_priority', self.gateway_mode)
        counts.update(priority_counters(gateway, priority_mode))
        for route in ('seckill-buy', 'seckill-read', 'coupon-claim', 'order-confirmed-pay'):
            for reason in ('concurrency', 'backlog'):
                val = value(gateway, 'mall_gateway_adaptive_rejected_total', f'route="{route}"', f'reason="{reason}"')
                require(val is not None, 'Missing gateway rejection counter ' + route)
                counts[route + '_' + reason] = int(val)
        return counts

    def counters(self):
        raw = self.sql("SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits','Innodb_row_lock_time','Innodb_data_written')")
        counts = {line.split()[0]: int(line.split()[1]) for line in raw.splitlines()}
        counts.update(self.gateway_counters())
        if self.data['creation_pair'] or self.data['delivery_pair']:
            seckill = fetch(PORTS['seckill'], 'prometheus')
            if self.data.get('order_wait_trial'):
                prefix = 'mall_seckill_creation_read_extended_'
                require(value(seckill, prefix + 'percent') == 50, 'Unexpected order wait rollout')
                for metric in ('selected', 'granted', 'timeout'):
                    count = value(seckill, prefix + metric + '_total')
                    require(count is not None and count >= 0, 'Missing extended order wait observation')
                    counts['wait_' + metric] = int(count)
            for outcome in ('direct', 'signalled', 'timeout', 'skipped'):
                reading = value(seckill, 'mall_seckill_creation_read_total', f'outcome="{outcome}"')
                require(reading is not None and reading >= 0, 'Missing order creation observation')
                counts['creation_' + outcome] = int(reading)
        if self.data['await_delivery'] or self.data['workload'] in OBSERVED_LAYOUTS:
            coupon = fetch(PORTS['coupon'], 'prometheus')
            counts.update(self.observed_coupon_counters(coupon))
        if self.data['workload'] in OBSERVED_LAYOUTS:
            for gauge in ('mall_coupon_lock_combined_prefetch', 'mall_coupon_issue_optimistic_confirm',
                          'mall_coupon_issue_batch_quota_read'):
                optimized = self.data['optimized_pricing']
                expected = self.data.get('combined_binding', optimized) if gauge == 'mall_coupon_lock_combined_prefetch' else optimized
                require(value(coupon, gauge) == int(expected), 'Unexpected pricing or issuance setting')
            for path in ('optimistic_confirm', 'batch_quota_read'):
                hits = value(coupon, 'mall_checkout_optimization_hits_total', f'path="{path}"')
                require(hits is not None, 'Missing coupon optimization counter')
                counts['hits_' + path] = int(hits)
        if self.data['delivery_pair'] or self.data.get('coupon_trial'):
            expected = self.data.get('grace_coverage', 50)
            require(expected in (50, 100) and value(coupon, 'mall_coupon_issue_receipt_grace_percent') == expected,
                    'Unexpected delivery grace rollout')
            for result in ('selected', 'extended', 'delivered'):
                count = value(coupon, 'mall_coupon_issue_receipt_grace_' + result + '_total')
                require(count is not None and count >= 0, 'Missing delivery grace observation')
                counts['grace_' + result] = int(count)
        if self.data['await_delivery']:
            counts.update(receipt_signal_counters(coupon))
            for outcome in ('direct', 'notified', 'timeout'):
                observed = value(coupon, 'mall_coupon_issue_receipt_total', f'outcome="{outcome}"')
                require(observed is not None, 'Missing coupon receipt observation counter')
                counts['delivery_' + outcome] = int(observed)
        for member, port in order_members(self.apps).items():
            part = self.order_counters(port)
            for key, counter in part.items():
                counts[key] = counts.get(key, 0) + counter
            if self.data['workload'] == 'replica':
                counts[member + '_captures'] = part['guarded_committed']
                counts[member + '_postings'] = part['posted']
        return counts

    def observed_coupon_counters(self, payload):
        return {}

    def observed_order_counters(self, payload):
        return {}

    def order_counters(self, port):
        order = fetch(port, 'prometheus')
        counts = self.observed_order_counters(order)
        for key in ('posted', 'quarantined', 'invalid', 'failed', 'split', 'bulk_orders'):
            val = value(order, 'mall_order_payment_merchant_' + key + '_total')
            require(val is not None, 'Missing merchant counter ' + key)
            counts[key] = int(val)
        if self.data['delivery_pair']:
            require(order_assignment(order) == self.data['order_assignment'], 'Order partition assignments changed')
        if self.data['workload'] in OBSERVED_LAYOUTS:
            guarded = self.data.get('combined_binding', self.data['optimized_pricing'])
            require(value(order, 'mall_order_coupon_bind_guarded') == int(guarded),
                    'Unexpected guarded coupon setting')
            require(value(order, 'mall_order_outbox_wake_delay_ms') == self.data['outbox_wake_delay_ms'],
                    'Unexpected outbox wake delay setting')
        require(value(order, 'mall_order_payment_capture_guarded_percent') == self.data['guarded_capture_percent'],
                'Unexpected capture rollout')
        require(value(order, 'mall_order_payment_merchant_poll_merge_enabled') == int(self.data['merge_merchant_poll']),
                'Unexpected poll grouping')
        for key in ('poll_calls', 'poll_merged', 'poll_records', 'timestamp_unusable'):
            val = value(order, 'mall_order_payment_merchant_' + key + '_total')
            require(val is not None, 'Missing merchant polling counter')
            counts[key] = int(val)
        if self.data['await_posting']:
            for outcome in ('direct', 'notified', 'timeout'):
                observed = value(order, 'mall_order_payment_receipt_read_total', f'outcome="{outcome}"')
                require(observed is not None, 'Missing posting observation counter')
                counts['read_' + outcome] = int(observed)
        for key in ('committed', 'rechecked'):
            val = value(order, 'mall_order_payment_capture_guarded_' + key + '_total')
            require(val is not None, 'Missing charge flow counter')
            counts['guarded_' + key] = int(val)
        return counts

    def service_ticks(self):
        ticks = {}
        for service, process in self.apps.items():
            fields = Path(f'/proc/{process.pid}/stat').read_text().rsplit(')', 1)[1].split()
            ticks[service] = int(fields[11]) + int(fields[12])
        return ticks

    def read_timers(self):
        return {app: profile.timer_snapshot(fetch(port, 'prometheus')) for app, port in self.ports.items()}

    def driver_environment(self):
        return dict(GITHUB_ACTIONS='true', JWT_SECRET=self.jwt, PATH=os.environ['PATH'],
                    CHECKOUT_GATEWAY_PORT=str(PORTS['gateway']), CHECKOUT_SECOND_STACK=str(SECOND_STACK).lower(),
                    CHECKOUT_EARLY_RECEIPT=str(self.data['first_coupon_read_ms'] == 400).lower(),
                    CHECKOUT_AWAIT_DELIVERY=str(self.data['await_delivery']).lower(),
                    CHECKOUT_AWAIT_POSTING=str(self.data['await_posting']).lower(),
                    CHECKOUT_CREATION_PAIR=str(self.data['creation_pair']).lower(),
                    CHECKOUT_DELIVERY_PAIR=str(self.data['delivery_pair']).lower(),
                    CHECKOUT_POSTING_PAIR=str(self.data['posting_pair']).lower(),
                    CHECKOUT_PAGE_MODE=self.data['workload'] if self.data['page_reads'] else '',
                    CHECKOUT_SCALE=str(self.data['workload'] == 'target').lower(),
                    CHECKOUT_FOCUSED_QUOTE=str(self.data['focused_quote']).lower(),
                    CHECKOUT_CAPTURE_PERCENT=str(self.data['guarded_capture_percent']))

    def driver_environment_for(self, row=None):
        return self.driver_environment()

    def is_plain_row(self, row):
        case = row.get('cost_case')
        if getattr(self, 'data', {}).get('experiment') != 'component-wallet-cost':
            require(case is None, 'Cost case is only valid for component-wallet-cost')
            return False
        require(case in ('plain', 'held', 'live'), 'Unexpected cost case')
        return case == 'plain'

    def driver_command(self, first, rate, seconds, step):
        return ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-checkout.cjs', str(first), str(rate),
                str(seconds), step]

    def prep(self, index, first, rate, seconds):
        self.phase(f'preparing bound orders for {rate}/s')
        count = rate * seconds
        pace = preparation_rate(self.data['workload'], count)
        env = self.driver_environment()
        prepared = json.loads(execute(self.driver_command(first, rate, seconds, 'prepare'), env, timeout=count // pace + 110))
        require(len(prepared['rows']) == count and prepared['requests'].get('apply') == count
                and not set(prepared['requests']).intersection({'pay', 'payment_lookup'}), 'Incomplete preparation')
        self.data.setdefault('preparation', []).append(
            dict(index=index, rate=rate, pace=pace, prepared=count, seconds=prepared['elapsed'], requests=prepared['requests'],
                 first=first, activity=prepared['activity'], template=prepared['template']))
        self.settle(f'prepared cohort {index}')
        activity = prepared['activity']
        require(re.fullmatch('[1-9][0-9]{0,18}', activity), 'Invalid activity')
        check = self.sql(f"""
            SELECT COUNT(*), COUNT(DISTINCT o.user_id), COUNT(DISTINCT o.coupon_id),
                IFNULL(SUM(c.order_id IS NOT NULL OR l.order_id IS NOT NULL),0)
            FROM mall_order.seckill_order o
            LEFT JOIN mall_order.local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id
            LEFT JOIN mall_order.order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id
            WHERE o.activity_id={activity} AND o.user_id BETWEEN {first} AND {first + count - 1}
                AND o.status=0 AND o.pay_amount=0.90 AND o.coupon_id IS NOT NULL
                AND o.create_time > NOW() - INTERVAL 12 MINUTE
        """)
        require(list(map(int, check.split())) == [count, count, count, 0], 'Incomplete or stale bound orders')
        if self.data['workload'] == 'bound-capture':
            self.check_bound_receipts(prepared, first, count)
            self.data['preparation'][-1]['matched'] = count
        return prepared

    def check_bound_receipts(self, prepared, first, count):
        activity, template = prepared['activity'], prepared['template']
        require(all(re.fullmatch('[1-9][0-9]{0,18}', value) for value in (activity, template)),
                'Invalid payment preparation identifiers')
        raw = self.sql(f"""
            SELECT o.user_id,o.order_id,o.coupon_id,r.kafka_partition,r.kafka_offset,
                   CONCAT(r.admission_epoch,':',r.allocation_slot,':',r.allocation_version)
            FROM mall_order.seckill_order o
            JOIN mall_order.seckill_kafka_durable_record r ON r.user_id=o.user_id AND r.order_id=o.order_id
            JOIN mall_coupon.user_coupon w ON w.user_id=o.user_id AND w.id=o.coupon_id AND w.order_id=o.order_id
            JOIN mall_coupon.coupon_settlement s ON s.user_id=o.user_id AND s.user_coupon_id=w.id AND s.order_id=o.order_id
            JOIN mall_coupon.coupon_claim_issue i ON i.claim_id=w.id AND i.user_id=o.user_id AND i.template_id=w.template_id
            WHERE o.activity_id={activity} AND r.activity_id=o.activity_id AND r.state='CREATED'
              AND r.request_key=i.request_key AND i.request_key=CONCAT('checkout-',{template},'-',o.user_id)
              AND w.template_id={template} AND s.template_id={template} AND w.status=3 AND s.status=0
              AND o.status=0 AND o.stock_bucket=-3 AND o.total_amount=1 AND o.pay_amount=0.90
              AND o.discount_amount=0.10 AND s.pay_amount=o.pay_amount AND s.discount_amount=o.discount_amount
              AND i.delivered_at IS NOT NULL AND o.create_time > NOW() - INTERVAL 12 MINUTE
        """)
        rows = [tuple(line.split()) for line in raw.splitlines() if line.strip()]
        require(match_receipts(rows, prepared['rows'], count, first, self.lanes), 'Unmatched prebound receipts')

    def capture_profiles(self):
        if not self.profiling or not self.sample_windows:
            return
        source = ROOT / 'perf' / 'chain' / 'CheckoutProfile.java'
        execute(['javac', '-proc:none', '-d', str(self.directory), str(source)])
        for app, proc in self.apps.items():
            recording = self.directory / (app + '.jfr')
            execute(['jcmd', str(proc.pid), 'JFR.dump', 'name=checkout', 'filename=' + str(recording)])
            spans = [str(v) for pair in self.sample_windows for v in pair]
            output = execute(['java', '-Xmx160m', '-XX:ActiveProcessorCount=1', '-cp', str(self.directory),
                              'CheckoutProfile', str(recording), *spans], timeout=60)
            for line in output.splitlines():
                index, category, label, value = line.split('\t')
                sample = self.data['stages'][int(index)]
                sample.setdefault('jfr', {}).setdefault(app, {}).setdefault(category, {})[label] = int(value)
            self.save()

    def delivery_sample(self, elapsed=None):
        gauge = fetch(PORTS['gateway'], 'prometheus')
        lag = value(gauge, 'mall_gateway_adaptive_kafka_lag')
        return lag, sample_routes(gauge, elapsed) if elapsed is not None else None

    def run_driver(self, first, rate, seconds, prepared=None, setup_payload=None):
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as payload:
            require(prepared is None or setup_payload is None, 'Cannot mix bound payment preparation with journey setup')
            require(setup_payload is None or getattr(self, 'data', {}).get('experiment') == 'component-wallet-cost',
                    'Setup payload is only valid for component-wallet-cost')
            scope = 'bound-payment' if prepared is not None else 'journey'
            cmd = self.driver_command(first, rate, seconds, scope)
            if prepared is not None:
                payload.write(json.dumps(prepared).encode())
                payload.seek(0)
            elif setup_payload is not None:
                payload.write(setup_payload.encode('utf8'))
                payload.seek(0)
            if self.measure_stages:
                sql_before = profile.statement_snapshot(self.sql)
                timer_before = self.read_timers()
                sched_before = {app: profile.scheduler(proc.pid) for app, proc in self.apps.items()}
                core_before = profile.cpu_snapshot(self.pids)
            ticks = cpu_ticks()
            service_start = self.service_ticks()
            compilers = {k: compiler_ticks(app.pid) for k, app in self.apps.items()}
            pressure = []
            sampled_locks = collections.Counter()
            snapshots = 0
            peak_lag = 0
            unavailable = 0
            started = time.monotonic()
            env = self.driver_environment()
            with subprocess.Popen(cmd, cwd=ROOT, env=env, stdin=payload, stdout=out, stderr=subprocess.PIPE, text=True) as job:
                try:
                    while job.poll() is None:
                        self.check_apps()
                        require(time.monotonic() - started < seconds + 125, 'Buyer deadline exceeded')
                        try:
                            lag, sample = self.delivery_sample(time.monotonic() - started)
                            pressure.append(sample)
                            if lag is None or lag < 0:
                                unavailable += 1
                            else:
                                peak_lag = max(peak_lag, int(lag))
                        except OSError:
                            unavailable += 1
                        if self.data['workload'] in OBSERVED_LAYOUTS:
                            sampled_locks.update(profile.lock_wait_snapshot(self.sql))
                            snapshots += 1
                        time.sleep(1)
                    if job.returncode:
                        reason = job.stderr.read().strip()
                        raise RuntimeError('Driver ' + (reason if re.fullmatch('[a-z0-9_]{1,64}', reason) else 'exited'))
                finally:
                    stop_app(job)
            out.seek(0)
            result = json.load(out)
        elapsed = time.monotonic() - started
        end_ticks = cpu_ticks()
        end_services = self.service_ticks()
        end_compilers = {k: compiler_ticks(app.pid) for k, app in self.apps.items()}
        require(result['scope'] == scope and result['clock_ms'][1] > result['clock_ms'][0], 'Invalid scope or clock')
        if prepared is not None:
            require(result['activity'] == prepared['activity'] and result['template'] == prepared['template']
                    and set(result['requests']) <= {'pay', 'payment_lookup'}, 'Preparation leaked into payment window')
        if self.profiling:
            self.sample_windows.append(result.pop('clock_ms'))
        if self.measure_stages:
            core_after = profile.cpu_snapshot(self.pids)
            result['cores'] = profile.core_delta(core_before, core_after)
            result['scheduler'] = {app: profile.schedule_delta(sched_before[app], profile.scheduler(proc.pid))
                                   for app, proc in self.apps.items()}
            timer_after = self.read_timers()
            result['timers'] = {app: profile.timer_delta(timer_before[app], timer_after[app]) for app in self.ports}
            result['sql_statements'] = profile.statement_delta(sql_before, profile.statement_snapshot(self.sql))
        result['host_cpu'] = profile.cpu_breakdown(ticks, end_ticks)
        clk = os.sysconf('SC_CLK_TCK')
        result['mean_service_cores'] = {k: round((t - service_start[k]) / clk / elapsed, 3)
                                        for k, t in end_services.items()}
        if self.data.get('experiment') in ('component-wallet-cost', 'component-wallet-capacity',
                                           'component-event-batch', 'component-event-ack', 'component-event-idle',
                                           'component-event-created', 'component-event-intake', 'component-event-jit',
                                           'component-event-cpu', 'component-event-coupon-fetch',
                                           'component-event-coupon-reverse', 'component-event-debit',
                                           'component-event-debit-reverse', 'component-event-wallet-fetch',
                                           'component-event-wallet-reverse', 'component-event-hold',
                                           'component-event-hold-reverse', 'component-event-submit',
                                           'component-event-submit-reverse', 'component-event-index',
                                           'component-event-index-reverse', 'component-event-share',
                                           'component-event-share-reverse', 'component-event-compat',
                                           'component-event-compat-reverse', 'component-event-assist',
                                           'component-event-assist-reverse', 'component-event-broker',
                                           'component-event-broker-reverse', 'component-event-order-fetch',
                                           'component-event-order-fetch-reverse', 'component-event-order-offset',
                                           'component-event-order-offset-reverse', 'component-event-order-one',
                                           'component-event-order-one-reverse', 'component-event-merchant',
                                           'component-event-merchant-reverse', 'component-event-order-codec',
                                           'component-event-order-codec-reverse', 'component-event-headers',
                                           'component-event-headers-reverse', 'component-event-crypto',
                                           'component-event-crypto-reverse'):
            record_service_cost(result, service_start, end_services, clk, elapsed)
        result['observed_compiler_cpu_ms'] = {}
        for service, app in self.apps.items():
            current = end_compilers[service]
            earlier = compilers[service]
            ticks_used = sum(current[t] - earlier[t] for t in current.keys() & earlier.keys())
            result['observed_compiler_cpu_ms'][service] = (round(1000 * ticks_used / os.sysconf('SC_CLK_TCK'))
                                                           if current.keys() & earlier.keys() else None)
        result['admission_samples'] = pressure
        if snapshots:
            result['lock_observations'] = dict(samples=snapshots, wait_edges=dict(sampled_locks))
        result.update(lag_peak=peak_lag, missed_lag_samples=unavailable, cpu_busy_pct=busy_pct(ticks, end_ticks))
        return result

    def accounting(self, row):
        act, tpl, first, total = (row[k] for k in ('activity', 'template', 'first', 'planned'))
        require(all(re.fullmatch('[1-9][0-9]{0,18}', str(k)) for k in (act, tpl, first, total)), 'Invalid accounting identity')
        cohort = f'user_id BETWEEN {first} AND {first + total - 1}'
        fields = dict(orders=f'mall_order.seckill_order WHERE activity_id={act}',
                      charges=f'mall_order.local_channel_charge WHERE {cohort}',
                      postings=f'mall_order.order_payment_ledger WHERE {cohort}',
                      issues=f'mall_coupon.coupon_claim_issue WHERE template_id={tpl}',
                      wallet=f'mall_coupon.user_coupon WHERE template_id={tpl}',
                      settlements=f'mall_coupon.coupon_settlement WHERE template_id={tpl}',
                      records=f'mall_order.seckill_kafka_durable_record WHERE activity_id={act}')
        parts = [f'(SELECT COUNT(*) FROM {q})' for q in fields.values()]
        counts = self.sql(f"""
            SELECT {','.join(parts)}, a.sold_count, a.total_stock, t.received, t.total, t.status,
              (SELECT COALESCE(SUM(quantity),0) FROM mall_seckill.seckill_sold_contribution WHERE activity_id={act}),
              (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_quarantine)
            FROM mall_seckill.seckill_activity a JOIN mall_coupon.coupon_template t ON t.id={tpl} WHERE a.id={act}
        """)
        names = [*fields, 'sold', 'stock', 'received', 'quota', 'closed', 'contributions', 'quarantine']
        return dict(zip(names, map(int, counts.split()), strict=True))

    def audit(self, row, receipts):
        lanes, total = self.lanes, row['planned']
        plain = self.is_plain_row(row)
        expected = dict.fromkeys(('orders','charges','postings','issues','wallet','settlements','records',
                                  'sold','stock','received','quota','contributions'), total)
        expected.update(closed=2, quarantine=0)
        if self.redis_issuance:
            expected.update(issues=0, received=0)
        if plain:
            expected.update(wallet=0, settlements=0, issues=0, received=0)
        deadline = time.monotonic() + 35
        while True:
            counts = self.accounting(row)
            row['audit'] = counts
            if counts == expected:
                break
            if row['paid'] != total or time.monotonic() >= deadline:
                return False
            time.sleep(1)
        found = self.verified_payments(row)
        row['matched_receipts'] = len(found)
        if not match_receipts(found, receipts, total, row['first'], lanes, plain=plain):
            return False
        return self.inventory(row, receipts)

    def verified_payments(self, row):
        act, tpl, lanes = row['activity'], row['template'], self.lanes
        if self.is_plain_row(row):
            matches = self.sql(f"""
                SELECT o.user_id,o.order_id,'0',r.kafka_partition,r.kafka_offset,
                       CONCAT(r.admission_epoch,':',r.allocation_slot,':',r.allocation_version)
                FROM mall_order.seckill_order o
                JOIN mall_order.local_channel_charge c ON c.user_id=o.user_id AND c.order_id=o.order_id
                JOIN mall_order.order_payment_ledger l ON l.user_id=o.user_id AND l.order_id=o.order_id
                JOIN mall_order.seckill_kafka_durable_record r ON r.user_id=o.user_id AND r.order_id=o.order_id
                WHERE o.activity_id={act} AND r.activity_id=o.activity_id AND r.state='CREATED'
                  AND r.request_key=CONCAT('checkout-',{tpl},'-',o.user_id)
                  AND MOD(o.user_id,{lanes})=MOD(r.allocation_slot-1,{lanes}) AND MOD(o.user_id,{lanes})=MOD(r.stock_bucket,{lanes})
                  AND o.coupon_id IS NULL AND o.status=1 AND o.stock_bucket=-3 AND o.event_flags=0
                  AND o.total_amount=1 AND o.pay_amount=1.00 AND o.discount_amount=0
                  AND c.captured_amount=o.pay_amount AND l.captured_amount=o.pay_amount
                  AND c.next_attempt IS NULL AND c.refunded_at IS NULL AND l.refunded_at IS NULL AND l.refunded_amount=0
                  AND l.state='PAID' AND l.reason='SETTLED' AND l.paid_at=c.captured_at AND o.pay_time=c.captured_at
            """)
            return [tuple(s.split('\t')) for s in matches.splitlines()]
        issue = "JOIN mall_coupon.coupon_claim_issue i ON i.claim_id=w.id AND i.user_id=o.user_id AND i.template_id=w.template_id"
        key = "i.request_key"
        delivered = "i.delivered_at IS NOT NULL"
        if self.redis_issuance:
            issue, key, delivered = "", "w.request_key", "w.request_key IS NOT NULL"
        matches = self.sql(f"""
            SELECT o.user_id,o.order_id,o.coupon_id,r.kafka_partition,r.kafka_offset,
                   CONCAT(r.admission_epoch,':',r.allocation_slot,':',r.allocation_version)
            FROM mall_order.seckill_order o
            JOIN mall_order.local_channel_charge c ON c.user_id=o.user_id AND c.order_id=o.order_id
            JOIN mall_order.order_payment_ledger l ON l.user_id=o.user_id AND l.order_id=o.order_id
            JOIN mall_coupon.user_coupon w ON w.user_id=o.user_id AND w.id=o.coupon_id AND w.order_id=o.order_id
            JOIN mall_coupon.coupon_settlement s ON s.user_id=o.user_id AND s.user_coupon_id=w.id AND s.order_id=o.order_id
            {issue}
            JOIN mall_order.seckill_kafka_durable_record r ON r.user_id=o.user_id AND r.order_id=o.order_id
            WHERE o.activity_id={act} AND r.activity_id=o.activity_id AND r.state='CREATED'
              AND r.request_key={key} AND {key}=CONCAT('checkout-',{tpl},'-',o.user_id)
              AND MOD(o.user_id,{lanes})=MOD(r.allocation_slot-1,{lanes}) AND MOD(o.user_id,{lanes})=MOD(r.stock_bucket,{lanes})
              AND w.template_id={tpl} AND s.template_id={tpl} AND w.status=1 AND s.status=1
              AND o.status=1 AND o.stock_bucket=-3 AND o.event_flags=0 AND o.total_amount=1 AND o.pay_amount=0.90
              AND o.discount_amount=0.10 AND c.captured_amount=o.pay_amount AND l.captured_amount=o.pay_amount
              AND s.pay_amount=o.pay_amount AND s.discount_amount=o.discount_amount AND {delivered}
              AND c.next_attempt IS NULL AND c.refunded_at IS NULL AND l.refunded_at IS NULL AND l.refunded_amount=0
              AND l.state='PAID' AND l.reason='SETTLED' AND l.paid_at=c.captured_at AND o.pay_time=c.captured_at
        """)
        return [tuple(s.split('\t')) for s in matches.splitlines()]

    def inventory(self, row, receipts):
        act, tpl, total = row['activity'], row['template'], row['planned']
        width = self.data['buckets']
        if width > 1:
            rows = self.sql(f"""
                SELECT bucket_id,quota,issued,confirmed FROM mall_coupon.coupon_template_bucket
                WHERE template_id={tpl} ORDER BY bucket_id
            """)
            buckets = [list(map(int, line.split())) for line in rows.splitlines()]
            row['buckets'] = buckets
            demand = [0] * width
            for item in receipts:
                demand[item[0] % width] += 1
            if len(buckets) != width or sum(b[1] for b in buckets) != total or any(
                    b != [k, demand[k], demand[k], demand[k]] for k, b in enumerate(buckets)):
                return False
        prefix = 'seckill:{' + act + '}:'
        cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw']
        owners = int(execute(cli + ['HLEN', prefix + 'kd:owners']))
        stock = execute(cli + ['MGET', *[prefix + 'stock:' + str(i) for i in range(16)]]).splitlines()
        row.update(owners=owners, redis_stock=stock)
        return owners == total and len(stock) == 16 and all(s == '0' for s in stock)

    def settlement_states(self, template):
        require(re.fullmatch('[1-9][0-9]{0,18}', str(template)), 'Invalid settlement cohort')
        data = self.sql(f"""
            SELECT 'ledger', s.status, COUNT(*), SUM(CASE
              WHEN w.id IS NULL THEN 1
              WHEN s.status=0 AND (w.status<>3 OR NOT (w.order_id <=> s.order_id)) THEN 1
              WHEN s.status=1 AND (w.status<>1 OR NOT (w.order_id <=> s.order_id)) THEN 1
              WHEN s.status IN (2,3) AND (w.order_id <=> s.order_id) THEN 1
              ELSE 0 END)
            FROM mall_coupon.coupon_settlement s
            LEFT JOIN mall_coupon.user_coupon w ON w.id=s.user_coupon_id AND w.user_id=s.user_id AND w.template_id=s.template_id
            WHERE s.template_id={template} GROUP BY s.status
            UNION ALL
            SELECT 'wallet', status, COUNT(*), 0 FROM mall_coupon.user_coupon
            WHERE template_id={template} GROUP BY status
        """)
        return settlement_summary(data)

    def closed(self, row):
        act = row['activity']
        product = 'BENCH-' + str(row['first'])
        require(re.fullmatch(r'BENCH-5[0-9]{8}', product), 'Invalid product')
        state = self.sql(f"""
            SELECT a.status,a.sold_count,i.total_stock,i.available,q.quantity,q.closed
            FROM mall_seckill.seckill_activity a
            JOIN mall_seckill.sku_activity_allocation q ON q.activity_id=a.id
            JOIN mall_seckill.sku_inventory i ON i.product_code='{product}'
            WHERE a.id={act} AND BINARY a.product_code='{product}'
                AND BINARY q.product_code='{product}' AND BINARY i.product_code='{product}'
        """)
        row['closing_inventory'] = list(map(int, state.split()))
        if not row['closing_inventory'] or row['closing_inventory'][0] != 2:
            return False
        final = self.accounting(row)
        row['final_counts'] = final
        total, sold = row['planned'], final['sold']
        if row['closing_inventory'] != [2, sold, total, total - sold, total, 1]:
            return False
        if not (final['orders'] == final['records'] == final['contributions'] == sold <= total
                and final['wallet'] <= total
                and final['received'] == final['issues'] == (0 if self.redis_issuance else final['wallet'])
                and final['quarantine'] == row['delta']['quarantined'] == row['delta']['invalid'] == 0):
            return False
        plain = self.is_plain_row(row)
        matched = self.verified_payments(row)
        row['verified_payments'] = len(matched)
        row['settlement_states'] = self.settlement_states(row['template'])
        if not settlement_matches(row['settlement_states'], final, len(matched), plain=plain):
            return False
        receipts = self.expected_receipts[act]
        if not reconcile_postings(row, matched, receipts, plain=plain):
            return False
        if row['audit_passed'] and final != row['audit']:
            return False
        if 'recovery' not in row:
            checks = recovery_identities(row, matched, receipts, self.unconfirmed[act], plain=plain)
            if checks:
                result = json.loads(execute(self.driver_command(row['first'], 1, 1, 'recover'),
                                            self.driver_environment_for(row), data=json.dumps(checks), timeout=45))
                require(result == dict(confirmed=len(checks), reads=2 * len(checks)), 'Incomplete payment recovery')
                row['recovery'] = dict(result, replay=row['kind'] == 'single')
        return True

    def measure(self, index, kind, rate, seconds):
        self.phase(f'{kind} {rate}/s for {seconds}s')
        until(self.ready, 30, 'Guards did not reopen')
        first_buyer = first_identity(self.data['workload'], index, rate, seconds)
        payment_only = kind == 'bound' or (self.data['workload'] in PAYMENT_RUNS and kind == 'probe')
        if kind == 'bound':
            kind = 'probe'
        prepared = self.prep(index, first_buyer, rate, seconds) if payment_only else None
        if payment_only:
            self.phase(f'bound payment {rate}/s for {seconds}s')
        before = self.counters()
        row = self.run_driver(first_buyer, rate, seconds, prepared)
        receipts = row.pop('receipts')
        require(row['first'] == first_buyer and row['rate'] == rate and row['seconds'] == seconds
                and row['planned'] == rate * seconds, 'Unexpected buyer schedule')
        require(row['inflight_limit'] == self.data['inflight_limit'] and row['peak'] <= row['inflight_limit'],
                'Unexpected driver limit')
        self.expected_receipts[row['activity']] = receipts
        self.unconfirmed[row['activity']] = row.pop('unconfirmed')
        row.update(kind=kind, audit_passed=False, expiry_confirmed=False)
        self.data['stages'].append(row)
        self.save()
        audited = self.audit(row, receipts)
        after = self.counters()
        delta = {k: after[k] - v for k, v in before.items()}
        row['delta'] = delta
        row['result_503'] = result_evidence(row)
        if self.data['gateway_observation']:
            verify_gateway_observation(row, self.data['workload'])
        if self.data['creation_pair']:
            verify_creation_pair(row)
        if self.data['delivery_pair']:
            verify_delivery_pair(row)
        elif self.data.get('coupon_trial'):
            verify_coupon_groups(row, self.data.get('grace_coverage', 50))
            if self.data['creation_pair']:
                verify_readiness_groups(row)
                if self.data.get('order_wait_trial'):
                    verify_wait_groups(row)
            elif self.data.get('first_signal'):
                require(self.data.get('experiment') == 'checkout-signal' and self.data['second_stack']
                        and row['creation_wait_reads'] <= row['requests'].get('result', 0), 'Unexpected awaited order reads')
            else:
                require(row['creation_wait_reads'] == 0, 'Order notification would confound the coupon trial')
        if self.data['page_reads']:
            verify_page_observations(row, self.data['workload'])
        if self.data['workload'] == 'replica':
            row['replicas'] = {member: {k: delta[member + '_' + k] for k in ('captures', 'postings')}
                               for member in order_members(self.apps)}
        cost_experiment = self.data.get('experiment') == 'component-wallet-cost'
        if not cost_experiment:
            require(row.get('cost_case') is None, 'Cost case is only valid for component-wallet-cost')
        if self.data['await_delivery'] and payment_only:
            require(self.data['workload'] == 'bound-capture'
                    and not any(delta['delivery_' + k] for k in ('direct', 'notified', 'timeout')),
                    'Coupon delivery leaked into payment window')
        elif self.data['await_delivery'] and cost_experiment and row.get('cost_case') in ('plain', 'held'):
            require(not any(delta['delivery_' + k] for k in ('direct', 'notified', 'timeout')),
                    'Coupon delivery leaked into non-live cost window')
        elif self.data['await_delivery'] and row['paid'] == row['planned']:
            require(sum(delta['delivery_' + k] for k in ('direct', 'notified', 'timeout')) == row['paid'],
                    'Delivery waits do not match paid buyers')
            require(0 <= delta['signal_early'] <= delta['delivery_notified'], 'Invalid early confirmation coverage')
            require(delta['signal_saturated'] + delta['signal_duplicate'] <= delta['delivery_direct'],
                    'Invalid receipt wait fallback count')
            reads = row['requests'].get('receipt', 0)
            if self.data.get('experiment') == 'component-green':
                reads += row['requests'].get('expedite', 0)
            require(reads >= delta['delivery_timeout'],
                    'Missing read after pending receipt')
        paired = self.data['posting_pair'] and payment_only
        if paired:
            verify_posting_pair(row)
        if self.data['await_posting'] and row['paid'] == row['planned']:
            expected_reads = row['paid'] // 2 if paired else row['paid']
            require(sum(delta['read_' + k] for k in ('direct', 'notified', 'timeout')) == expected_reads,
                    'Initial wait observations do not match paid buyers')
        require(capture_totals_match(row, self.data['guarded_capture_percent']), 'Unverified capture group counts')
        row['audit_passed'] = (audited and min(delta.values()) >= 0 and delta['posted'] == row['paid']
                               and not any(delta[k] for k in ('quarantined', 'invalid', 'failed', 'split')))
        row['status'] = 'completed' if row['audit_passed'] and not row['failures'] and row['paid'] == row['planned'] else 'incomplete'
        row['steady'] = json.loads(execute(['node', '-e',
            "const r=JSON.parse(require('node:fs').readFileSync(0));"
            "console.log(JSON.stringify(require('./perf/chain/steady-state.cjs').evaluateSteadyState(r.per_second,r)))"],
            data=json.dumps(row)))
        ss = row['steady']
        start, end = ss['from_second'], ss['to_second']
        bins = row['capture_bins']
        require(len(bins) == seconds and all(type(n) is int and n >= 0 for n in bins)
                and sum(bins) <= row['captured'] <= row['launched'], 'Capture timing mismatch')
        row['middle_captures'] = sum(bins[start:end]) if start is not None else None
        row['middle_capture_tps'] = (round(row['middle_captures'] / (end - start), 6)
                                     if start is not None and end > start else None)
        totals = row['per_second']['totals']
        require(row['paid'] == totals['total_paid'] and sum(row['requests'].values()) == totals['total_calls']
                and totals['total_arrivals'] == row['launched'] and totals['final_inflight'] == 0, 'Driver totals mismatch')
        row['including_tail_tps'] = round(row['paid'] / row['per_second']['total_seconds'], 3)
        row['window_tps'] = round(totals['window_paid'] / row['per_second']['window_seconds'], 3)
        row['window_http_qps'] = round(totals['window_calls'] / row['per_second']['window_seconds'], 3)
        print(json.dumps(dict(kind=kind, rate=rate, paid=row['paid'], failures=row['failures'], audit=row['audit'],
                              steady=row['steady'], delta=delta, lag_peak=row['lag_peak'])), flush=True)
        self.save()
        return row

    def settle(self, source='warmup'):
        self.phase(source + ' drain')
        deadline = time.monotonic() + 40
        samples = []
        consecutive = 0
        while time.monotonic() < deadline:
            before = cpu_ticks()
            time.sleep(2)
            after = cpu_ticks()
            lag, _ = self.delivery_sample()
            busy = busy_pct(before, after)
            samples.append(dict(lag=lag, busy=busy))
            self.data.setdefault('drain_samples', {})[source] = samples
            if source == 'warmup':
                self.data['warmup_drain'] = samples
            ready = drain_ready(self.data['workload'], self.servers, busy, lag, lag == 0 and self.ready())
            consecutive = consecutive + 1 if ready else 0
            if consecutive >= 3:
                return
        raise RuntimeError('Warmup did not drain')

    def schedule(self):
        mode = self.data['workload']
        return boot_plan(mode) + probe_plan(mode)

    def run(self):
        mode = self.data['workload']
        self.phase('isolated listener preflight')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        check_lab_ports(LAB_PORTS, ephemeral, check_loopback)
        self.dependencies()
        self.launch()
        schedule = self.schedule()
        if mode == 'target':
            self.data['objective'] = evaluate_goal([])
        replica_probes = 0
        for index, step in enumerate(schedule):
            if mode == 'target' and step[1] > RATES[-1]:
                require(shutil.disk_usage(ROOT).free >= 8 * 1024**3, 'Insufficient space before high input')
            row = self.measure(index, *step)
            if (row['status'] != 'completed' or row['late'] or row['dropped'] or row['missed_lag_samples']
                    or row.get('delivery_overdue_samples')):
                break
            if row['kind'] in ('probe', 'conditioning', 'primer') and not row['steady']['eligible']:
                break
            if mode == 'replica' and row['kind'] == 'probe':
                replica_probes += 1
                if replica_probes == 1:
                    self.withdraw_replica(row)
                elif replica_probes == 2:
                    self.start_service('order', 'returned', PEER_PORT, [])
                    self.settle('rejoin')
            if mode == 'target' and row['seconds'] == 60 and meets_window(row):
                before = self.data['stages'][-2]
                if before['rate'] == row['rate'] and meets_window(before):
                    break
            if row['kind'] == 'single' and mode in (*PAIRED_STACKS, 'replica'):
                self.settle('cold')
            elif row['kind'] == 'primer':
                self.settle('primer-' + str(row['rate']))
            elif row['kind'] == 'warmup':
                self.settle()
            elif step[0] == 'conditioning' and schedule[index + 1][0] == 'probe':
                self.settle('conditioning')
            elif step[0] == 'bound':
                self.settle(f'payment cohort {index}')
        self.phase('expiry reconciliation')
        self.capture_profiles()
        verified = self.data['stages']
        deadline = time.monotonic() + 160
        while any(not row['expiry_confirmed'] for row in verified):
            self.check_apps()
            for row in verified:
                if not row['expiry_confirmed']:
                    row['expiry_confirmed'] = self.closed(row)
            self.save()
            require(time.monotonic() < deadline, 'Closed activity accounting failed')
            if not all(row['expiry_confirmed'] for row in verified):
                time.sleep(5)
        eligible_probes = [r for r in verified if eligible(r)]
        accepted = qualifying_rates(mode, eligible_probes)
        self.data['highest_clean_by_scope'] = {scope: max(r['rate'] for r in eligible_probes if r['scope'] == scope)
                                                for scope in sorted({r['scope'] for r in eligible_probes})}
        self.data['highest_clean_input'] = max(accepted, default=None)
        if mode in ('warmed', *GATEWAY_RUNS):
            self.data['highest_repeated_input'] = repeated_input(eligible_probes)
        if mode == 'target':
            self.data['objective'] = evaluate_goal(verified)
        for row in verified:
            require(row['audit_passed'] or row['paid'] < row['planned'], 'Unresolved full-cohort accounting')
        if mode == 'replica':
            complete = replica_evidence(eligible_probes, self.data.get('withdrawal', {}))
            self.data['replica_evidence'] = complete
            require(complete, 'Handoff requires readiness withdrawal, uninterrupted reads and balanced capture and posting')
        self.data['measurement_valid'] = bool(accepted)
        self.data['passed'] = self.data['measurement_valid']
        self.save()
        require(accepted, 'No verified measurement')


def first_identity(mode, index, rate, seconds):
    stride = 1000000 if mode == 'target' else 100000
    first = 510000000 + index * stride
    require(0 < rate * seconds < stride and 510000000 <= first <= 600000000 - stride, 'Cohort exceeds namespace')
    return first


def meets_window(row):
    steady = row['steady']
    return (row['kind'] == 'probe' and row['scope'] == 'journey' and row['rate'] >= TARGET_TPS
            and row['status'] == 'completed' and steady['eligible'] and not row['missed_lag_samples']
            and steady['paid_tps'] >= TARGET_TPS and (steady['effective_inflight'] or 0) >= TARGET_INFLIGHT)


def evaluate_goal(rows):
    matched = [row for row in rows if meets_window(row) and eligible(row)]
    rate = repeated_input(matched)
    return dict(paid_tps=TARGET_TPS, effective_inflight=TARGET_INFLIGHT,
                repeated_input=rate, attained=rate is not None)


def capture_percent(mode):
    if mode in ('merchant-merged', 'merchant-reference', 'merchant-signal', 'payment-paired', 'warmed', 'replica', *GATEWAY_RUNS):
        return 100
    return 50 if mode == 'split' else 0


def verify_coupon_groups(row, coverage=50):
    require(coverage in (50, 100), 'Unknown notification rollout')
    arms = row['delivery_groups']
    if coverage == 100:
        require(arms['standard']['launched'] == arms['standard']['lookups'] == 0,
                'Unexpected standard arm in full notification trial')
    require(set(arms) == {'standard', 'extended'}, 'Missing delivery comparison')
    for field in ('launched', 'paid'):
        require(sum(arm[field] for arm in arms.values()) == row[field], 'Delivery cohort count mismatch')
    require(sum(arm['lookups'] for arm in arms.values()) == row['requests'].get('receipt', 0), 'Extra receipt read mismatch')
    for arm in arms.values():
        require(0 <= arm['retried'] <= min(arm['lookups'], arm['launched']) and 0 <= arm['paid'] <= arm['launched']
                and all((arm[label] or {}).get('count', 0) == arm['paid'] for label in ('coupon_ms', 'checkout_ms')),
                'Inconsistent delivery samples')
    if row['paid'] == row['planned']:
        delta = row['delta']
        expected = sum(uid % 100 * 37 % 100 < coverage for uid in range(row['first'], row['first'] + row['planned']))
        require(0 <= delta['grace_delivered'] <= delta['grace_extended'] <= delta['grace_selected']
                == arms['extended']['paid'] == expected, 'Unverified delivery grace assignments')


def verify_delivery_pair(row):
    verify_coupon_groups(row)
    if row['paid'] == row['planned']:
        delta = row['delta']
        observed = sum(delta['creation_' + k] for k in ('direct', 'signalled', 'timeout', 'skipped'))
        require(observed > 0 or row['kind'] != 'probe', 'No fresh order notification requests')
        require(observed <= row['paid'], 'Extra order notification requests')


def verify_readiness_groups(row):
    cells = row['readiness_groups']
    coupon_modes = ('standard', 'extended')
    order_modes = ('poll', 'signal')
    require(set(cells) == {c + '_' + o for c in coupon_modes for o in order_modes}, 'Missing checkout cohorts')
    require(row['creation_wait_reads'] == row['creation_groups']['signal']['waited'], 'Untracked order waits')
    for cell in cells.values():
        require(0 <= cell['paid'] <= min(cell['launched'], cell['reads'])
                and 0 <= cell['waited'] <= min(cell['launched'], cell['reads']) and cell['lookups'] >= 0,
                'Invalid checkout cohort counts')
        require(all((cell[metric] or {}).get('count', 0) == cell['paid']
                    for metric in ('order_ms', 'coupon_ms', 'ready_ms', 'checkout_ms'))
                and (cell['stages_ms'] or {}).get('samples', 0) == cell['paid'], 'Unmatched checkout latencies')
    for name in coupon_modes:
        for field in ('launched', 'paid', 'lookups'):
            require(sum(cells[name + '_' + o][field] for o in order_modes) == row['delivery_groups'][name][field],
                    'Coupon cohort sum mismatch')
    for name in order_modes:
        for field in ('launched', 'paid', 'reads', 'waited'):
            require(sum(cells[c + '_' + name][field] for c in coupon_modes) == row['creation_groups'][name][field],
                    'Order cohort sum mismatch')
    if row['planned'] == row['launched']:
        expected = collections.Counter()
        for index in range(row['planned']):
            coupon = 'extended' if (row['first'] + index) % 100 * 37 % 100 < 50 else 'standard'
            order = 'signal' if (index // 8 + index) % 2 == 0 else 'poll'
            expected[coupon + '_' + order] += 1
        require(all(cell['launched'] == expected[key] for key, cell in cells.items()), 'Checkout assignment mismatch')
        if row['kind'] == 'probe' and row['paid'] == row['planned']:
            require(all(cells[c + '_signal']['waited'] > 0 for c in coupon_modes), 'Unexercised order wait')


def verify_wait_groups(row):
    groups = row['order_wait_groups']
    coupons = ('standard', 'extended')
    policies = ('short', 'long')
    require(set(groups) == {c + '_' + p for c in coupons for p in policies}, 'Missing order wait cohorts')
    for arm in groups.values():
        require(0 <= arm['paid'] <= min(arm['launched'], arm['reads']) and arm['lookups'] >= 0
                and 0 <= arm['waited'] <= min(arm['reads'], arm['launched']), 'Invalid order wait counts')
        require(all((arm[k] or {}).get('count', 0) == arm['paid']
                    for k in ('order_ms', 'coupon_ms', 'ready_ms', 'checkout_ms'))
                and (arm['stages_ms'] or {}).get('samples', 0) == arm['paid'], 'Invalid order wait timings')
    for c in coupons:
        for key in ('launched', 'paid', 'reads', 'waited', 'lookups'):
            require(sum(groups[c + '_' + p][key] for p in policies) == row['readiness_groups'][c + '_signal'][key],
                    'Order wait comparison disagrees with parent cohort')
    if row['launched'] == row['planned']:
        expected = collections.Counter()
        for i in range(row['planned']):
            if (i // 8 + i) % 2 == 0:
                user = row['first'] + i
                coupon = 'extended' if user % 100 * 37 % 100 < 50 else 'standard'
                wait = 'long' if user % 1000 * 137 % 1000 < 500 else 'short'
                expected[coupon + '_' + wait] += 1
        require(all(expected[key] == group['launched'] for key, group in groups.items()),
                'Order wait assignment mismatch')
    delta = row['delta']
    require(0 <= delta['wait_timeout'] <= min(delta['wait_granted'], delta['creation_timeout'])
            and delta['wait_granted'] <= delta['wait_selected'], 'Order wait permit totals disagree')
    if row['paid'] == row['planned']:
        require(delta['wait_selected'] == sum(groups[c + '_long']['waited'] for c in coupons),
                'Server and client picked different order waits')
        require(row['kind'] != 'probe' or delta['wait_granted'] > 0, 'No extended order wait exercised')


def verify_creation_pair(row):
    arms = row['creation_groups']
    require(set(arms) == {'poll', 'signal'}, 'Missing order readiness comparison')
    for field in ('launched', 'paid'):
        require(sum(arm[field] for arm in arms.values()) == row[field], 'Order readiness cohort mismatch')
    require(sum(arm['reads'] for arm in arms.values()) == row['requests'].get('result', 0),
            'Order readiness queries disagree')
    require(not arms['poll']['waited'], 'Control requested a creation signal')
    for arm in arms.values():
        require(0 <= arm['waited'] <= min(arm['reads'], arm['launched'])
                and 0 <= arm['paid'] <= min(arm['reads'], arm['launched'])
                and all((arm[label] or {}).get('count', 0) == arm['paid'] for label in ('order_ms', 'checkout_ms')),
                'Invalid order readiness sample')
    if row['paid'] == row['planned']:
        observed = sum(row['delta']['creation_' + k] for k in ('direct', 'signalled', 'timeout', 'skipped'))
        require(observed == arms['signal']['waited'], 'Missing server order readiness observations')
        require(arms['signal']['paid'] == (row['paid'] + 1) // 2, 'Unbalanced order readiness comparison')
        require(row['kind'] != 'probe' or observed > 0, 'Awaited order results were never tested')


def verify_page_observations(row, mode):
    arms = row.get('page_groups', {})
    require(mode in PAGE_RUNS and set(arms) == {'combined', 'separate'}, 'Unexpected view policy')
    for arm in arms.values():
        require(0 <= arm['embedded'] <= arm['paid'] <= arm['launched']
                and arm['paid'] == (arm['posting_ms'] or {}).get('count', 0), 'Invalid view population')
    require(not arms['separate']['embedded'], 'Unexpected inline control response')
    for field in ('launched', 'paid'):
        require(sum(item[field] for item in arms.values()) == row[field], 'Unaccounted page ' + field)
    if row['paid'] == row['planned']:
        expected = row['planned'] if mode == 'page-inline' else (row['planned'] + 1) // 2
        require(arms['combined']['paid'] == expected, 'Unexpected page assignment')
        for label in ('open_list', 'open_detail', 'bind_list', 'charge_list', 'charge_detail'):
            require(row['requests'].get(label) == row['paid'], 'Missing order page read ' + label)
        require(row['requests'].get('payment_lookup', 0) + arms['combined']['embedded'] == row['paid'],
                'Ledger read coverage did not match confirmed orders')


def verify_posting_pair(row):
    arms = row.get('posting_groups', {})
    require(set(arms) == {'signal', 'poll'}, 'Missing wait strategy')
    for arm in arms.values():
        require(0 <= arm['posted'] <= arm['captured'] <= arm['launched'] and arm['reads'] >= 0,
                'Inconsistent wait strategy counts')
        require((arm.get('confirmation_ms') or {}).get('count', 0) == arm['posted']
                and (arm.get('stages_ms') or {}).get('samples', 0) == arm['posted'], 'Missing wait timings')
        if row['paid'] == row['planned']:
            require(arm['posted'] * 2 == row['paid'] and arm['reads'] >= arm['posted'],
                    'Unbalanced wait strategies')
    totals = dict(launched=row['launched'], captured=row['captured'], posted=row['paid'],
                  reads=row['requests'].get('payment_lookup', 0))
    for field, count in totals.items():
        require(sum(item[field] for item in arms.values()) == count, 'Unaccounted wait strategy ' + field)


def capture_totals_match(row, percent):
    grouped = row['capture_groups']
    if set(grouped) != {'guarded', 'locked'}:
        return False
    totals = dict(launched=row['launched'], attempts=row['requests'].get('pay', 0),
                  captured=row['captured'], posted=row['paid'])
    for group in grouped.values():
        if not (0 <= group['posted'] <= group['captured'] <= group['attempts'] <= group['launched']):
            return False
        if group['attempts'] != (group['pay_ms'] or {}).get('count', 0):
            return False
    if any(sum(group[field] for group in grouped.values()) != value for field, value in totals.items()):
        return False
    if row['planned'] != row['paid']:
        return True
    expected = sum(1 for uid in range(row['first'], row['first'] + row['planned']) if uid % 100 * 37 % 100 < percent)
    return (expected == grouped['guarded']['posted'] == row['delta']['guarded_committed']
            and row['delta']['guarded_rechecked'] == 0)


def repeated_input(accepted):
    def at(duration):
        return {r['rate'] for r in accepted if r['scope'] == 'journey' and r['seconds'] == duration}
    return max(at(30) & at(60), default=None)


def qualifying_rates(mode, accepted):
    journeys = {row['rate'] for row in accepted if row['scope'] == 'journey'}
    payments = {row['rate'] for row in accepted if row['scope'] == 'bound-payment'}
    if mode in ('paired', 'split'):
        return journeys & payments
    return payments if mode in ('bound-capture', *PAYMENT_RUNS) else journeys


def probe_plan(mode):
    if mode == 'bound-capture':
        return [('bound', rate, 20) for rate in (10, 40, 160, 200)]
    if mode == 'replica':
        return [('probe', 3, 20)] * 3
    if mode in ('paired', 'split'):
        return [(kind, rate, 20) for rate in (5, 10, 20, 40, 80) for kind in ('bound', 'probe')]
    if mode in EIGHT_LANE_RUNS:
        return [('conditioning', 5, 20)] * 4 + [
            ('probe', rate, seconds) for rate in (5, 10, 20, 40, 80, 160)
            for seconds in ((30, 60) if rate == 40 else (30,))]
    if mode == 'target':
        return [('conditioning', 5, 20)] * 4 + [
            ('probe', rate, seconds) for rate in TARGET_RATES
            for seconds in ((30,) if rate < TARGET_TPS else (30, 60))]
    if mode in ('warmed', *GATEWAY_RUNS):
        return [('conditioning', 5, 20)] * 4 + [
            ('probe', rate, seconds) for rate in RATES for seconds in ((30,) if rate < 10 else (30, 60))]
    if mode == 'smoke':
        return [('probe', 10, 20)]
    if mode == 'payment-paired':
        return [('probe', n, 20) for n in (10, 20, 40, 80, 160)]
    if mode in PAYMENT_RUNS:
        return [('probe', n, 20) for n in (10, 20, 40, 80)]
    require(mode in ('profile', 'capacity'), 'Unknown probe mode')
    return [('probe', n, 30) for n in RATES]


def recovery_identities(row, matched, receipts, unconfirmed, plain=False):
    client = {tuple(map(str, record)) for record in receipts}
    late = set(matched) - client
    require(all(isinstance(attempt, list) and len(attempt) in (3, 4)
                and (len(attempt) == 3 or attempt[3] == 'CAPTURED') for attempt in unconfirmed),
            'Unexpected client payment milestone')
    known = {tuple(map(str, attempt[:3])) for attempt in unconfirmed}
    captured = {tuple(map(str, attempt[:3])) for attempt in unconfirmed if len(attempt) == 4}
    posted = {record[:3] for record in late}
    unique_fields = (0, 1) if plain else range(3)
    require(not plain or (all(record[2] == '0' for record in client)
                          and all(identity[2] == '0' for identity in known)
                          and all(record[2] == '0' for record in posted)),
            'Plain checkout recovery requires placeholder coupon zero')
    require(len(known) == len(unconfirmed) and posted <= known
            and all(len({identity[k] for identity in known}) == len(known) for k in unique_fields)
            and not any({record[k] for record in client} & {identity[k] for identity in known} for k in unique_fields),
            'Posted payment lacks a matching client attempt')
    require(captured <= posted and len(captured) == row.get('captured', row['paid']) - row['paid'],
            'Captured receipt lacks the same posted order')
    if row['kind'] == 'single' and not late:
        require(len(client) == 1, 'Missing single order for receipt replay')
        late = client
    return [[int(record[0]), record[1], record[2]] for record in sorted(late)]


def settlement_summary(data):
    labels = dict(ledger=('locked', 'settled', 'cancelled', 'refunded'), wallet=('unused', 'used', 'expired', 'locked'))
    summary = {group: dict.fromkeys(names, 0) for group, names in labels.items()}
    summary['invalid_links'] = 0
    for line in data.splitlines():
        group, code, size, invalid = line.split()
        status, count, errors = int(code), int(size), int(invalid)
        require(group in labels and 0 <= status < len(labels[group]) and 0 <= errors <= count and count > 0,
                'Invalid settlement observation')
        field = labels[group][status]
        require(summary[group][field] == 0, 'Duplicate settlement observation')
        summary[group][field] = count
        summary['invalid_links'] += errors
    return summary


def settlement_matches(summary, final, verified, plain=False):
    ledger, wallet = summary['ledger'], summary['wallet']
    if plain:
        return (not summary['invalid_links'] and final['settlements'] == 0 and final['wallet'] == 0
                and sum(ledger.values()) == 0 and sum(wallet.values()) == 0)
    return (not summary['invalid_links'] and sum(ledger.values()) == final['settlements']
            and sum(wallet.values()) == final['wallet'] and ledger['locked'] == wallet['locked']
            and ledger['settled'] == wallet['used'] == verified)


def reconcile_postings(row, matched, receipts, plain=False):
    final = row['final_counts']
    expected = {tuple(map(str, record)) for record in receipts}
    unique_fields = (0, 1) if plain else (0, 1, 2)
    coupon_ok = all(v[2] == '0' for v in matched) if plain else True
    if not (len(expected) == len(receipts) == row['paid'] <= row['captured'] <= len(matched)
            and len(matched) == final['charges'] == final['postings'] <= final['orders']
            and len(set(matched)) == len(matched) and expected.issubset(set(matched))
            and all(len({v[i] for v in matched}) == len(matched) for i in unique_fields)
            and coupon_ok
            and all(row['first'] <= int(v[0]) < row['first'] + row['planned'] for v in matched)):
        return False
    row['posted_without_client_confirmation'] = len(matched) - row['paid']
    row['posted_without_capture_receipt'] = len(matched) - row['captured']
    row['captured_without_posting_observation'] = row['captured'] - row['paid']
    return True


def eligible(row):
    return (row['kind'] == 'probe' and row['status'] == 'completed' and row['steady']['eligible']
            and row['expiry_confirmed'] and row['audit_passed'] and row['template_closed']
            and not row['missed_lag_samples'] and not row.get('delivery_overdue_samples')
            and row['paid'] == row['planned'] == row['verified_payments']
            and row['steady']['effective_inflight'] is not None)


def match_receipts(found, receipts, total, first, lanes, plain=False):
    expected = {tuple(map(str, row)) for row in receipts}
    unique_fields = (1,) if plain else (1, 2)
    coupon_ok = all(r[2] == '0' for r in found) if plain else True
    return (len(found) == len(expected) == len(receipts) == total and set(found) == expected
            and {int(r[0]) for r in found} == set(range(first, first + total))
            and all(len({r[i] for r in found}) == total for i in unique_fields)
            and coupon_ok
            and len({(r[3], r[4]) for r in found}) == total
            and len({int(r[3]) for r in found}) == min(lanes, total)
            and len({(int(r[3]) - int(r[0]) % lanes) % 8 for r in found}) == 1)


def stage_summary(row):
    steady = row.get('steady', {})
    return dict(kind=row['kind'], scope=row.get('scope'), input=row['rate'], planned=row['planned'], launched=row['launched'],
                captured_tps=row.get('middle_capture_tps'), journey_ms=row.get('journey_ms'),
                capture_groups=row.get('capture_groups'),
                late=row['late'], dropped=row['dropped'], posted=row.get('verified_payments'),
                paid=row['paid'], expired=row.get('expiry_confirmed', False),
                posted_without_confirmation=row.get('posted_without_client_confirmation'),
                posted_without_capture_receipt=row.get('posted_without_capture_receipt'),
                captured_without_posting_observation=row.get('captured_without_posting_observation'),
                settlement_states=row.get('settlement_states'),
                result_503=row.get('result_503'), recovery=row.get('recovery'), creation_groups=row.get('creation_groups'),
                delivery_groups=row.get('delivery_groups'),
                receipt_signals={k: row['delta']['signal_' + k] for k in SIGNAL_REASONS
                                 if 'signal_' + k in row.get('delta', {})},
                pay_rejected=row.get('delta', {}).get('order-confirmed-pay_concurrency'),
                intake_rejected=(sum(row.get('delta', {}).get(route + '_priority_shed', 0)
                                     for route in ('coupon-claim', 'seckill-buy'))
                                 if 'order-confirmed-pay_concurrency' in row.get('delta', {}) else None),
                seconds=steady.get('steady_seconds'), calls=steady.get('http_calls'), completions=steady.get('paid'),
                http_qps=steady.get('http_qps'), paid_tps=steady.get('paid_tps'),
                net=steady.get('net_backlog'), inflight=steady.get('effective_inflight'),
                p99_ms=row.get('latency_ms', {}).get('checkout', {}).get('p99'),
                cpu=row.get('cpu_busy_pct'), lag_peak=row['lag_peak'], audit=row.get('audit_passed', False),
                accepted=bool(row.get('expiry_confirmed') and 'steady' in row and eligible(row)))


def publish_summary(data):
    rows = [stage_summary(row) for row in data['stages']]
    header = ['scope', 'input', 'planned', 'launched', 'paid', 'posted', 'seconds', 'http_qps', 'paid_tps',
              'inflight', 'p99_ms', 'pay_rejected', 'intake_rejected', 'net', 'accepted']
    lines = ['### Checkout stages' + (' · ' + data['route'] if 'route' in data else ''), '', '| Stage | ' + ' | '.join(header) + ' |', '| --- |' + ' ---: |' * len(header)]
    for row in rows:
        print('Checkout summary ' + json.dumps(row, allow_nan=False))
        cells = [str(row[key]) if row[key] is not None else 'n/a' for key in header]
        lines.append('| ' + row['kind'] + ' | ' + ' | '.join(cells) + ' |')
    lines += ['', 'Only reconciled probes qualify. Rates exclude the first five and last one seconds.',
              'Posted includes verified late postings. Paid counts client-confirmed orders only.']
    if any(row['receipt_signals'] for row in rows):
        lines += ['', 'Local coupon confirmation diagnostics for each cohort',
                  '| Input | Early | Within 150 ms after timeout | Later | Full | Duplicate | Cancelled |',
                  '|---|---|---|---|---|---|---|']
        for row in rows:
            if row['receipt_signals']:
                fields = ' | '.join(str(row['receipt_signals'].get(k, '-')) for k in SIGNAL_REASONS)
                lines.append(f"| {row['kind']} {row['input']} | {fields} |")
        lines.append('Late counts match recent local timeouts. Missing signals can also mean another instance or eviction.')
    recovered = sum(row['recovery']['confirmed'] for row in rows if row['recovery'] and not row['recovery']['replay'])
    lines += ['', f"Late payments read back through the original buyer account outside the measurement window: {recovered}."]
    for row in rows:
        unavailable = row.get('result_503')
        if unavailable and (unavailable['client'] or unavailable['gateway']):
            breakdown = ', '.join(f"{k} {v}" for k, v in (unavailable['reasons'] or {}).items() if v)
            lines.append(f"- {row['kind']} {row['input']}/s, {row['planned']} planned. Result lookup HTTP 503, "
                         f"client {unavailable['client']}, gateway {unavailable['gateway']}. {breakdown}")
    if 'profile_comparison' in data:
        lines += ['', '### Protected checkout profiles', '',
                  '| Buyers/s | Seconds | Stack | Qualified | Confirmed | SQL | Session reads | Commits | Idle fetch/s | Payment rejects |',
                  '|---:|---:|---|---|---:|---:|---:|---:|---:|---:|']
        for pair in data['profile_comparison']:
            for name in ('reference', 'tuned'):
                item = pair[name]
                lines.append(f"| {pair['rate']} | {pair['seconds']} | {name} | {item['eligible']} | {item['paid']} | "
                             f"{item['sql']} | {item['sessions']} | {item['commits']} | {item['fetch_per_second']} | {item['rejected']} |")
        lines.append('SQL counters include background work. Only matched inputs are shown. Failed stages are diagnostic only.')
    if 'priority_comparison' in data:
        lines += ['', '### Payment priority at matched inputs', '',
                  '| Buyers/s | Seconds | Shadow paid | Enforced paid | Change in rejected payments | Rejected intake requests | Both qualified |',
                  '|---:|---:|---:|---:|---:|---:|---|']
        for pair in data['priority_comparison']:
            a, b = pair['shadow'], pair['enforce']
            lines.append(f"| {pair['rate']} | {pair['seconds']} | {a['client_paid']} | {b['client_paid']} | "
                         f"{pair['pay_rejection_delta']} | {b['intake_rejected']} | {a['eligible'] and b['eligible']} |")
        lines.append('Parallel claim and buy requests can both be rejected for the same buyer. Zero intake decisions cannot establish a policy effect.')
    if any(row.get('partition_evidence') or row.get('gateway_evidence') for row in data['stages']):
        lines += ['', '### Partition, gateway protection, and notification evidence', '',
                  f"Arm `{data.get('arm', 'control')}`, partitions `{data.get('partitions')}`, "
                  f"payment priority `{data.get('payment_priority')}`, sales policy `{data.get('sales_policy', 'enforce')}`, "
                  f"fast order recheck `{data.get('fast_order_recheck', False)}`.", '',
                  '| Stage | Observed partitions | Verified records | Buy conc | Buy backlog | Buy activity | Claim conc | Pay conc | Intake shed | Reserve used | Min intake % | Order overdue | Sales overdue | Order sig/to | Coupon notif/to |',
                  '| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- | --- |']
        for stage in data['stages']:
            part = stage.get('partition_evidence') or {}
            gw = stage.get('gateway_evidence') or {}
            notif = stage.get('notification_evidence') or {}
            rej = gw.get('rejections') or {}
            blocks = gw.get('backlog_blocks') or {}
            prot = gw.get('payment_protection') or {}
            sat = gw.get('saturation') or {}
            order_notif = notif.get('order') or {}
            coupon_notif = notif.get('coupon') or {}
            observed_parts = ','.join(map(str, part.get('observed_partitions', []))) or 'n/a'
            order_sig = f"{order_notif.get('signalled', 'n/a')}/{order_notif.get('timeout', 'n/a')}" if order_notif else 'n/a'
            coupon_sig = f"{coupon_notif.get('notified', 'n/a')}/{coupon_notif.get('timeout', 'n/a')}" if coupon_notif else 'n/a'
            reserve_status = prot.get('payment_reserve_status')
            if reserve_status == 'missing':
                reserve_cell = 'missing'
            elif reserve_status is not None:
                reserve_cell = str(prot.get('payment_reserve_used_delta'))
            else:
                reserve_cell = 'n/a'
            stage_label = f"{stage['kind']} {stage['cost_case']} {stage['rate']}" if stage.get('cost_case') else f"{stage['kind']} {stage['rate']}"
            lines.append(
                f"| {stage_label} | {observed_parts} | {part.get('verified_records', 'n/a')} | "
                f"{rej.get('seckill-buy', {}).get('concurrency', 'n/a')} | "
                f"{rej.get('seckill-buy', {}).get('backlog', 'n/a')} | "
                f"{sat.get('seckill-buy_activity', 'n/a')} | "
                f"{rej.get('coupon-claim', {}).get('concurrency', 'n/a')} | "
                f"{rej.get('order-confirmed-pay', {}).get('concurrency', 'n/a')} | "
                f"{prot.get('intake_shed_total', 'n/a')} | "
                f"{reserve_cell} | "
                f"{prot.get('min_intake_percent', 'n/a')} | "
                f"{blocks.get('order_overdue', 'n/a')} | "
                f"{blocks.get('sales_overdue', 'n/a')} | "
                f"{order_sig} | {coupon_sig} |"
            )
        if data.get('experiment') in ('component-wallet-p0', 'component-wallet-cost'):
            lines.append('Reserve used reports the per-stage delta of mall_gateway_payment_reserve_used_total; 0 means not triggered and missing means unreported.')
    if data.get('cost_comparison'):
        lines += ['', '### Cost comparison (plain vs held vs live)', '',
                  '| Tier | Case | Paid/Planned | Eligible | Cost Complete | Complete Tier | Paid TPS | HTTP QPS | Checkout P99 ms | Service CPU ms (gw/cp/sk/or) |',
                  '| --- | --- | --- | --- | --- | --- | ---: | ---: | ---: | --- |']
        for tier in data['cost_comparison']:
            for case, item in tier['cases'].items():
                cpu = item.get('service_cpu_ms') or {}
                cpu_str = '/'.join(
                    f"{cpu[s]:.1f}" if isinstance(cpu.get(s), (int, float)) else 'n/a'
                    for s in ('gateway', 'coupon', 'seckill', 'order'))
                lines.append(
                    f"| {tier['rate']}/s x {tier['seconds']}s | {case} | {item['paid']}/{item['planned']} | "
                    f"{item['eligible']} | {item.get('cost_evidence_complete', False)} | {tier.get('complete_tier', False)} | "
                    f"{item.get('paid_tps', 'n/a')} | {item.get('http_qps', 'n/a')} | "
                    f"{item.get('p99_ms', 'n/a')} | {cpu_str} |"
                )
        if 'highest_observed_input' in data:
            lines.append(f"Highest observed tier {data['highest_observed_input']}.")
    if 'highest_clean_input' in data:
        lines += ['', f"Highest qualified input {data['highest_clean_input']}. "
                  f"Repeated at both durations {data.get('highest_repeated_input') or 'none'}. "
                  "A successful measurement can include a failed overload probe."]
    if 'withdrawal' in data:
        watch = data['withdrawal']
        lines.extend(['', '### Read continuity during a process withdrawal',
                      f"Successful reads {watch['seen']}, transport errors {sum(watch['failures'].values())}, "
                      f"longest observed interval {watch['max_success_gap_ms']} ms. "
                      f"Refused readiness at {watch['refusing_at_ms']} ms. Recovered {watch['recovered']}, "
                      f"uninterrupted {watch['uninterrupted']}. "
                      "Reads are excluded from transaction throughput. Write stages run on either side of withdrawal."])
    if 'objective' in data:
        goal = data['objective']
        result = 'reached' if goal['attained'] else 'unmet'
        verdict = (f"Full-journey goal **{result}**. Both {goal['paid_tps']} paid TPS and "
                   f"{goal['effective_inflight']} effective buyers must hold at the same input for both durations.")
        print(verdict)
        lines.extend(['', verdict])
    if os.getenv('GITHUB_STEP_SUMMARY'):
        with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a', encoding='utf8') as output:
            output.write('\n'.join(lines) + '\n')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--lanes', type=int, choices=(1, 8), required=True)
    parser.add_argument('--mode', choices=[mode for mode in WORKLOADS if mode != 'bound-capture'], required=True)
    args = parser.parse_args()
    require(SECOND_STACK == (args.mode in ('priority-on', 'efficiency-workers')), 'Unexpected checkout port set')
    check_host()
    run_checkout(args)


def check_host():
    require(os.getenv('GITHUB_ACTIONS') == 'true' and os.getenv('RUNNER_OS') == 'Linux'
            and os.getenv('RUNNER_ENVIRONMENT') == 'github-hosted' and Path.cwd() == ROOT
            and not os.getenv('DOCKER_HOST'), 'Requires an isolated GitHub-hosted Ubuntu runner')
    require(shutil.which('mysql') and shutil.which('taskset'), 'Runner lacks mysql or taskset')
    require(shutil.disk_usage(ROOT).free >= 8 * 1024**3, 'Insufficient runner disk')


def run_checkout(args, runner_class=Runner):
    with ExitStack() as stack:
        runner = runner_class(stack, args.lanes, args.mode)
        try:
            runner.run()
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Failure during', runner.data['phase'], type(error).__name__, str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            publish_summary(runner.data)


if __name__ == '__main__':
    main()
