import collections
import math
import os
import re
import time
from pathlib import Path


TABLES = {
    'coupon_template', 'coupon_template_bucket', 'user_coupon', 'coupon_claim_issue',
    'coupon_settlement', 'local_channel_charge', 'order_payment_ledger', 'seckill_activity',
    'seckill_kafka_durable_record', 'seckill_order', 'seckill_sold_contribution',
    'seckill_admission_receipt', 'seckill_admission_isolation', 'seckill_kafka_durable_quarantine',
    'sku_activity_allocation', 'sku_inventory',
}
SCHEMAS = {'mall_coupon', 'mall_order', 'mall_seckill'}
SESSION_READS = {'session_readonly', 'session_isolation', 'session_autocommit'}
PAYMENT_PHASES = ('verify', 'revocation_sign', 'quota_filters', 'admission_headers', 'write')
PAYMENT_DETAILS = {'revocation_sign': ('redis_decision', 'sign'), 'admission_headers': ('route', 'upstream')}
CHECKOUT_PHASE_TIMER = 'mall_checkout_phase'
PAY_PHASES = ('pay_dispatch', 'pay_entry', 'pay_capture', 'pay_publish', 'pay_unlock', 'pay_write')
BIND_PHASES = ('bind_dispatch', 'bind_entry', 'bind_precheck', 'bind_lock_rpc', 'bind_commit', 'bind_unlock', 'bind_write')
CHECKOUT_PHASE_GROUPS = {'pay': PAY_PHASES, 'bind': BIND_PHASES}
CHECKOUT_PHASE_TOTALS = {'pay': 'pay_total', 'bind': 'bind_total'}
CHECKOUT_PHASES = frozenset((*PAY_PHASES, 'pay_total', *BIND_PHASES, 'bind_total'))
COST_CASES = ('plain', 'held', 'live')
PHASE_CLOSURE_TOLERANCE_MS = 0.01
INTERNAL_HTTP_OPERATIONS = {
    'mall-order-service': (
        'exists', 'getOrder', 'applyCoupon',
        'findByActivity', 'findKafkaDurableReceipt', 'kafkaDurableRecordCount',
        'readyToClose', 'stockReturned', 'outstandingStockCountForCutover',
    ),
    'mall-coupon-service': ('lockCoupon', 'unlockCoupon'),
    'mall-seckill-service': ('owners', 'releaseBatch', 'releaseLegacyBatch', 'release', 'releaseLegacy'),
}
FENCE_TIMER = 'mall_seckill_kafka_durable_admission_stage'
FENCE_PHASES = ('redis_run_id', 'fence_pre_lock_wait', 'fence_pre_sync', 'min_seq_seed_rpc',
                'redis_reserve', 'redis_signed_payload', 'kafka_produce', 'fence_arbitrate_lock_wait',
                'fence_arbitrate_sync', 'fence_arbitrate_decide', 'redis_mark_acked', 'lookup_redis', 'lookup_order_rpc')
TIMERS = {
    FENCE_TIMER: ('flow', 'stage', 'outcome'),
    'mall_order_kafka_durable_batch_phase': ('phase',),
    'mall_order_kafka_durable_record_to_listener': ('clock',),
    'mall_order_kafka_durable_listener_to_commit': (),
    CHECKOUT_PHASE_TIMER: ('phase',),
    'mall_gateway_payment_stage': ('phase',),
    'mall_gateway_payment_detail': ('phase',),
    'mall_order_db_connection_acquire': ('category', 'outcome'),
    'mall_order_db_connection_hold': ('category', 'outcome'),
    'mall_order_db_connection_commit': ('category', 'outcome'),
    'mall_order_payment_capture_single_duration': ('strategy',),
    'mall_order_payment_capture_queue': (),
    'mall_order_db_payment_commit': ('phase', 'outcome'),
    'mall_order_payment_dispatch_duration': ('phase',),
    'mall_order_payment_merchant_transaction': (),
    'mall_order_payment_merchant_created_to_listener': (),
    'mall_order_payment_merchant_listener_to_transaction': (),
    'mall_coupon_issue_stage': ('phase',),
    'mall_coupon_redis_wallet_stage': ('phase',),
    'mall_coupon_issue_expedite_duration': ('phase',),
    'mall_coupon_lock_latency': ('path',),
    'mall_coupon_lock_stage': ('stage',),
    'mall_internal_http': ('destination', 'operation', 'status'),
    'mall_coupon_issue_wait': ('phase',),
    'hikaricp_connections_acquire': (),
    'hikaricp_connections_usage': (),
    'jvm_gc_pause': (),
    'spring_cloud_gateway_requests': ('routeId', 'httpStatusCode'),
    'http_server_requests': ('method', 'uri', 'status'),
}
GATEWAY_ROUTES = {'coupon-claim-route', 'coupon-route', 'seckill-buy-route', 'seckill-read-route',
                  'order-confirmed-pay-route', 'order-route'}
ROUTES = {'/api/orders', '/api/orders/{orderId}', '/api/orders/{orderId}/pay-confirmed', '/api/orders/{orderId}/apply-coupon',
          '/api/orders/{orderId}/payment', '/api/coupon/quote', '/api/seckill/result',
          '/api/seckill/{activityId}/buy', '/api/coupon/claim/{templateId}/requests',
          '/api/coupon/claim/{templateId}/receipt'}
PROFILE = """<?xml version="1.0" encoding="UTF-8"?>
<configuration version="2.0" label="Checkout CPU" description="Bounded method sampling" provider="checkout">
  <event name="jdk.GCHeapSummary">
    <setting name="enabled">true</setting>
  </event>
  <event name="jdk.G1HeapSummary">
    <setting name="enabled">true</setting>
  </event>
  <event name="jdk.GCPhasePause">
    <setting name="enabled">true</setting>
    <setting name="threshold">0 ms</setting>
  </event>
  <event name="jdk.ExecutionSample">
    <setting name="enabled">true</setting>
    <setting name="period">20 ms</setting>
  </event>
  <event name="jdk.ObjectAllocationSample">
    <setting name="enabled">true</setting>
    <setting name="throttle">40/s</setting>
    <setting name="stackTrace">true</setting>
  </event>
</configuration>
"""


def valid_checkout_phase(phase):
    return isinstance(phase, str) and phase in CHECKOUT_PHASES


def timer_snapshot(payload):
    totals = {}
    for line in payload.splitlines():
        match = re.fullmatch(r'(\w+)_seconds_(count|sum)(?:\{(.*)\})?\s+([0-9.eE+-]+)', line)
        if not match or match[1] not in TIMERS:
            continue
        labels = dict(re.findall(r'([a-zA-Z_]+)="([^"]*)"', match[3] or ''))
        if match[1] == FENCE_TIMER and (
            labels.get('flow') != 'purchase' or labels.get('stage') not in FENCE_PHASES
            or labels.get('outcome') not in {'ok', 'error', 'shared', 'sync', 'conflict', 'not_found'}
        ):
            continue
        if match[1] == CHECKOUT_PHASE_TIMER and not valid_checkout_phase(labels.get('phase', '')):
            continue
        if match[1] == 'mall_internal_http' and (
            labels.get('operation') not in INTERNAL_HTTP_OPERATIONS.get(labels.get('destination'), ())
            or not re.fullmatch('(?:[1-5][0-9]{2}|none)', labels.get('status', ''))
        ):
            continue
        if match[1] == 'mall_gateway_payment_stage' and labels.get('phase') not in (*PAYMENT_PHASES, 'total'):
            continue
        if match[1] == 'mall_gateway_payment_detail' and not any(
                labels.get('phase') in phases for phases in PAYMENT_DETAILS.values()):
            continue
        if match[1] == 'spring_cloud_gateway_requests' and labels.get('routeId') not in GATEWAY_ROUTES:
            continue
        if match[1] == 'http_server_requests' and labels.get('uri') not in ROUTES:
            continue
        tags = [labels.get(k, '') for k in TIMERS[match[1]]]
        if any(not re.fullmatch(r'[a-zA-Z0-9_/{}.-]{1,85}', tag) for tag in tags):
            continue
        key = ':'.join([match[1], *tags])
        val = float(match[4])
        if math.isfinite(val) and val >= 0:
            group = totals.setdefault(key, {})
            group[match[2]] = group.get(match[2], 0) + val
    return totals


def _non_negative_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0


def _non_negative_int(value):
    return type(value) is int and value >= 0


def _valid_timer(entry):
    return (isinstance(entry, dict)
            and _non_negative_int(entry.get('count'))
            and _non_negative_number(entry.get('total_ms')))


def _timer_sample(entry):
    return (isinstance(entry, dict) and _non_negative_number(entry.get('count'))
            and float(entry['count']).is_integer() and _non_negative_number(entry.get('sum')))


def timer_delta(before, after):
    if (not isinstance(before, dict) or not isinstance(after, dict)
            or not any(_timer_sample(entry) for entry in before.values())):
        return {}
    result = {}
    for key, end in after.items():
        if not _timer_sample(end):
            continue
        if key in before:
            start = before[key]
            if not _timer_sample(start) or end['count'] < start['count'] or end['sum'] < start['sum']:
                continue
            count = end['count'] - start['count']
            elapsed = (end['sum'] - start['sum']) * 1000
        else:
            count = end['count']
            elapsed = end['sum'] * 1000
        if count > 0:
            result[key] = dict(count=int(count), total_ms=round(elapsed, 3), mean_ms=round(elapsed / count, 3))
    return result


def _kafka_group(name):
    if 'Compiler' in name:
        return 'compiler'
    if any(x in name for x in ('GC Thread', 'G1 ', 'VM Thread')):
        return 'gc'
    if name.startswith(('kafka-request-', 'request-handler')):
        return 'request'
    if name.startswith(('kafka-network-', 'kafka-socket-')):
        return 'network'
    if name.startswith(('ReplicaFetcher', 'ReplicaAlterLog')):
        return 'replica'
    if (name.startswith(('quorum-', 'raft-', 'kafka-raft-'))
            or re.match(r'(?:kafka|kraft)-\d+-raft-', name)
            or re.match(r'controller-\d+-', name)):
        return 'quorum'
    return 'other'


def scheduler(pid, kafka_node=False):
    groups = {}
    for file in Path(f'/proc/{pid}/task').glob('*/schedstat'):
        try:
            name = file.with_name('comm').read_text().strip()
            ticks = list(map(int, file.read_text().split()))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        if len(ticks) < 2:
            continue
        if kafka_node:
            group = _kafka_group(name)
        else:
            group = next((k for k, parts in [
                ('compiler', ('Compiler',)),
                ('admission', ('coupon-admiss',)),
                ('http', ('http-nio', 'reactor-', 'parallel-')),
                ('broker', ('Kafka', 'kafka-')),
                ('redis', ('lettuce', 'redisson')),
                ('database', ('Hikari', 'jdbc')),
                ('background', ('scheduling-', 'pool-', 'order-event')),
                ('gc', ('GC Thread', 'G1 ', 'VM Thread')),
            ] if any(x in name for x in parts)), 'other')
        groups[file.parent.name] = group, ticks[:2]
    return groups


def schedule_delta(before, after):
    result = collections.defaultdict(lambda: [0, 0])
    for key in before.keys() & after.keys():
        group, end = after[key]
        prev_group, start = before[key]
        if prev_group != group or any(x < y for x, y in zip(end, start)):
            continue
        for i in range(2):
            result[group][i] += end[i] - start[i]
    return {k: dict(runtime_ms=round(a / 1e6, 2), runnable_ms=round(b / 1e6, 2))
            for k, (a, b) in result.items() if a + b > 0}


def process_cpu(pid):
    try:
        fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')
    except (OSError, ValueError, IndexError):
        return None


def cpu_snapshot(pids):
    return time.monotonic(), {k: process_cpu(pid) for k, pid in pids.items()}


def core_delta(before, after):
    elapsed = after[0] - before[0]
    if elapsed <= 0:
        return {}
    return {k: round((end - before[1][k]) / elapsed, 3) for k, end in after[1].items()
            if end is not None and before[1].get(k) is not None and end >= before[1][k]}


def cpu_breakdown(before, after):
    results = {}
    for cpu in before.keys() & after.keys():
        delta = [b - a for b, a in zip(after[cpu], before[cpu])]
        total = sum(delta)
        if total > 0 and len(delta) == 8:
            results[cpu] = {k: round(v * 100 / total, 2) for k, v in zip(
                ['user', 'nice', 'system', 'idle', 'iowait', 'irq', 'softirq', 'steal'], delta)}
    return results


def statement_snapshot(sql):
    raw = sql("""
        SELECT SCHEMA_NAME, SUBSTRING_INDEX(TRIM(DIGEST_TEXT),' ',1),
               COALESCE(SUBSTRING_INDEX(SUBSTRING_INDEX(
                   CASE WHEN UPPER(TRIM(DIGEST_TEXT)) LIKE 'SELECT %' AND LOCATE(' FROM ', UPPER(DIGEST_TEXT)) > 0
                        THEN SUBSTRING(DIGEST_TEXT, LOCATE(' FROM ', UPPER(DIGEST_TEXT)) + 6)
                        WHEN normalized IN ('SELECT@@SESSION.TRANSACTION_READ_ONLY','SELECT@@SESSION.TX_READ_ONLY')
                        THEN 'session_readonly'
                        WHEN normalized IN ('SELECT@@SESSION.TRANSACTION_ISOLATION','SELECT@@SESSION.TX_ISOLATION')
                        THEN 'session_isolation'
                        WHEN normalized='SELECT@@SESSION.AUTOCOMMIT' THEN 'session_autocommit'
                        ELSE DIGEST_TEXT END,CHAR(96),2),CHAR(96),-1),''),
               SUM(COUNT_STAR), SUM(SUM_TIMER_WAIT), SUM(SUM_ROWS_EXAMINED), SUM(SUM_LOCK_TIME)
        FROM (
            SELECT SCHEMA_NAME, DIGEST_TEXT, COUNT_STAR, SUM_TIMER_WAIT, SUM_ROWS_EXAMINED, SUM_LOCK_TIME,
                   UPPER(REPLACE(REPLACE(TRIM(DIGEST_TEXT),CHAR(96),''),' ','')) AS normalized
            FROM performance_schema.events_statements_summary_by_digest
            WHERE SCHEMA_NAME IN ('mall_coupon','mall_order','mall_seckill') AND DIGEST_TEXT IS NOT NULL
        ) statements_by_schema
        GROUP BY 1,2,3
    """)
    result = {}
    for line in raw.splitlines():
        row = line.split('\t')
        if len(row) != 7 or row[1].upper() not in ('UPDATE', 'SELECT', 'INSERT', 'DELETE', 'COMMIT', 'ROLLBACK'):
            continue
        target = row[2].lower()
        if row[0] not in SCHEMAS:
            continue
        if target not in TABLES and not (row[1].upper() == 'SELECT' and target in SESSION_READS):
            target = 'other'
        key = f'{row[0]}:{row[1]}:{target}'
        result[key] = [x + int(y) for x, y in zip(result.get(key, [0] * 4), row[3:])]
    return result


def lock_wait_snapshot(sql):
    source = sql("""
        SELECT r.OBJECT_SCHEMA, r.OBJECT_NAME, IF(r.INDEX_NAME='PRIMARY','primary','other'), COUNT(*)
        FROM performance_schema.data_lock_waits w
        JOIN performance_schema.data_locks r
          ON r.ENGINE=w.ENGINE AND r.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
        WHERE r.OBJECT_SCHEMA IN ('mall_order','mall_seckill','mall_coupon') AND r.LOCK_TYPE='RECORD'
        GROUP BY 1,2,3
    """)
    observed = collections.Counter()
    for line in source.splitlines():
        schema, table, index, edges = line.split('\t')
        if schema not in SCHEMAS or index not in ('primary', 'other') or not edges.isdigit():
            raise ValueError('Unexpected lock sample')
        target = table if table in TABLES else 'other'
        observed[f'{schema}:{target}:{index}'] += int(edges)
    return dict(observed)


def statement_delta(before, after):
    result = {}
    for name, values in after.items():
        diff = [b - a for a, b in zip(before.get(name, [0] * 4), values)]
        if min(diff) < 0 or not diff[0]:
            continue
        count, elapsed, rows, locks = diff
        result[name] = dict(count=count, total_ms=round(elapsed / 1e9, 3), mean_ms=round(elapsed / 1e9 / count, 3),
                            examined=rows, lock_ms=round(locks / 1e9, 3))
    return result


def _timer_summary(entry, paid):
    count = entry['count']
    total_ms = round(float(entry['total_ms']), 3)
    mean_ms = entry.get('mean_ms')
    if not _non_negative_number(mean_ms):
        mean_ms = round(total_ms / count, 3) if count > 0 else None
    else:
        mean_ms = round(float(mean_ms), 3)
    return dict(
        count=count,
        total_ms=total_ms,
        mean_ms=mean_ms,
        per_paid_ms=round(total_ms / paid, 3) if paid else None,
    )


def _clean_probe(row):
    paid = row.get('paid')
    planned = row.get('planned')
    failures = row.get('failures')
    return (row.get('kind') == 'probe'
            and row.get('status') == 'completed'
            and _non_negative_int(paid) and paid > 0
            and _non_negative_int(planned) and paid == planned
            and isinstance(failures, dict) and not failures
            and row.get('audit_passed') is not False
            and not row.get('late')
            and not row.get('dropped'))


def _collect_checkout_phases(timers):
    if not isinstance(timers, dict):
        return None
    prefix = CHECKOUT_PHASE_TIMER + ':'
    merged = {}
    for service_timers in timers.values():
        if not isinstance(service_timers, dict):
            continue
        for key, entry in service_timers.items():
            if not isinstance(key, str) or not key.startswith(prefix) or not _valid_timer(entry):
                continue
            phase = key[len(prefix):]
            if not valid_checkout_phase(phase):
                continue
            if phase in merged:
                count = merged[phase]['count'] + entry['count']
                total_ms = round(merged[phase]['total_ms'] + float(entry['total_ms']), 3)
                merged[phase] = dict(count=count, total_ms=total_ms,
                                     mean_ms=round(total_ms / count, 3) if count > 0 else None)
            else:
                merged[phase] = dict(entry)
    return merged


def _phase_group_evidence(phases, prefix, paid, expected_count):
    expected_phases = CHECKOUT_PHASE_GROUPS[prefix]
    if phases is None:
        return dict(
            expected_count=expected_count,
            total=None,
            parts={},
            missing_phases=list(expected_phases),
            parts_total_ms=None,
            gap_ms=None,
            closed=False if expected_count is not None else None,
            count_matched=False if expected_count is not None else None,
        )
    total_name = CHECKOUT_PHASE_TOTALS[prefix]
    total_raw = phases.get(total_name)
    parts_raw = {name: phases[name] for name in expected_phases if name in phases}
    parts = {name: _timer_summary(entry, paid) for name, entry in parts_raw.items()}
    total = _timer_summary(total_raw, paid) if total_raw is not None else None
    parts_total_ms = round(sum(entry['total_ms'] for entry in parts_raw.values()), 3) if parts_raw else None
    if expected_count == 0:
        absent = total_raw is None and not parts_raw
        return dict(
            expected_count=0,
            total=total,
            parts=parts,
            missing_phases=[],
            parts_total_ms=parts_total_ms,
            gap_ms=None,
            closed=absent,
            count_matched=absent,
        )
    missing = [name for name in expected_phases if name not in parts_raw]
    gap_ms = round(parts_total_ms - total_raw['total_ms'], 3) if (not missing and total_raw is not None) else None
    if not missing and total_raw is not None:
        counts_uniform = all(entry['count'] == total_raw['count'] for entry in parts_raw.values())
        closed = counts_uniform and abs(gap_ms) <= PHASE_CLOSURE_TOLERANCE_MS
    elif parts_raw or total_raw is not None or expected_count is not None:
        closed = False
    else:
        closed = None
    if expected_count is None:
        count_matched = None
    else:
        count_matched = (not missing and total_raw is not None
                         and all(entry['count'] == expected_count for entry in (*parts_raw.values(), total_raw)))
    return dict(
        expected_count=expected_count,
        total=total,
        parts=parts,
        missing_phases=missing,
        parts_total_ms=parts_total_ms,
        gap_ms=gap_ms,
        closed=closed,
        count_matched=count_matched,
    )


def _gateway_evidence(timers, paid, expected_count):
    gw = timers.get('gateway') if isinstance(timers, dict) else None
    if not isinstance(gw, dict):
        return dict(
            expected_count=expected_count,
            total=None,
            parts={},
            missing_phases=list(PAYMENT_PHASES),
            parts_total_ms=None,
            gap_ms=None,
            closed=False if expected_count is not None else None,
            count_matched=False if expected_count is not None else None,
        )
    prefix = 'mall_gateway_payment_stage:'
    total_raw = gw.get(prefix + 'total')
    if not _valid_timer(total_raw):
        total_raw = None
    parts_raw = {}
    for phase in PAYMENT_PHASES:
        entry = gw.get(prefix + phase)
        if _valid_timer(entry):
            parts_raw[phase] = entry
    missing = [phase for phase in PAYMENT_PHASES if phase not in parts_raw]
    parts = {phase: _timer_summary(entry, paid) for phase, entry in parts_raw.items()}
    total = _timer_summary(total_raw, paid) if total_raw is not None else None
    parts_total_ms = round(sum(entry['total_ms'] for entry in parts_raw.values()), 3) if parts_raw else None
    gap_ms = round(parts_total_ms - total_raw['total_ms'], 3) if (not missing and total_raw is not None) else None
    if not missing and total_raw is not None:
        counts_uniform = all(entry['count'] == total_raw['count'] for entry in parts_raw.values())
        closed = counts_uniform and abs(gap_ms) <= PHASE_CLOSURE_TOLERANCE_MS
    elif parts_raw or total_raw is not None or expected_count is not None:
        closed = False
    else:
        closed = None
    if expected_count is None:
        count_matched = None
    else:
        count_matched = (not missing and total_raw is not None
                         and all(entry['count'] == expected_count for entry in (*parts_raw.values(), total_raw)))
    return dict(
        expected_count=expected_count,
        total=total,
        parts=parts,
        missing_phases=missing,
        parts_total_ms=parts_total_ms,
        gap_ms=gap_ms,
        closed=closed,
        count_matched=count_matched,
    )


def _valid_number_map(mapping):
    if not isinstance(mapping, dict) or not mapping:
        return None
    if not all(isinstance(k, str) and _non_negative_number(v) for k, v in mapping.items()):
        return None
    return {k: round(float(v), 3) for k, v in mapping.items()}


def _cpu_evidence(row, paid):
    raw_cpu_ms = row.get('service_cpu_ms')
    raw_mean_cores = row.get('mean_service_cores')
    measured = row.get('measured_seconds')
    measured_seconds = round(float(measured), 3) if (_non_negative_number(measured) and measured > 0) else None
    valid_cpu_ms = _valid_number_map(raw_cpu_ms)
    valid_cores = _valid_number_map(raw_mean_cores)
    preserved_cpu_ms = dict(raw_cpu_ms) if isinstance(raw_cpu_ms, dict) else None
    preserved_cores = dict(raw_mean_cores) if isinstance(raw_mean_cores, dict) else None
    total_cpu_ms = round(sum(valid_cpu_ms.values()), 3) if valid_cpu_ms is not None else None
    total_cores = round(sum(valid_cores.values()), 3) if valid_cores is not None else None

    if valid_cpu_ms is not None:
        if paid:
            return dict(
                service_cpu_ms=valid_cpu_ms,
                total_service_cpu_ms=total_cpu_ms,
                mean_service_cores=preserved_cores,
                total_mean_service_cores=total_cores,
                measured_seconds=measured_seconds,
                cpu_ms_per_paid={svc: round(ms / paid, 3) for svc, ms in valid_cpu_ms.items()},
                total_cpu_ms_per_paid=round(total_cpu_ms / paid, 3),
                basis='service_cpu_ms / paid; exact JVM CPU ms over measured window',
                exact_window=True,
            )
        reason = 'no_paid_orders'
    elif valid_cores is not None:
        if not paid:
            reason = 'no_paid_orders'
        elif measured_seconds is not None:
            return dict(
                service_cpu_ms=preserved_cpu_ms,
                total_service_cpu_ms=total_cpu_ms,
                mean_service_cores=valid_cores,
                total_mean_service_cores=total_cores,
                measured_seconds=measured_seconds,
                cpu_ms_per_paid={svc: round(cores * measured_seconds * 1000 / paid, 3) for svc, cores in valid_cores.items()},
                total_cpu_ms_per_paid=round(total_cores * measured_seconds * 1000 / paid, 3),
                basis='mean_service_cores * measured_seconds / paid; includes setup, terminate, and background work in measured window',
                exact_window=True,
            )
        else:
            reason = 'missing_measured_seconds'
    elif raw_cpu_ms is not None or raw_mean_cores is not None:
        reason = 'invalid_cpu_metrics'
    else:
        reason = 'missing_cpu_metrics'

    return dict(
        service_cpu_ms=preserved_cpu_ms,
        total_service_cpu_ms=total_cpu_ms,
        mean_service_cores=preserved_cores,
        total_mean_service_cores=total_cores,
        measured_seconds=measured_seconds,
        cpu_ms_per_paid=None,
        total_cpu_ms_per_paid=None,
        basis='raw_only: ' + reason,
        exact_window=False,
    )


def _http_evidence(row, timers, paid):
    requests = row.get('requests')
    if isinstance(requests, dict) and all(isinstance(k, str) and _non_negative_int(v) for k, v in requests.items()):
        client_total = sum(requests.values())
        client = dict(
            total_calls=client_total,
            per_paid=round(client_total / paid, 3) if paid else None,
            by_step=dict(requests),
            by_step_per_paid={k: round(v / paid, 3) for k, v in requests.items()} if paid else None,
        )
    else:
        client = None

    gw_timers = timers.get('gateway') if isinstance(timers, dict) else None
    if isinstance(gw_timers, dict):
        gw_total = sum(entry['count'] for key, entry in gw_timers.items()
                       if isinstance(key, str) and key.startswith('spring_cloud_gateway_requests:') and _valid_timer(entry))
        gateway = dict(total_calls=gw_total, per_paid=round(gw_total / paid, 3) if paid else None)
    else:
        gateway = None

    if isinstance(timers, dict):
        grouped = {}
        internal_total = 0
        for svc_timers in timers.values():
            if not isinstance(svc_timers, dict):
                continue
            for key, entry in svc_timers.items():
                if not isinstance(key, str) or not key.startswith('mall_internal_http:') or not _valid_timer(entry):
                    continue
                internal_total += entry['count']
                parts = key.split(':')
                op_key = f'{parts[1]}:{parts[2]}' if len(parts) >= 3 else key
                bucket = grouped.setdefault(op_key, [0, 0.0])
                bucket[0] += entry['count']
                bucket[1] += float(entry['total_ms'])
        by_operation = {
            op_key: dict(
                count=count,
                total_ms=round(total_ms, 3),
                mean_ms=round(total_ms / count, 3) if count > 0 else None,
                per_paid=round(count / paid, 3) if paid else None,
            )
            for op_key, (count, total_ms) in grouped.items()
        }
        internal = dict(
            total_calls=internal_total,
            per_paid=round(internal_total / paid, 3) if paid else None,
            by_operation=by_operation,
        )
    else:
        internal = None

    return dict(client=client, gateway=gateway, internal=internal)


def _sql_evidence(row, paid):
    statements = row.get('sql_statements')
    if not isinstance(statements, dict):
        return None
    total_ops = 0
    matched = 0
    by_schema = collections.Counter()
    by_verb = collections.Counter()
    session_reads = 0
    commits = 0
    for key, entry in statements.items():
        if not isinstance(key, str) or not isinstance(entry, dict) or not _non_negative_int(entry.get('count')):
            continue
        count = entry['count']
        if count <= 0:
            continue
        total_ops += count
        matched += 1
        parts = key.split(':', 2)
        if len(parts) == 3:
            schema, verb, table = parts
            by_schema[schema] += count
            by_verb[verb] += count
            if verb == 'SELECT' and table in SESSION_READS:
                session_reads += count
            if verb == 'COMMIT':
                commits += count
    return dict(
        total_ops=total_ops,
        per_paid=round(total_ops / paid, 3) if paid else None,
        by_schema=dict(by_schema),
        by_schema_per_paid={k: round(v / paid, 3) for k, v in by_schema.items()} if paid else None,
        by_verb=dict(by_verb),
        session_reads=session_reads,
        commits=commits,
        matched_statements=matched,
        basis='performance_schema delta across mall_coupon/mall_order/mall_seckill; includes background work in sample window',
    )


def checkout_cost_evidence(row):
    if not isinstance(row, dict):
        raise TypeError('Expected stage result dictionary')
    cost_case = row.get('cost_case')
    valid_case = cost_case in COST_CASES
    clean = _clean_probe(row)
    paid_raw = row.get('paid')
    paid = paid_raw if (_non_negative_int(paid_raw) and paid_raw > 0) else None
    failures = row.get('failures')
    timers = row.get('timers')
    checkout_phases = _collect_checkout_phases(timers)
    pay_expected = paid if (clean and valid_case) else None
    if clean and valid_case:
        bind_expected = 0 if cost_case == 'plain' else paid
    else:
        bind_expected = None
    gateway_expected = paid if clean else None

    pay = _phase_group_evidence(checkout_phases, 'pay', paid, pay_expected)
    bind = _phase_group_evidence(checkout_phases, 'bind', paid, bind_expected)
    gateway = _gateway_evidence(timers, paid, gateway_expected)
    complete = (
        clean
        and valid_case
        and pay['closed'] is True and pay['count_matched'] is True
        and bind['closed'] is True and bind['count_matched'] is True
        and gateway['closed'] is True and gateway['count_matched'] is True
    )
    return dict(
        cost_case=cost_case,
        kind=row.get('kind'),
        status=row.get('status'),
        clean_probe=clean,
        complete=complete,
        samples=dict(
            planned=row.get('planned'),
            launched=row.get('launched'),
            paid=paid_raw,
            failures=dict(failures) if isinstance(failures, dict) else None,
        ),
        phases=dict(pay=pay, bind=bind, gateway=gateway),
        cpu=_cpu_evidence(row, paid),
        http=_http_evidence(row, timers, paid),
        sql=_sql_evidence(row, paid),
    )
