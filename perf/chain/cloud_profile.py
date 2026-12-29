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
FENCE_TIMER = 'mall_seckill_kafka_durable_admission_stage'
FENCE_PHASES = ('redis_run_id', 'fence_pre_lock_wait', 'fence_pre_sync', 'min_seq_seed_rpc',
                'redis_reserve', 'redis_signed_payload', 'kafka_produce', 'fence_arbitrate_lock_wait',
                'fence_arbitrate_sync', 'fence_arbitrate_decide', 'redis_mark_acked', 'lookup_redis', 'lookup_order_rpc')
TIMERS = {
    FENCE_TIMER: ('flow', 'stage', 'outcome'),
    'mall_gateway_payment_stage': ('phase',),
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
    'mall_coupon_issue_expedite_duration': ('phase',),
    'mall_coupon_lock_grouped_duration': (),
    'mall_order_coupon_grouped_lock_queue': (),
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
          '/api/coupon/claim/{templateId}/receipt', '/api/coupon/internal/settlement/lock',
          '/api/coupon/internal/settlement/lock-batch'}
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
        if match[1] == 'mall_internal_http' and (
            labels.get('destination') not in ('mall-order-service', 'mall-coupon-service', 'mall-seckill-service')
            or labels.get('operation') not in ('findByActivity', 'findKafkaDurableReceipt', 'kafkaDurableRecordCount',
                                               'getOrder', 'lockCoupon', 'lockCouponBatch', 'unlockCoupon', 'applyCoupon')
            or not re.fullmatch('(?:[1-5][0-9]{2}|none)', labels.get('status', ''))
        ):
            continue
        if match[1] == 'mall_gateway_payment_stage' and labels.get('phase') not in (*PAYMENT_PHASES, 'total'):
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


def timer_delta(before, after):
    result = {}
    for key, end in after.items():
        start = before.get(key)
        if not start or not all(k in start and k in end and end[k] >= start[k] for k in ('count', 'sum')):
            continue
        count = end['count'] - start['count']
        if count > 0:
            elapsed = (end['sum'] - start['sum']) * 1000
            result[key] = dict(count=int(count), total_ms=round(elapsed, 3), mean_ms=round(elapsed / count, 3))
    return result


def scheduler(pid):
    groups = {}
    for file in Path(f'/proc/{pid}/task').glob('*/schedstat'):
        try:
            name = file.with_name('comm').read_text().strip()
            ticks = list(map(int, file.read_text().split()))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        if len(ticks) < 2:
            continue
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
