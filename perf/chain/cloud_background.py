import math
import re

from cloud_checkout import GROUP, TOPIC, assignments, check_host, execute, require


GROUPS = {'legacy': 'order-seckill-consumer-group', 'sql': 'order-admission-v2-group', 'current': GROUP}
TOPICS = {'legacy': 'seckill-topic', 'sql': 'seckill-admission-v2', 'current': TOPIC}
DURABLE_SIZES = ('one', 'small', 'medium', 'full', 'large')
DURABLE_COUNTERS = (
    ('batched_orders', 'mall_order_kafka_durable_batched_orders_total'),
    ('created_batches', 'mall_order_kafka_durable_created_batches_total'),
    ('segment_fallbacks', 'mall_order_kafka_durable_segment_fallbacks_total'),
    ('batch_deadlock_retries', 'mall_order_kafka_durable_batch_deadlock_retries_total'),
)


def settings(extended, wait_ms=500):
    result = []
    for prefix, original in (('', 32768), ('durable-', 16384)):
        base = '--mall.order.kafka.' + prefix + 'fetch-'
        result.extend([base + 'min-bytes=' + str(1 if extended else original),
                       base + 'max-wait-ms=' + str(wait_ms if extended else 20)])
    return result


def offsets(raw, expected_orders):
    positions = {topic: {} for topic in TOPICS.values()}
    for line in raw.splitlines():
        topic, partition, end = line.strip().split(':')
        require(topic in positions and re.fullmatch('[0-7]', partition) and re.fullmatch('[0-9]+', end)
                and partition not in positions[topic], 'Invalid or duplicate order topic offset')
        positions[topic][partition] = int(end)
    require(all(len(v) == 8 for v in positions.values()), 'Missing order topic partitions')
    totals = {kind: sum(positions[topic].values()) for kind, topic in TOPICS.items()}
    require(totals['legacy'] == totals['sql'] == 0, 'Unexpected messages on a compatibility topic')
    require(totals['current'] == 0 if expected_orders is None else totals['current'] >= expected_orders,
            'Unexpected durable order end offsets')
    return {kind: [positions[topic][str(i)] for i in range(8)] for kind, topic in TOPICS.items()}


def observe_offsets(name, expected_orders=None):
    check_host()
    require(re.fullmatch('checkout-[a-f0-9]{12}', name), 'Invalid isolated stack')
    raw = execute(['docker', 'exec', name + '-1', '/opt/kafka/bin/kafka-get-offsets.sh',
                   '--bootstrap-server', name + '-1:9094', '--topic', '(' + '|'.join(TOPICS.values()) + ')'],
                  timeout=30)
    return offsets(raw, expected_orders)


def counters(payload, compatibility=8, current_concurrency=8):
    require(compatibility in (1, 8), 'Unexpected compatibility worker count')
    require(current_concurrency in (4, 8), 'Unexpected durable worker count')
    current_layout = [8 // current_concurrency] * current_concurrency
    if compatibility == 8 and current_concurrency == 8:
        return group_counters(payload, GROUPS, [1] * 8)
    return (group_counters(payload, {k: GROUPS[k] for k in ('legacy', 'sql')}, [8 // compatibility] * compatibility)
            | group_counters(payload, {'current': GROUPS['current']}, current_layout))


def group_counters(payload, groups, layout):
    readings = {}
    lines = payload.splitlines()
    for kind, group in groups.items():
        owned = assignments(payload, group)
        require(owned == layout, 'Unexpected consumer partition assignment: ' + kind)
        client = re.compile(r'\bclient_id="consumer-' + re.escape(group) + r'-(\d+)"')
        ids = {client.search(line)[1] for line in lines
               if line.startswith('kafka_consumer_coordinator_assigned_partitions{') and client.search(line)}
        values = {}
        for line in lines:
            if not line.startswith('kafka_consumer_fetch_manager_fetch_total{') or re.search(r'\btopic="', line):
                continue
            match = client.search(line)
            if not match:
                continue
            count = float(line.split()[-1])
            require(count.is_integer() and count >= 0 and match[1] not in values, 'Invalid fetch observation: ' + kind)
            values[match[1]] = int(count)
        require(len(values) == len(owned) and values.keys() == ids, 'Missing consumer fetch counters: ' + kind)
        for key, value in values.items():
            readings[f'consumer_{kind}_fetch_{key}'] = value
    return readings


def activity(delta, groups=GROUPS, concurrency=8, compatibility=None):
    totals = {}
    for kind in groups:
        series = [count for name, count in delta.items() if name.startswith(f'consumer_{kind}_fetch_')]
        expected = compatibility if compatibility is not None and kind in ('legacy', 'sql') else concurrency
        require(len(series) == expected and min(series) >= 0, 'Changed consumer identities or reset counters')
        totals[kind] = dict(fetch=sum(series))
    return totals


def idle(before, after, seconds, compatibility=8, current_concurrency=8):
    require(before.keys() == after.keys() and seconds >= 4, 'Unstable idle consumer observation')
    totals = activity({key: after[key] - count for key, count in before.items()},
                      concurrency=current_concurrency, compatibility=compatibility)
    require(all(group['fetch'] > 0 for group in totals.values()), 'Expected live polling consumers')
    return dict(seconds=round(seconds, 3), activity=totals)


def stage(row, compatibility=8, current_concurrency=8):
    totals = activity(row['delta'], concurrency=current_concurrency, compatibility=compatibility)
    if row['kind'] == 'probe':
        require(all(group['fetch'] > 0 for group in totals.values()), 'Missing consumer fetch activity')
    return totals


def _parse_int(token, message):
    require(not token.startswith('-'), message)
    try:
        value = float(token)
    except ValueError as err:
        raise RuntimeError(message) from err
    require(math.isfinite(value) and value.is_integer() and value >= 0, message)
    return int(value)


def _split_labelled(line, message):
    _, rest = line.split('{', 1)
    require('}' in rest, message)
    labels, tail = rest.rsplit('}', 1)
    tokens = tail.split()
    require(len(tokens) == 1, message)
    return labels, _parse_int(tokens[0], message)


def _scalar_metric(lines, name):
    found = None
    for line in lines:
        if line.startswith(name + '{'):
            labels, value = _split_labelled(line, 'Invalid durable metric: ' + name)
            require(not re.search(r'\b(?:topic|partition|client_id|size)="', labels), 'Polluted durable metric: ' + name)
        elif line.startswith(name + ' '):
            tokens = line.split()
            require(len(tokens) == 2, 'Invalid durable metric: ' + name)
            value = _parse_int(tokens[1], 'Invalid durable metric: ' + name)
        else:
            continue
        require(found is None, 'Duplicate durable metric: ' + name)
        found = value
    require(found is not None, 'Missing durable metric: ' + name)
    return found


def _client_series(lines, metric, client, ids, required, partial=False):
    values = {}
    for line in lines:
        if line.startswith(metric + ' '):
            raise RuntimeError('Unlabelled consumer metric: ' + metric)
        if not line.startswith(metric + '{'):
            continue
        _, rest = line.split('{', 1)
        require('}' in rest, 'Invalid consumer metric: ' + metric)
        labels, tail = rest.rsplit('}', 1)
        if re.search(r'\btopic="', labels):
            continue
        match = client.search(labels)
        if not match:
            continue
        require(not re.search(r'\bpartition="', labels) and len(re.findall(r'\bclient_id="', labels)) == 1,
                'Polluted consumer metric: ' + metric)
        tokens = tail.split()
        require(len(tokens) == 1, 'Invalid consumer metric: ' + metric)
        cid = match[1]
        require(cid in ids and cid not in values, 'Unexpected or duplicate consumer metric: ' + metric)
        values[cid] = _parse_int(tokens[0], 'Invalid consumer metric: ' + metric)
    if not partial and (required or values):
        require(values.keys() == ids, 'Missing durable consumer metric: ' + metric)
    return values


def durable_counters(payload, wait_ms, group_offsets, record_samples=None):
    require(isinstance(payload, str), 'Invalid metrics payload')
    require(type(wait_ms) is int and wait_ms in (0, 80), 'Invalid durable fetch wait setting')
    require(isinstance(group_offsets, (bool, int)) and int(group_offsets) in (0, 1),
            'Invalid durable group offsets setting')
    lines = payload.splitlines()
    require(_scalar_metric(lines, 'mall_order_kafka_durable_listener_fetch_wait_ms') == wait_ms,
            'Unexpected durable listener fetch wait setting')
    require(_scalar_metric(lines, 'mall_order_kafka_durable_group_offsets') == int(group_offsets),
            'Unexpected durable group offsets setting')
    require(_scalar_metric(lines, 'mall_order_kafka_durable_segment_limit') == 16,
            'Unexpected durable segment limit setting')
    owned = assignments(payload, GROUP)
    require(owned == [1] * 8, 'Unexpected durable consumer partition assignment')
    client = re.compile(r'\bclient_id="consumer-' + re.escape(GROUP) + r'-(\d+)"')
    ids = set()
    for line in lines:
        if not line.startswith('kafka_consumer_coordinator_assigned_partitions{'):
            continue
        _, rest = line.split('{', 1)
        if '}' not in rest:
            continue
        labels, _ = rest.rsplit('}', 1)
        match = client.search(labels)
        if not match:
            continue
        require(not re.search(r'\b(?:topic|partition)="', labels) and len(re.findall(r'\bclient_id="', labels)) == 1,
                'Polluted durable consumer assignment')
        ids.add(match[1])
    require(len(ids) == 8, 'Unexpected durable consumer partition assignment')
    buckets = {}
    metric = 'mall_order_kafka_durable_listener_batches_total'
    for line in lines:
        if line.startswith(metric + ' '):
            raise RuntimeError('Missing durable listener batch size label')
        if not line.startswith(metric + '{'):
            continue
        labels, value = _split_labelled(line, 'Invalid durable listener batch counter')
        require(not re.search(r'\b(?:topic|partition|client_id)="', labels), 'Polluted durable listener batch counter')
        sizes = re.findall(r'\bsize="([^"]*)"', labels)
        require(len(sizes) == 1 and sizes[0] in DURABLE_SIZES and sizes[0] not in buckets,
                'Invalid or duplicate durable listener batch size')
        buckets[sizes[0]] = value
    require(len(buckets) == len(DURABLE_SIZES), 'Missing durable listener batch counters')
    result = {f'durable_listener_{size}': buckets[size] for size in DURABLE_SIZES}
    for key, name in DURABLE_COUNTERS:
        result['durable_' + key] = _scalar_metric(lines, name)
    commits = _client_series(lines, 'kafka_consumer_coordinator_commit_total', client, ids, True)
    records = _client_series(lines, 'kafka_consumer_fetch_manager_records_consumed_total', client, ids, True,
                             partial=record_samples is not None)
    if record_samples is not None:
        record_samples.append(records)
    commit_ns = _client_series(lines, 'kafka_consumer_commit_sync_time_ns_total', client, ids, False)
    for cid in sorted(ids, key=int):
        result['durable_commits_' + cid] = commits[cid]
        if record_samples is None:
            result['durable_records_' + cid] = records[cid]
        if commit_ns:
            result['durable_commit_ns_' + cid] = commit_ns[cid]
    return result
