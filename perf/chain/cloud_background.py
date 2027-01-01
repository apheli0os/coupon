import re

from cloud_checkout import GROUP, TOPIC, assignments, check_host, execute, require


GROUPS = {'legacy': 'order-seckill-consumer-group', 'sql': 'order-admission-v2-group', 'current': GROUP}
TOPICS = {'legacy': 'seckill-topic', 'sql': 'seckill-admission-v2', 'current': TOPIC}


def settings(extended):
    result = []
    for prefix, original in (('', 32768), ('durable-', 16384)):
        base = '--mall.order.kafka.' + prefix + 'fetch-'
        result.extend([base + 'min-bytes=' + str(1 if extended else original),
                       base + 'max-wait-ms=' + str(500 if extended else 20)])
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


def counters(payload, compatibility=8):
    require(compatibility in (1, 8), 'Unexpected compatibility worker count')
    if compatibility == 8:
        return group_counters(payload, GROUPS, [1] * 8)
    return (group_counters(payload, {k: GROUPS[k] for k in ('legacy', 'sql')}, [8])
            | group_counters(payload, {'current': GROUPS['current']}, [1] * 8))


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


def idle(before, after, seconds, compatibility=8):
    require(before.keys() == after.keys() and seconds >= 4, 'Unstable idle consumer observation')
    totals = activity({key: after[key] - count for key, count in before.items()}, compatibility=compatibility)
    require(all(group['fetch'] > 0 for group in totals.values()), 'Expected live polling consumers')
    return dict(seconds=round(seconds, 3), activity=totals)


def stage(row, compatibility=8):
    totals = activity(row['delta'], compatibility=compatibility)
    if row['kind'] == 'probe':
        require(all(group['fetch'] > 0 for group in totals.values()), 'Missing consumer fetch activity')
    return totals
