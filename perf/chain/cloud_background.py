import re

from cloud_checkout import GROUP, assignments, require


GROUPS = {'legacy': 'order-seckill-consumer-group', 'sql': 'order-admission-v2-group', 'current': GROUP}
METRICS = ('fetch', 'records_consumed')


def settings(extended):
    result = []
    for prefix, original in (('', 32768), ('durable-', 16384)):
        base = '--mall.order.kafka.' + prefix + 'fetch-'
        result.extend([base + 'min-bytes=' + str(1 if extended else original),
                       base + 'max-wait-ms=' + str(500 if extended else 20)])
    return result


def counters(payload):
    readings = {}
    lines = payload.splitlines()
    for kind, group in GROUPS.items():
        owned = assignments(payload, group)
        require(owned == [1] * 8, 'Unexpected order partition assignment: ' + kind)
        ids = set(re.findall(r'^kafka_consumer_coordinator_assigned_partitions\{[^\n]*?\bclient_id="consumer-'
                             + re.escape(group) + r'-(\d+)"', payload, re.MULTILINE))
        for metric in METRICS:
            name = 'kafka_consumer_fetch_manager_' + metric + '_total'
            values = {}
            for line in lines:
                if not line.startswith(name + '{') or re.search(r'\btopic="', line):
                    continue
                match = re.search(r'\bclient_id="consumer-' + re.escape(group) + r'-(\d+)"', line)
                if not match:
                    continue
                count = float(line.split()[-1])
                require(count.is_integer() and count >= 0 and match[1] not in values,
                        'Invalid ' + kind + ' consumer observation: ' + metric)
                values[match[1]] = int(count)
            require(len(values) == len(owned) and values.keys() == ids,
                    'Missing ' + kind + ' consumer observation: ' + metric)
            for client, value in values.items():
                readings[f'consumer_{kind}_{metric}_{client}'] = value
    return readings


def activity(delta):
    totals = {}
    for kind in GROUPS:
        group = {}
        for metric in METRICS:
            series = [count for name, count in delta.items() if name.startswith(f'consumer_{kind}_{metric}_')]
            require(len(series) == 8 and min(series) >= 0, 'Changed consumer identities or reset counters')
            group[metric] = sum(series)
        if kind != 'current':
            require(group['records_consumed'] == 0, 'Unexpected traffic on background order topic')
        totals[kind] = group
    return totals


def idle(before, after, seconds):
    require(before.keys() == after.keys() and seconds >= 4, 'Unstable idle consumer observation')
    totals = activity({key: after[key] - count for key, count in before.items()})
    require(all(group['fetch'] > 0 and group['records_consumed'] == 0 for group in totals.values()),
            'Expected an idle stack with polling consumers')
    return dict(seconds=round(seconds, 3), activity=totals)


def stage(row):
    totals = activity(row['delta'])
    if row['kind'] == 'probe':
        require(all(group['fetch'] > 0 for group in totals.values()), 'Missing consumer fetch activity')
    if row['audit_passed']:
        require(totals['current']['records_consumed'] >= row['paid'], 'Missing durable order consumption')
    return totals
