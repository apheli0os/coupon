import cloud_expiry
import cloud_issuer_threads as issuer
from cloud_checkout import require, value


QUOTA = ('quota-1', 'quota-2')
LANES = ('lanes-1', 'lanes-8')
ARMS = {'quota-1': (1, 1), 'quota-2': (1, 2), 'lanes-1': (1, 2), 'lanes-8': (8, 2)}
PAIRS = {'component-quota-pair': QUOTA, 'component-quota-reverse': QUOTA[::-1],
         'component-lanes-pair': LANES, 'component-lanes-reverse': LANES[::-1]}
TOPIC_PARTITIONS = 8


def verify_first(first, second):
    controls = ('scope', 'workload', 'route', 'services', 'mode', 'order_notification', 'direct_expedite',
                'combined_binding', 'optimized_pricing', 'outbox_wake_delay_ms', 'quote_context', 'service_limits',
                'first_coupon_read_ms', 'identity_reuse', 'combined_quota', 'issuer_partitioning')
    require((first['arm'], second['arm']) == PAIRS[second['suite']]
            and all((arm['partitions'], arm['buckets']) == ARMS[arm['arm']] for arm in (first, second))
            and all(first[key] == second[key] for key in controls), 'Mismatched wallet layouts')


def counters(metrics, lanes, data):
    require((lanes, data['buckets']) == ARMS[data['arm']] and lanes == data['partitions'],
            'Inconsistent wallet layout')
    observed = {}
    for service in ('order', 'seckill'):
        prefix = 'mall_' + service + '_kafka_durable_'
        active = value(metrics[service], prefix + 'activity_partitions')
        topic = value(metrics[service], prefix + 'topic_partitions')
        require(active == lanes and topic == TOPIC_PARTITIONS, 'Unexpected partition layout on ' + service)
        observed[service] = dict(activity_partitions=int(active), topic_partitions=int(topic))
    coupon = metrics['coupon']
    require('mall_coupon_issue_partition_' not in coupon and data['issuer_partitioning'] == 'native',
            'Unexpected coupon routing')
    require(value(coupon, 'mall_coupon_issue_optimistic_confirm') == 0
            and value(coupon, 'mall_coupon_issue_batch_quota_read') == 0
            and value(coupon, 'mall_coupon_lock_combined_prefetch') == 1
            and value(coupon, 'mall_coupon_issue_expedite_await_pending_signal_enabled') == 0,
            'Unexpected wallet comparison controls')
    data['observed_layout'] = observed
    return issuer.credit_counters(coupon, 0)


def attempts(row, width):
    delta = row['path_delta']
    issuer.verify_routing(delta, 0, row['paid'] if width > 1 else 0)
    counts = {scope: dict(batches=delta[f'credit_{scope}_count'], rows=delta[f'credit_{scope}_sum'])
              for scope in ('single', 'mixed')}
    require(width > 1 or not any(item['rows'] for item in counts.values()), 'Single quota used bucket credit')
    return dict(confirmation_attempts=counts, path_exercised=False)


def base_partition(activity):
    key = str(activity).encode('ascii')
    multiplier = 0x5bd1e995
    mask = 0xffffffff
    result = 0x9747b28c ^ len(key)
    for start in range(0, len(key), 4):
        block = key[start:start+4]
        part = int.from_bytes(block, 'little')
        if len(block) == 4:
            part = (part * multiplier) & mask
            part = ((part ^ (part >> 24)) * multiplier) & mask
            result = ((result * multiplier) & mask) ^ part
        else:
            result = ((result ^ part) * multiplier) & mask
    result = ((result ^ (result >> 13)) * multiplier) & mask
    return ((result ^ (result >> 15)) & 0x7fffffff) % TOPIC_PARTITIONS


def quota_evidence(sql, template, first, planned, width, totals):
    raw = sql(f"""
        SELECT 'bucket',bucket_id,quota,issued,confirmed FROM mall_coupon.coupon_template_bucket
        WHERE template_id={template}
        UNION ALL
        SELECT 'issue',MOD(user_id,{width}),COUNT(*),COUNT(delivered_at),
               COUNT(DISTINCT IF(user_id BETWEEN {first} AND {first+planned-1}
                   AND request_key=CONCAT('checkout-',{template},'-',user_id),user_id,NULL))
        FROM mall_coupon.coupon_claim_issue WHERE template_id={template} GROUP BY MOD(user_id,{width})
        ORDER BY 1,2
    """)
    buckets, usage = [], {}
    for line in raw.splitlines():
        kind, index, a, b, c = line.split()
        index, a, b, c = map(int, (index, a, b, c))
        if kind == 'bucket':
            buckets.append([index, a, b, c])
        else:
            require(kind == 'issue' and 0 <= index < width and index not in usage and a == b == c > 0
                    and a <= (planned + width - 1 - (index - first) % width) // width,
                    'Invalid coupon issue ownership')
            usage[index] = a
    require(sum(usage.values()) == totals['issues'] == totals['received'] == totals['wallet']
            and totals['quota'] == planned and totals['closed'] == 2, 'Coupon totals differ')
    if width == 1:
        require(not buckets, 'Unexpected single quota buckets')
    elif usage or buckets:
        require(len(buckets) == width and sum(b[1] for b in buckets) == planned
                and all(index == k and quota >= issued == confirmed == usage.get(k, 0)
                        for k, (index, quota, issued, confirmed) in enumerate(buckets)),
                'Coupon bucket quota or usage differs')
    return buckets


def order_evidence(sql, activity, template, first, planned, lanes, totals):
    base = base_partition(activity)
    raw = sql(f"""
        SELECT MOD(user_id,{lanes}),COALESCE(kafka_partition,-1),COUNT(*),COUNT(DISTINCT user_id),
               COUNT(DISTINCT kafka_offset),COALESCE(MIN(kafka_offset),-1),COALESCE(MAX(kafka_offset),-1),
               COUNT(DISTINCT IF(user_id BETWEEN {first} AND {first+planned-1}
                     AND request_key=CONCAT('checkout-',{template},'-',user_id)
                     AND allocation_slot BETWEEN 1 AND {planned} AND stock_bucket BETWEEN 0 AND 15
                     AND MOD(allocation_slot-1,{lanes})=MOD(user_id,{lanes})
                     AND MOD(stock_bucket,{lanes})=MOD(user_id,{lanes}),allocation_slot,NULL))
        FROM mall_order.seckill_kafka_durable_record WHERE activity_id={activity}
        GROUP BY MOD(user_id,{lanes}),kafka_partition ORDER BY 1,2
    """)
    partitions = []
    for line in raw.splitlines():
        lane, partition, size, users, offsets, low, high, slots = map(int, line.split())
        require(0 <= lane < lanes and partition == (base + lane) % TOPIC_PARTITIONS
                and 0 <= low <= high and high - low + 1 >= size
                and size <= (planned + lanes - 1 - lane) // lanes
                and size == users == offsets == slots > 0, 'Invalid order partition, offset or slot ownership')
        partitions.append(dict(lane=lane, partition=partition, orders=size, offsets=offsets,
                               min_offset=low, max_offset=high, slots=slots))
    require(len({p['partition'] for p in partitions}) == len(partitions)
            and sum(p['orders'] for p in partitions) == totals['records'] == totals['orders'] <= planned,
            'Unmatched order partitions')
    return base, partitions


def audit(runner, row, totals):
    activity, template, first = cloud_expiry.cohort(row)
    width, lanes = runner.data['buckets'], runner.lanes
    buckets = quota_evidence(runner.sql, template, first, row['planned'], width, totals)
    base, partitions = order_evidence(runner.sql, activity, template, first, row['planned'], lanes, totals)
    require(buckets == row.get('buckets', buckets), 'Changed coupon inventory')
    exercised = (sum(b[3] > 0 for b in buckets) > 1 if runner.arm in QUOTA else len(partitions) > 1)
    path = row['layout_path']
    if 'order_partitions' in path:
        require(path['bucket_counts'] == buckets and path['order_partitions'] == partitions,
                'Wallet layout changed after audit')
    path.update(base_partition=base, order_partitions=partitions, bucket_counts=buckets, path_exercised=exercised)
