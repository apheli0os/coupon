import cloud_checkout as lab
import cloud_claims as claims
import cloud_expiry
import cloud_issuer_threads as issuer
import cloud_layout_trial as layout
from cloud_checkout import require, value


ARMS = ('admit-base', 'admit-prepared')
PAIRS = {'component-admit-pair': ARMS, 'component-admit-reverse': ARMS[::-1]}
PREFIX = 'mall_coupon_issue_'
SWITCHES = ('prepared-wallet', 'prepared-ledger', 'combined-preflight', 'combined-bucket-view',
            'prepared-delivery-read', 'reuse-created-dispatch', 'reuse-verified-snapshots', 'collect-first')


def settings(prepared):
    return {**dict.fromkeys(SWITCHES, prepared), 'batch-size': 64 if prepared else 32,
            'batch-wake-size': 8, 'batch-linger-ms': 12 if prepared else 0}


def configure(data):
    prepared = data['arm'] == ARMS[1]
    lanes, buckets = layout.ARMS['quota-2']
    data.update(partitions=lanes, buckets=buckets, issuer_partitioning='native', optimized_pricing=prepared,
                admission_settings=settings(prepared), comparison_scope='coupon_admission_bundle')


def options(data):
    prepared = data['arm'] == ARMS[1]
    require(data['arm'] in ARMS and data['suite'] in PAIRS and data['admission_settings'] == settings(prepared)
            and data['optimized_pricing'] is prepared and data['combined_binding'] is True
            and (data['partitions'], data['buckets']) == layout.ARMS['quota-2'] and data['issuer_partitioning'] == 'native',
            'Invalid admission bundle')
    if not prepared:
        return []
    return ['--mall.coupon.issue.' + key + '=' + str(flag).lower() for key, flag in data['admission_settings'].items()]


def verify_first(first, second):
    controls = ('scope', 'workload', 'route', 'services', 'mode', 'order_notification', 'direct_expedite', 'combined_binding',
                'outbox_wake_delay_ms', 'quote_context', 'service_limits', 'first_coupon_read_ms', 'identity_reuse',
                'combined_quota', 'merchant_polling', 'merge_merchant_poll', 'await_posting', 'primary', 'processors_per_service',
                'application_compilation_flags', 'comparison_scope')
    for data in (first, second):
        options(data)
    require((first['arm'], second['arm']) == PAIRS[second['suite']] and all(first[k] == second[k] for k in controls),
            'Mismatched admission controls')


def assigned(coupon, data):
    observed = lab.assignments(coupon, 'coupon-issue-v2-group')
    data['issuer_assignment'] = observed
    return observed == [4, 4]


def counters(metrics, data):
    options(data)
    coupon, order = metrics['coupon'], metrics['order']
    prepared = data['arm'] == ARMS[1]

    def count(metric, *tags):
        result = value(coupon, PREFIX + metric, *tags)
        require(result is not None and result >= 0 and result.is_integer(), 'Invalid issuer measurement ' + metric)
        return int(result)

    for service in ('order', 'seckill'):
        for metric, expected in (('activity_partitions', 1), ('topic_partitions', layout.TOPIC_PARTITIONS)):
            observed = value(metrics[service], 'mall_' + service + '_kafka_durable_' + metric)
            require(observed == expected, f'Unexpected {service} {metric}: {observed}')
    require('mall_coupon_issue_partition_' not in coupon, 'Native coupon routing required')
    require(assigned(coupon, data), f"Unexpected issuer assignment: {data.get('issuer_assignment')}")
    require(value(coupon, 'mall_coupon_lock_combined_prefetch') == 1
            and value(coupon, 'mall_coupon_settlement_guarded_enabled') == 0
            and value(coupon, 'mall_coupon_reconcile_page_size') == 256
            and value(order, 'mall_order_coupon_bind_guarded') == 1 and value(order, 'mall_order_coupon_bind_enabled') == 0
            and value(order, 'mall_order_payment_capture_enabled') == 0
            and value(order, 'mall_order_payment_capture_guarded_percent') == 100
            and value(coupon, PREFIX + 'publisher_capacity') is None
            and all(count(k) == 0 for k in ('expedite_await_pending_signal_enabled', 'expedite_reserve_enabled',
                                            'fused_bucket_enabled', 'wallet_grouping')), 'Unexpected admission comparison controls')
    claims.verify_admission_arm(coupon, False)
    issuer.ahead_counters(coupon, 'inline')
    wallet = claims.verify_wallet_arm(coupon, prepared)
    readings = claims.ledger_measurements(coupon, 'prepared' if prepared else 'mapper')
    observed = {'prepared-wallet': wallet is not None, 'prepared-ledger': bool(readings)}
    for key, name in (('combined-preflight', 'preflight_enabled'), ('combined-bucket-view', 'ledger_bucket_view_enabled'),
                      ('prepared-delivery-read', 'ledger_delivery_prepared'), ('reuse-created-dispatch', 'reuse_created'),
                      ('reuse-verified-snapshots', 'reuse_verified'), ('collect-first', 'batch_collect_first'),
                      ('batch-size', 'batch_limit'), ('batch-wake-size', 'batch_wake_size'), ('batch-linger-ms', 'batch_linger_ms')):
        observed[key] = count(name)
    require(observed == data['admission_settings'], 'Incorrect observed admission bundle')
    data['observed_admission'] = observed
    readings.update(issuer.credit_counters(coupon, 0))
    readings.update(issuer.dispatch_counters(coupon, prepared))
    readings.update(issuer.snapshot_counters(coupon, 'reuse' if prepared else 'decode'))
    readings.update(claims.read_counters(coupon, dict.fromkeys(('batch_quota_read', 'optimistic_confirm'), int(prepared))))
    readings['admission_linger'] = claims.linger_observation(coupon, observed['batch-linger-ms'])
    for phase in ('admission', 'delivery'):
        for field in ('count', 'sum'):
            readings[phase + '_' + field] = count('batch_size_' + field, f'phase="{phase}"')
    for outcome in ('accepted', 'delivered', 'replayed', 'retry', 'dispatch_failed', 'linger_target',
                    'linger_deadline', 'linger_interrupted', 'admission_split'):
        readings[outcome] = count('operations_total', f'outcome="{outcome}"')
    for outcome in ('fresh', 'history', 'failed'):
        readings['preflight_' + outcome] = count('preflight_requests_total', f'outcome="{outcome}"')
    if prepared:
        readings.update(wallet_bound=wallet, fresh_views=issuer.fresh_views(coupon), delivery_reads=issuer.delivery_reads(coupon))
        for name in ('summaries', 'confirmations', 'bucket_reads'):
            readings['ledger_' + name] = count('ledger_' + name + '_total')
    require(all(v >= 0 and int(v) == v for v in readings.values()), 'Invalid admission workload')
    return {key: int(v) for key, v in readings.items()}


def evidence(row, data):
    delta = row['path_delta']
    prepared = data['arm'] == ARMS[1]
    requests, groups = delta['admission_sum'], delta['admission_count']
    delivered = delta['delivered']
    require(0 <= groups <= requests <= groups * data['observed_admission']['batch-size']
            and requests <= row['calls'].get('claim', 0) <= row['launched']
            and 0 <= delta['delivery_count'] <= delta['delivery_sum']
            and row['reports']['checkout']['peak'] <= 512, 'Invalid admission batch sizes')
    if not row['interrupted']:
        sample = dict(delta=delta, delivered=delivered, timers=row['timers']['coupon'])
        require(requests == delta['accepted'] == delivered == row['planned']
                and delta['snapshot_verified'] + delta['snapshot_decoded'] == delta['delivery_sum'] >= delivered,
                'Unmatched coupon admission and delivery')
        claims.verify_wakes(delta)
        issuer.verify_dispatch(sample, prepared)
        if prepared:
            claims.verify_lock_work(sample, 'both', 2)
            issuer.verify_preflight(sample, 'combined')
            issuer.verify_views(delta, True, groups)
            require(delta['preflight_fresh'] == requests and min(delta['ledger_inserts'], delta['wallet_bound']) >= delivered,
                    'Missing prepared admission or wallet writes')
        else:
            issuer.verify_source(sample, 'decode')
            require(not any(delta[k] for k in ('hits_batch_quota_read', 'hits_optimistic_confirm', 'admission_linger',
                                                'preflight_fresh', 'preflight_history', 'preflight_failed')),
                    'Baseline used prepared admission')
    grouped = requests > groups
    used = prepared and not row['interrupted'] and all(delta[k] > 0 for k in
           ('admission_linger', 'fresh_views', 'hits_optimistic_confirm', 'delivery_reads', 'snapshot_verified'))
    return dict(prepared=prepared, admission_groups=groups, admission_rows=requests, grouped=grouped,
                delivery_groups=delta['delivery_count'], delivery_rows=delta['delivery_sum'],
                waits=delta['admission_linger'], target=delta['linger_target'], deadline=delta['linger_deadline'],
                verified_snapshots=delta['snapshot_verified'], decoded_snapshots=delta['snapshot_decoded'],
                prepared_delivery_reads=delta.get('delivery_reads', 0), bundle_observed=used, path_exercised=used and grouped)


def audit(runner, row):
    path = row['layout_path']
    path.pop('path_exercised', None)
    path['both_buckets_used'] = sum(b[3] > 0 for b in path['bucket_counts']) == 2
    if row['interrupted']:
        _, template, first = cloud_expiry.cohort(row)
        linked = int(runner.sql(f"""
            SELECT COUNT(*) FROM mall_coupon.coupon_claim_issue i
            JOIN mall_coupon.user_coupon w ON w.id=i.claim_id AND w.template_id=i.template_id AND w.user_id=i.user_id
            WHERE i.template_id={template} AND i.user_id BETWEEN {first} AND {first+row['planned']-1}
              AND i.user_ordinal=1 AND i.delivered_at IS NOT NULL AND i.retry_at IS NULL
        """))
        require(linked == row['final_counts']['issues'], 'Unmatched interrupted coupon ownership')
    else:
        linked = row['verified_payments']
        require(linked == row['planned'] == row['final_counts']['issues'], 'Unmatched paid coupon ownership')
    row['admission_path'].update(verified_wallet_links=linked, payments=row['verified_payments'],
                                redeemed=row['settlement_states']['ledger']['settled'])
