import cloud_checkout as lab
import cloud_profile as profile
from cloud_checkout import require


ARMS = ('lock-single', 'lock-batch')
PAIRS = {'component-lock-pair': ARMS, 'component-lock-reverse': ARMS[::-1]}
ORDER = 'mall_order_coupon_grouped_lock_'
COUPON = 'mall_coupon_lock_grouped_'
COUNTS = ('batches', 'batch_rows', 'committed_batches', 'batched', 'singles', 'fallback', 'failures', 'bypass')
EXITS = ('capacity', 'timeout', 'ineligible', 'interrupted')


def verify_first(first, second):
    controls = ('scope', 'workload', 'route', 'services', 'mode', 'order_notification', 'direct_expedite',
                'combined_binding', 'optimized_pricing', 'outbox_wake_delay_ms', 'quote_context', 'service_limits',
                'first_coupon_read_ms', 'identity_reuse', 'combined_quota', 'await_posting', 'merchant_polling',
                'merge_merchant_poll', 'primary', 'processors_per_service', 'application_compilation_flags')
    require((first['arm'], second['arm']) == PAIRS[second['suite']]
            and all(a['grouped_lock'] is (a['arm'] == 'lock-batch') and a['bind_batches'] is False
                    and a['configured_bind_workers'] == a['partitions'] == a['buckets'] == 1
                    and a['await_pending_signal'] is False and 'guarded_batches' not in a for a in (first, second))
            and all(first[k] == second[k] for k in controls), 'Mismatched lock comparison')


def read(payload, name, *tags):
    value = lab.value(payload, name, *tags)
    require(value is not None and value >= 0 and value.is_integer(), 'Missing lock measurement ' + name)
    return int(value)


def duration(payload, name):
    seconds = lab.value(payload, name + '_seconds_sum')
    require(seconds is not None and seconds >= 0, 'Missing lock duration')
    return round(seconds * 1e9)


def rpc_counters(timers):
    result = {}
    internal = 'mall_internal_http:'
    for name, operation in [('single', 'lockCoupon'), ('batch', 'lockCouponBatch')]:
        prefix = internal + 'mall-coupon-service:' + operation + ':'
        selected = {key: entry for key, entry in timers['order'].items() if key.startswith(prefix)}
        require(all('sum' in v and v.get('count', -1) >= 0 and int(v['count']) == v['count']
                    for v in selected.values()), 'Incomplete lock RPC timer')
        count = sum(int(v['count']) for v in selected.values())
        result[name + '_rpc'] = count
        result[name + '_rpc_errors'] = count - int(selected.get(prefix + '200', {}).get('count', 0))
        result[name + '_rpc_ns'] = round(sum(v['sum'] for v in selected.values()) * 1e9)
    result['internal_rpc'] = sum(int(v['count']) for group in timers.values() for k, v in group.items()
                                 if k.startswith(internal) and 'count' in v)
    return result


def counters(metrics, data, timers=None):
    order, coupon = metrics['order'], metrics['coupon']
    enabled = data['grouped_lock']
    settings = {key: read(order, ORDER + key) for key in
                ('enabled', 'workers', 'batch_limit', 'queue_limit', 'wait_ms', 'linger_ms')}
    write = read(coupon, COUPON + 'enabled')
    require(settings == dict(enabled=int(enabled), workers=int(enabled), batch_limit=16, queue_limit=64,
                             wait_ms=120, linger_ms=2) and write == int(enabled), 'Unexpected grouped lock settings')
    data.update(observed_grouped_lock=settings, observed_grouped_write=bool(write))
    counts = {key: read(order, ORDER + key + '_total') for key in COUNTS}
    require(sum(line.startswith(ORDER + 'queue_exit_total{') for line in order.splitlines()) == len(EXITS),
            'Unexpected lock queue exits')
    for key in EXITS:
        counts['exit_' + key] = read(order, ORDER + 'queue_exit_total', f'reason="{key}"')
    for key in ('batches', 'rows', 'fallbacks'):
        counts['service_' + key] = read(coupon, COUPON + key + '_total')
    counts.update(queued=read(order, ORDER + 'queue_seconds_count'), queue_ns=duration(order, ORDER + 'queue'),
                  service_calls=read(coupon, COUPON + 'duration_seconds_count'),
                  service_ns=duration(coupon, COUPON + 'duration'))
    require(enabled or not any(v for k, v in counts.items() if k != 'singles'), 'Disabled grouped lock path used')
    counts['single_locked'] = read(coupon, 'mall_coupon_lock_requests_total', 'outcome="locked"')
    counts.update(rpc_counters(timers if timers is not None else
                               {name: profile.timer_snapshot(raw) for name, raw in metrics.items()}))
    return {'lock_' + key: value for key, value in counts.items()}


def evidence(row, data):
    delta = {k.removeprefix('lock_'): v for k, v in row.get('lock_delta', row['path_delta']).items()
             if k.startswith('lock_')}
    enabled, requests, launched = data['grouped_lock'], row['calls'].get('apply', 0), row['launched']
    batches, rows, committed, batched, singles, fallback, failed, bypass = (delta[k] for k in COUNTS)
    exits = {k: delta['exit_' + k] for k in EXITS}
    queued = delta['queued']
    groups, locked, retries = (delta['service_' + k] for k in ('batches', 'rows', 'fallbacks'))
    single_rpc, batch_rpc = delta['single_rpc'], delta['batch_rpc']
    remote = single_rpc + batch_rpc
    require(all(type(v) is int and v >= 0 for v in delta.values())
            and rows == batched + fallback + failed and 2 * batches <= rows <= 16 * batches
            and 2 * committed <= batched <= 16 * committed and 2 * groups <= locked <= 16 * groups
            and 2 * (batches - committed) <= fallback + failed <= 16 * (batches - committed)
            and fallback != 1 and failed != 1
            and sum(exits.values()) == bypass and fallback + bypass - exits['interrupted'] <= singles
            and (queued or not delta['queue_ns']), 'Invalid lock batching or queue accounting')
    require(0 <= committed <= groups and batched <= locked <= batched + failed
            and groups + retries <= delta['service_calls'] <= batch_rpc <= batches
            and delta['single_locked'] <= single_rpc <= singles and remote <= delta['internal_rpc']
            and delta['single_rpc_errors'] <= single_rpc and delta['batch_rpc_errors'] <= batch_rpc
            and row['bind_path']['bound'] <= locked + delta['single_locked'] <= requests <= launched,
            'Unattributed lock RPCs or commits')
    if enabled:
        require(queued == singles + batched + failed + exits['interrupted'] <= requests,
                'Unmatched lock queue exits')
    else:
        require(not any((queued, batches, bypass, failed, retries)), 'Control used grouped locks')
    if not row['interrupted']:
        require(singles + batched == requests == row['planned'] and singles == single_rpc == delta['single_locked']
                and batch_rpc == batches == groups + retries == delta['service_calls'] and committed == groups
                and 2 * retries <= fallback <= 16 * retries
                and not any((failed, exits['interrupted'], delta['single_rpc_errors'], delta['batch_rpc_errors'])),
                'Incomplete grouped lock cohort')
    return dict(enabled=enabled, requests=requests, path_exercised=batched > 0, batch_attempts=batches,
                batch_rows_attempted=rows, batch_commits=committed, batch_rows=batched, singles=singles,
                batch_ratio=round(batched / requests, 6) if requests else None, fallback=fallback, failures=failed,
                bypass=bypass, queue_exits=exits, queued=queued, queue_total_ms=round(delta['queue_ns']/1e6, 3),
                queue_mean_ms=round(delta['queue_ns']/1e6/queued, 3) if queued else None,
                single_rpc=single_rpc, batch_rpc=batch_rpc, rpc_per_buyer=round(remote / launched, 6) if launched else None,
                internal_rpc_per_buyer=round(delta['internal_rpc'] / launched, 6) if launched else None,
                single_rpc_errors=delta['single_rpc_errors'], batch_rpc_errors=delta['batch_rpc_errors'],
                single_rpc_ms=round(delta['single_rpc_ns']/1e6, 3), batch_rpc_ms=round(delta['batch_rpc_ns']/1e6, 3),
                rpc_total_ms=round((delta['single_rpc_ns'] + delta['batch_rpc_ns']) / 1e6, 3),
                service_batches=groups, service_rows=locked, service_fallbacks=retries,
                batch_service_ms=round(delta['service_ns']/1e6, 3), single_locked=delta['single_locked'])


def settlement(row):
    path, final = row['lock_path'], row['final_counts']
    require(final['settlements'] == path['single_locked'] + path['service_rows']
            and final['stock'] == final['quota'] == row['planned']
            and final['orders'] == final['sold'] == final['records'] == final['contributions']
            and final['issues'] == final['received'] == final['wallet'], 'Unreconciled lock or inventory totals')
    path['payments'] = row['bind_path']['payments']
    path['inventory'] = {k: final[k] for k in ('stock', 'sold', 'wallet', 'settlements')}
    path['inventory']['returned'] = row.get('unpaid_recovery', {}).get('returned', 0)
