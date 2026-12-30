import cloud_checkout as lab
from cloud_checkout import require


ARMS = ('bind-single', 'bind-batch')
PAIRS = {'component-bind-pair': ARMS, 'component-bind-reverse': ARMS[::-1]}
PREFIX = 'mall_order_coupon_bind_'
EXITS = ('capacity', 'timeout', 'interrupted')
COUNTERS = ('batches', 'batched', 'singles', 'fallback', 'bypass', 'failures')


def verify_first(first, second):
    controls = ('scope', 'workload', 'route', 'services', 'mode', 'order_notification', 'direct_expedite',
                'combined_binding', 'optimized_pricing', 'outbox_wake_delay_ms', 'quote_context', 'service_limits',
                'first_coupon_read_ms', 'identity_reuse', 'combined_quota', 'buckets', 'partitions', 'await_posting',
                'merchant_polling', 'merge_merchant_poll', 'primary', 'processors_per_service', 'application_compilation_flags')
    require((first['arm'], second['arm']) == PAIRS[second['suite']]
            and all(a['bind_batches'] is (a['arm'] == 'bind-batch') and a['configured_bind_workers'] == 1
                    and a['await_pending_signal'] is False and 'guarded_batches' not in a for a in (first, second))
            and all(first[k] == second[k] for k in controls), 'Mismatched bind comparison')


def coupon_controls(payload):
    redemption = 'mall_coupon_settlement_guarded_'
    if redemption in payload:
        require(all(lab.value(payload, redemption + key) == 0 for key in
                    ('enabled', 'batches_total', 'rows_total', 'fallbacks_total')),
                'Unexpected guarded redemption during bind comparison')
    pending_signal = lab.value(payload, 'mall_coupon_issue_expedite_await_pending_signal_enabled')
    require(pending_signal == 0
            and lab.value(payload, 'mall_coupon_issue_expedite_reserve_enabled') == 0
            and lab.value(payload, 'mall_coupon_lock_combined_prefetch') == 1
            and lab.value(payload, 'mall_coupon_issue_batch_quota_read') == 0
            and lab.value(payload, 'mall_coupon_issue_optimistic_confirm') == 0, 'Unexpected bind coupon controls')
    return bool(pending_signal)


def counters(payload, data):
    def read(metric, *tags):
        value = lab.value(payload, PREFIX + metric, *tags)
        require(value is not None and value.is_integer() and value >= 0, 'Missing coupon bind metric ' + metric)
        return int(value)

    enabled, workers = read('enabled'), read('workers')
    require(enabled == workers == int(data['bind_batches']) and read('shard_grouped') == 0 and read('guarded') == 1
            and lab.value(payload, 'mall_order_payment_capture_enabled') == 0
            and lab.value(payload, 'mall_order_payment_capture_guarded_batches_enabled') == 0
            and lab.value(payload, 'mall_order_payment_capture_workers') == 0, 'Unexpected bind or capture configuration')
    data.update(observed_bind_batches=bool(enabled), observed_bind_workers=workers)
    counts = {'bind_' + key: read(key + '_total') for key in COUNTERS}
    require(sum(line.startswith(PREFIX + 'queue_exit_total{') for line in payload.splitlines()) == len(EXITS),
            'Unexpected bind queue exits')
    for reason in EXITS:
        counts['bind_queue_' + reason] = read('queue_exit_total', f'reason="{reason}"')
    counts['bind_queued'] = read('queue_seconds_count')
    elapsed = lab.value(payload, PREFIX + 'queue_seconds_sum')
    require(elapsed is not None and elapsed >= 0, 'Missing bind queue duration')
    counts['bind_queue_ns'] = round(elapsed * 1e9)
    require(enabled or not any(v for k, v in counts.items() if k != 'bind_singles'), 'Disabled bind used batches')
    return counts


def evidence(row, data):
    delta = row['delta']
    enabled = data['observed_bind_batches']
    calls = row['calls'].get('apply', 0)
    paid_calls = row['calls'].get('pay', 0)
    bound = sum((part['times']['bind'] or {}).get('count', 0) for part in row['split'].values())
    exits = {reason: delta['bind_queue_' + reason] for reason in EXITS}
    batches, batched, singles, fallback, bypass, failures = (delta['bind_' + key] for key in COUNTERS)
    queued, elapsed = delta['bind_queued'], delta['bind_queue_ns']
    require(all(type(v) is int and v >= 0 for v in (batches, batched, singles, fallback, bypass, failures,
                                                    queued, elapsed, *exits.values()))
            and sum(exits.values()) == bypass and failures != 1 and fallback != 1
            and 2 * batches <= batched <= 16 * batches and (queued or not elapsed),
            'Invalid bind workload or queue statistics')
    require(0 <= row['captured'] <= paid_calls == bound <= batched + singles <= calls <= row['launched'] <= row['planned']
            and 0 <= row['reports']['checkout']['peak'] <= min(row['launched'], 512), 'Unattributed bind requests')
    if enabled:
        require(max(batched + failures + fallback + bypass, batched + failures + singles + exits['interrupted']) <= queued <= calls,
                'Unmatched bind queue exits')
    else:
        require(not any((batches, fallback, bypass, failures, queued)), 'Unexpected bind batching')
    if not row['interrupted']:
        require(calls == bound == row['planned'] and queued == (calls if enabled else 0)
                and failures == exits['interrupted'] == 0 and fallback + bypass <= singles, 'Incomplete bind cohort')
    return dict(enabled=enabled, workers=data['observed_bind_workers'], requests=calls, bound=bound,
                batch_commits=batches, batch_rows=batched, singles=singles, fallback=fallback, bypass=bypass,
                failures=failures, queue_exits=exits, queued=queued, bypass_ratio=round(bypass / queued, 6) if queued else None,
                queue_total_ms=round(elapsed / 1e6, 3),
                queue_ms=round(elapsed / 1e6 / queued, 3) if queued else None, path_exercised=batched > 0)


def settlement(row):
    path = row['bind_path']
    final, settled = row['final_counts'], row['settlement_states']
    verified = row['verified_payments']
    require(row['expiry_confirmed'] and row['template_closed'] and lab.settlement_matches(settled, final, verified)
            and row['captured'] <= verified == final['charges'] == final['postings'] <= min(path['bound'], final['orders'])
            and verified - row['captured'] == row['posted_without_capture_receipt']
            and (final['orders'] == verified or row.get('unpaid_recovery', {}).get('complete') is True),
            'Unreconciled bind payments or expiry')
    if not row['interrupted']:
        require(row['audit_passed'] and row['matched_receipts'] == verified == row['planned'],
                'Incomplete bind payment audit')
    path['payments'] = dict(captured=row['captured'], charges=final['charges'], posted=final['postings'],
                            verified=verified, redeemed=settled['ledger']['settled'], used=settled['wallet']['used'],
                            missing_client_receipts=row['posted_without_capture_receipt'])
