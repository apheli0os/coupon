import cloud_checkout as lab
from cloud_checkout import require


ARMS = ('immediate', 'reserved')
PAIRS = {'component-expedite-pair': ARMS, 'component-expedite-reverse': ARMS[::-1]}
PREFIX = 'mall_coupon_issue_expedite_'
RESERVE = ('reserve_attempt', 'reserve_pending', 'reserve_started', 'reserve_released')


def verify_first(first, second):
    controls = ('scope', 'workload', 'route', 'services', 'mode', 'order_notification', 'direct_expedite',
                'combined_binding', 'optimized_pricing', 'outbox_wake_delay_ms', 'quote_context', 'service_limits',
                'first_coupon_read_ms', 'identity_reuse', 'combined_quota', 'buckets', 'partitions',
                'await_pending_signal', 'merchant_polling', 'primary')
    require((first['arm'], second['arm']) == PAIRS[second['suite']]
            and all(arm['reserve_before_validation'] is (arm['arm'] == 'reserved') for arm in (first, second))
            and all(first[k] == second[k] for k in controls), 'Mismatched expedite comparison')


def read(payload, metric, *tags):
    value = lab.value(payload, PREFIX + metric, *tags)
    require(value is not None and value >= 0 and value.is_integer(), 'Invalid expedite metric ' + metric)
    return int(value)


def held(payload, enabled):
    active = read(payload, 'reserve_held')
    require(active <= (2 if enabled else 0), 'Unexpected held expedite permits')
    return active


def counters(payload, enabled):
    require(read(payload, 'reserve_enabled') == int(enabled) and read(payload, 'reserve_capacity') == 2,
            'Unexpected expedite reservation settings')
    values = {}
    for outcome in (*RESERVE, 'coalesced', 'clock_deferred', 'delivered'):
        count = read(payload, 'operations_total', f'outcome="{outcome}"')
        require(enabled or outcome not in RESERVE or count == 0, 'Control used expedite reservations')
        values['green_' + outcome] = count
    for phase in ('request', 'worker_queue', 'worker'):
        values['green_' + phase + '_count'] = read(payload, 'duration_seconds_count', f'phase="{phase}"')
    return values


def drained(delta, active):
    return (active == 0 and delta['green_worker_queue_count'] == delta['green_worker_count']
            and delta['green_reserve_attempt'] == delta['green_reserve_pending'] + delta['green_reserve_released'])


def evidence(row, delta, enabled, active):
    attempts, pending, started, released = (delta['green_' + key] for key in RESERVE)
    calls = row['calls'].get('expedite', 0)
    requests = delta['green_request_count']
    workers = delta['green_worker_count']
    validates = delta['green_order_validations']
    queue = delta['green_queue_pending']
    rejects = delta['green_worker_queue']
    entry = delta['green_entry_permit']
    fallback = delta['green_receipt_fallback']
    credited, replayed = delta['green_credited'], delta['green_replayed']
    samples = row['reserve_held_samples']
    require(samples[0] == 0 and all(0 <= held_count <= (2 if enabled else 0) for held_count in samples)
            and min(delta.values()) >= 0 and drained(delta, active),
            'Expedite work did not drain')
    require(not any(delta['receipt_' + key] for key in ('direct', 'notified', 'timeout')),
            'Claim POST waited for delivery')
    require(started <= released <= validates and (started == workers if enabled else not attempts)
            and workers + rejects <= validates and validates + queue + pending + entry + fallback <= calls
            and credited + replayed == delta['green_delivered'] <= workers and requests <= calls,
            'Unattributed expedite work')
    if not row['interrupted']:
        client = row['client_receipts']['expedite']
        require(requests == calls and delta['remote_order_reads'] == delta['quote_fallback'] + validates
                and pending + queue + rejects <= client['PENDING']
                and entry <= row['pressure']['client_throttled'] and delta['green_receipt_hit'] <= client['DELIVERED'],
                'Unmatched expedite receipt fallback')
    timers = row['timers']['coupon']
    return dict(path_exercised=pending > 0, enabled=enabled, capacity=2, attempts=attempts, pending=pending,
                started=started, released=released, peak_held_sample=max(samples), held_after_client=samples[-1],
                held_after_drain=active, requested=calls, observed_requests=requests,
                order_validations=validates, remote_order_reads=delta['remote_order_reads'],
                quote_reads=delta['quote_fallback'], entry_rejected=entry, worker_rejected=rejects, queue_pending=queue,
                receipt_fallback=fallback, receipt_hits=delta['green_receipt_hit'], receipt_reads=row['calls'].get('receipt', 0),
                client_receipts=row['client_receipts']['expedite'], throttled=row['pressure']['client_throttled'],
                worker_runs=workers, queue_observations=delta['green_worker_queue_count'],
                credited=credited, replayed=replayed, coalesced=delta['green_coalesced'],
                already_delivered=delta['green_already_delivered'], leased=delta['green_leased'],
                clock_deferred=delta['green_clock_deferred'],
                deferred=delta['green_wait_deferred'], timeout=delta['green_timeout'], failed=delta['green_failed'],
                timings={phase: timers.get('mall_coupon_issue_expedite_duration:' + phase)
                         for phase in ('request', 'order_validation', 'worker_queue', 'worker')})


def settlement(row):
    final = row['final_counts']
    path = row['expedite_path']
    path['payments'] = dict(planned=row['planned'], launched=row['launched'], captured=row['captured'],
                            charges=final['charges'], posted=final['postings'], verified=row['verified_payments'],
                            redeemed=row['settlement_states']['ledger']['settled'],
                            missing_client_receipts=row['posted_without_capture_receipt'])
    path['debt'] = row.get('debt')
    path['window'] = row.get('windows', {}).get('checkout')
    path['cutoff'] = row['reports']['checkout'].get('stop_at')
