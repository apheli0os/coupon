import base64
import collections
import hashlib
import hmac
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_claims
import cloud_expiry
import cloud_orders as orders
import cloud_paths
import cloud_profile as profile
import cloud_wallet_checkout as wallet_checkout
from cloud_checkout import require


SUITE = 'component-activity-collision'
DRIVER = 'perf/chain/cloud-collision.cjs'
LAG_PROBE_SOURCE = 'perf/chain/CollisionLagProbe.java'
LANES = 4
TOPIC_PARTITIONS = 8
FIRST_START = 560000000
FIRST_END = 590000000
FIRST_STRIDE = 100000
ALLOWED_RATES = (1, 5, 10, 20, 40)
ALLOWED_SECONDS = (1, 4, 20)
ALLOWED_TOTALS = (1, 20, 200, 400, 800)
MAX_DRAFTS_PER_TIER = 36
INITIAL_POOL_BATCH = 12
FOLLOWUP_POOL_BATCH = 6
WARMUP_PAIR = (5, 4)
TIERS = (
    (10, 20, ('overlap', 'complementary')),
    (20, 20, ('complementary', 'overlap')),
    (40, 20, ('overlap', 'complementary')),
)
ARMS = ('overlap', 'complementary')
MAX_START_SKEW_MS = 250.0
CPU_SATURATION_PCT = 95.0
LAG_SAMPLE_INTERVAL_S = 0.5
DECIMAL_ID = re.compile(r'[1-9][0-9]{0,18}')


def is_finite_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def valid_first(first):
    return type(first) is int and FIRST_START <= first < FIRST_END and (first - FIRST_START) % FIRST_STRIDE == 0


def require_mode():
    lab.check_host()
    require(
        os.getenv('SUITE') == SUITE
        and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
        and os.getenv('CHECKOUT_SECOND_STACK') == 'false'
        and not lab.SECOND_STACK
        and os.environ.get('MODE') == 'component-orders'
        and not os.getenv('CLAIM_DIRECT')
        and not os.getenv('CHECKOUT_ROUTE'),
        'Activity collision experiment requires an isolated single-stack hosted run',
    )


def draft_partitions(activity_id):
    base, partitions = wallet_checkout.expected_activity_partitions(activity_id, LANES, TOPIC_PARTITIONS)
    return base, sorted(partitions)


def parse_drafts(raw, expected_firsts):
    require(isinstance(raw, dict) and isinstance(raw.get('drafts'), list)
            and len(raw['drafts']) == len(expected_firsts),
            'Unexpected draft batch payload')
    parsed = []
    seen_activities = set()
    for item, expected_first in zip(raw['drafts'], expected_firsts):
        require(isinstance(item, dict), 'Invalid draft record')
        activity = item.get('activity')
        first = item.get('first')
        require(isinstance(activity, str) and DECIMAL_ID.fullmatch(activity)
                and activity not in seen_activities
                and first == expected_first and valid_first(first),
                'Invalid draft identity or buyer range')
        seen_activities.add(activity)
        base, partitions = draft_partitions(activity)
        parsed.append(dict(activity=activity, first=first, base_partition=base, partitions=partitions))
    return parsed


def select_pair_quad(pool):
    buckets = {base: [] for base in range(TOPIC_PARTITIONS)}
    seen = set()
    for draft in pool:
        key = (draft['activity'], draft['first'])
        require(key not in seen, 'Duplicate draft in collision pool')
        seen.add(key)
        base = draft['base_partition']
        require(type(base) is int and 0 <= base < TOPIC_PARTITIONS, 'Invalid draft base partition')
        buckets[base].append(draft)
    for base in range(TOPIC_PARTITIONS):
        if len(buckets[base]) < 2:
            continue
        overlap_pair = [buckets[base][0], buckets[base][1]]
        remaining = {k: (buckets[k][2:] if k == base else buckets[k]) for k in range(TOPIC_PARTITIONS)}
        for comp_base in range(TOPIC_PARTITIONS // 2):
            opposite = comp_base + TOPIC_PARTITIONS // 2
            if remaining[comp_base] and remaining[opposite]:
                comp_pair = [remaining[comp_base][0], remaining[opposite][0]]
                return dict(overlap=overlap_pair, complementary=comp_pair)
    return None


def pair_geometry(arm, drafts):
    require(len(drafts) == 2 and drafts[0]['activity'] != drafts[1]['activity']
            and drafts[0]['first'] != drafts[1]['first'],
            'Collision pair requires two distinct activities')
    bases = [d['base_partition'] for d in drafts]
    parts = [sorted(d['partitions']) for d in drafts]
    union = sorted(set(parts[0]) | set(parts[1]))
    overlap = sorted(set(parts[0]) & set(parts[1]))
    distance = (bases[1] - bases[0]) % TOPIC_PARTITIONS
    if arm == 'overlap':
        require(distance == 0 and len(union) == LANES and len(overlap) == LANES,
                'Overlap arm must share all four partitions')
    elif arm == 'complementary':
        require(distance == TOPIC_PARTITIONS // 2 and len(union) == TOPIC_PARTITIONS and not overlap,
                'Complementary arm must cover all eight partitions without overlap')
    return dict(
        arm=arm,
        bases=bases,
        base_distance=distance,
        expected_partitions=union,
        overlap_partitions=overlap,
        expected_partition_count=len(union),
    )


def validate_latency_summary(latency, completed):
    require(isinstance(latency, dict), 'Missing latency distribution')
    for phase in ('visible', 'pay'):
        if phase not in latency or latency[phase] is None:
            require(completed == 0, f'Missing {phase} latency summary on completed orders')
            continue
        entry = latency[phase]
        require(isinstance(entry, dict) and type(entry.get('count')) is int and entry['count'] >= 0,
                f'Invalid {phase} latency count')
        if completed > 0:
            require(entry['count'] >= completed, f'Incomplete {phase} latency observations')
        if entry['count'] > 0:
            values = [entry.get(key) for key in ('p50', 'p95', 'p99')]
            require(all(is_finite_number(v) and v >= 0 for v in values)
                    and values[0] <= values[1] + 1e-6 and values[1] <= values[2] + 1e-6,
                    f'Invalid {phase} latency percentiles')


def validate_run_payload(payload, drafts, rate, seconds):
    require(rate in ALLOWED_RATES and seconds in ALLOWED_SECONDS and rate * seconds in ALLOWED_TOTALS,
            'Unsupported collision workload shape')
    require(isinstance(payload, dict) and isinstance(payload.get('rows'), list) and len(payload['rows']) == 2,
            'Collision run requires two activity rows')
    skew = payload.get('start_skew_ms')
    require(is_finite_number(skew) and skew >= 0, 'Invalid dual-activity start skew')
    clocks = []
    for row, draft in zip(payload['rows'], drafts):
        require(isinstance(row, dict)
                and row.get('activity') == draft['activity']
                and row.get('first') == draft['first']
                and (row.get('rate'), row.get('seconds'), row.get('planned'), row.get('mode'))
                == (rate, seconds, rate * seconds, 'plain')
                and isinstance(row.get('receipts'), list)
                and isinstance(row.get('calls'), dict)
                and isinstance(row.get('failures'), dict)
                and type(row.get('launched')) is int and 0 <= row['launched'] <= row['planned']
                and type(row.get('completed')) is int and 0 <= row['completed'] <= row['launched'],
                'Invalid activity row in collision run')
        clock = row.get('clock_ms')
        require(isinstance(clock, list) and len(clock) == 2
                and all(is_finite_number(v) and v > 0 for v in clock) and clock[1] > clock[0],
                'Invalid activity clock window')
        clocks.append(clock)
        validate_latency_summary(row.get('latency_ms'), row['completed'])
    overlap_ms = min(clocks[0][1], clocks[1][1]) - max(clocks[0][0], clocks[1][0])
    span_ms = max(clocks[0][1], clocks[1][1]) - min(clocks[0][0], clocks[1][0])
    require(overlap_ms > 0 and span_ms > 0, 'Activities did not overlap in execution time')
    return dict(
        start_skew_ms=round(float(skew), 3),
        overlap_ms=round(float(overlap_ms), 3),
        span_ms=round(float(span_ms), 3),
        overlap_ratio=round(float(overlap_ms / span_ms), 6),
    )


def parse_lag_sample(line, partitions=TOPIC_PARTITIONS):
    sample = json.loads(line)
    require(isinstance(sample, dict) and type(sample.get('available')) is bool
            and type(sample.get('ts_ms')) is int and sample['ts_ms'] > 0
            and type(sample.get('covered')) is bool
            and type(sample.get('total_lag')) is int,
            'Invalid lag probe payload')
    if not sample['available']:
        return dict(available=False, ts_ms=sample['ts_ms'], covered=False, total_lag=-1,
                    end=[], committed=[], lag=[])
    for field in ('end', 'committed', 'lag'):
        values = sample.get(field)
        require(isinstance(values, list) and len(values) == partitions
                and all(type(v) is int and v >= 0 for v in values),
                f'Invalid lag probe {field} vector')
    require(all(e - c == g for e, c, g in zip(sample['end'], sample['committed'], sample['lag']))
            and sum(sample['lag']) == sample['total_lag'],
            'Inconsistent lag probe partition offsets')
    return sample


def summarize_lag(samples, active_partitions, before_sample, after_sample, seconds=20, partitions=TOPIC_PARTITIONS):
    require(before_sample.get('available') and before_sample.get('covered') and before_sample.get('total_lag') == 0
            and after_sample.get('available') and after_sample.get('covered') and after_sample.get('total_lag') == 0,
            'Boundary lag samples must be covered and drained')
    produced = [after_sample['end'][p] - before_sample['end'][p] for p in range(partitions)]
    committed = [after_sample['committed'][p] - before_sample['committed'][p] for p in range(partitions)]
    require(min(produced) >= 0 and min(committed) >= 0 and produced == committed,
            'Unreconciled Kafka partition end or committed offsets')
    unavailable = sum(1 for s in samples if not s.get('available'))
    uncovered = sum(1 for s in samples if s.get('available') and not s.get('covered'))
    valid = [s for s in samples if s.get('available') and s.get('covered')]
    missed = unavailable + uncovered
    has_valid = len(valid) > 0
    has_span = len(valid) >= 2 and valid[-1]['ts_ms'] > valid[0]['ts_ms']
    span_s = ((valid[-1]['ts_ms'] - valid[0]['ts_ms']) / 1000.0) if has_span else None
    step = len(valid) // 4
    start_by = {}
    peak_by = {}
    end_by = {}
    growth_by = {}
    growth_rate_by = {}
    for p in range(partitions):
        key = str(p)
        if not has_valid:
            start_by[key] = None
            peak_by[key] = None
            end_by[key] = None
            growth_by[key] = None
            growth_rate_by[key] = None
            continue
        series = [s['lag'][p] for s in valid]
        start_by[key] = series[0]
        peak_by[key] = max(series)
        end_by[key] = series[-1]
        if len(valid) >= 4 and step > 0 and has_span:
            start_mean = sum(series[:step]) / step
            end_mean = sum(series[-step:]) / step
            growth_by[key] = round(end_mean - start_mean, 3)
            growth_rate_by[key] = round((end_mean - start_mean) / span_s, 3)
        elif has_span:
            growth_by[key] = round(float(series[-1] - series[0]), 3)
            growth_rate_by[key] = round((series[-1] - series[0]) / span_s, 3)
        else:
            growth_by[key] = None
            growth_rate_by[key] = None
    active_set = set(active_partitions)
    monotonic = None
    commit_stalled = None
    window_produced = None
    window_committed = None
    window_commit_ratio_by = None
    window_produced_total = None
    window_committed_total = None
    window_commit_ratio = None
    if len(valid) >= 2:
        monotonic = True
        commit_stalled = 0
        for prev, curr in zip(valid, valid[1:]):
            if any(curr['end'][p] < prev['end'][p] or curr['committed'][p] < prev['committed'][p]
                   for p in range(partitions)):
                monotonic = False
            if any(prev['lag'][p] > 0 and curr['committed'][p] == prev['committed'][p] for p in active_set):
                commit_stalled += 1
        w_prod = [valid[-1]['end'][p] - valid[0]['end'][p] for p in range(partitions)]
        w_comm = [valid[-1]['committed'][p] - valid[0]['committed'][p] for p in range(partitions)]
        window_produced = {str(p): w_prod[p] for p in range(partitions)}
        window_committed = {str(p): w_comm[p] for p in range(partitions)}
        window_commit_ratio_by = {
            str(p): (round(w_comm[p] / w_prod[p], 6) if w_prod[p] > 0 else None)
            for p in range(partitions)
        }
        window_produced_total = sum(w_prod)
        window_committed_total = sum(w_comm)
        window_commit_ratio = (
            round(window_committed_total / window_produced_total, 6)
            if window_produced_total > 0 else None
        )
    if has_valid:
        busiest = max(
            range(partitions),
            key=lambda p: (
                peak_by[str(p)],
                growth_rate_by[str(p)] if growth_rate_by[str(p)] is not None else float('-inf'),
                produced[p],
                -p,
            ),
        )
        active_peak = max((peak_by[str(p)] for p in range(partitions) if p in active_set), default=None)
        inactive_peak = max((peak_by[str(p)] for p in range(partitions) if p not in active_set), default=None)
        total_start = valid[0]['total_lag']
        total_end = valid[-1]['total_lag']
        total_peak = max(s['total_lag'] for s in valid)
    else:
        busiest = None
        active_peak = None
        inactive_peak = None
        total_start = None
        total_end = None
        total_peak = None
    min_required = 4 if seconds >= 16 else 1
    covered_all = has_valid and missed == 0
    complete = covered_all and len(valid) >= min_required and monotonic is not False and (seconds < 16 or has_span)
    return dict(
        sample_count=len(samples),
        valid_samples=len(valid),
        unavailable_samples=unavailable,
        uncovered_samples=uncovered,
        missed_samples=missed,
        covered_all=covered_all,
        complete=complete,
        sample_span_s=round(span_s, 3) if has_span else None,
        monotonic_offsets=monotonic,
        commit_stalled_samples=commit_stalled,
        total_lag_start=total_start,
        total_lag_end=total_end,
        total_lag_peak=total_peak,
        busiest_partition=busiest,
        busiest_partition_start_lag=start_by[str(busiest)] if busiest is not None else None,
        busiest_partition_peak_lag=peak_by[str(busiest)] if busiest is not None else None,
        busiest_partition_end_lag=end_by[str(busiest)] if busiest is not None else None,
        busiest_partition_growth=growth_by[str(busiest)] if busiest is not None else None,
        busiest_partition_growth_per_s=growth_rate_by[str(busiest)] if busiest is not None else None,
        active_partitions_lag_peak=active_peak,
        inactive_partitions_lag_peak=inactive_peak,
        start_lag_by_partition=start_by,
        peak_lag_by_partition=peak_by,
        end_lag_by_partition=end_by,
        lag_growth_by_partition=growth_by,
        lag_growth_per_s_by_partition=growth_rate_by,
        window_produced_by_partition=window_produced,
        window_committed_by_partition=window_committed,
        window_commit_ratio_by_partition=window_commit_ratio_by,
        window_produced_total=window_produced_total,
        window_committed_total=window_committed_total,
        window_commit_ratio=window_commit_ratio,
        before_end_by_partition={str(p): before_sample['end'][p] for p in range(partitions)},
        before_committed_by_partition={str(p): before_sample['committed'][p] for p in range(partitions)},
        after_end_by_partition={str(p): after_sample['end'][p] for p in range(partitions)},
        after_committed_by_partition={str(p): after_sample['committed'][p] for p in range(partitions)},
        produced_by_partition={str(p): produced[p] for p in range(partitions)},
        committed_by_partition={str(p): committed[p] for p in range(partitions)},
        residual_lag_by_partition={str(p): after_sample['lag'][p] for p in range(partitions)},
    )


def service_cpu_busy_pct(busy, servers):
    if not isinstance(busy, dict):
        return None
    cores = [busy.get('cpu' + number) for number in servers.split(',')]
    if not cores or any(not is_finite_number(v) or not 0 <= v <= 100 for v in cores):
        return None
    return round(sum(cores) / len(cores), 2)


def arm_stop_reasons(stage, servers):
    reasons = []
    for row in stage['rows']:
        if row['status'] != 'completed':
            reasons.append('incomplete_orders')
        if row.get('audit_passed') is not True:
            reasons.append('audit_failed')
        if row['launched'] != row['planned'] or row.get('late', 0) > 0 or row.get('dropped', 0) > 0:
            reasons.append('incomplete_launch')
        if row.get('failures'):
            reasons.append('client_failures')
        if row['seconds'] >= 16:
            window = row.get('window') or {}
            if window.get('eligible') is not True:
                reasons.extend(window.get('reasons') or ['ineligible_window'])
    if stage['sync']['start_skew_ms'] > MAX_START_SKEW_MS:
        reasons.append('start_skew_exceeded')
    lag = stage['lag']
    if lag['missed_samples'] > 0 or not lag['covered_all'] or lag.get('complete') is not True:
        reasons.append('lag_observation_incomplete')
    if lag.get('monotonic_offsets') is False:
        reasons.append('offset_regression')
    rejections = stage['rejections']
    if rejections['seckill_backlog_rejected'] > 0:
        reasons.append('seckill_backlog_rejected')
    if rejections['client_failure_total'] > 0:
        reasons.append('client_rejections')
    busy = service_cpu_busy_pct(stage.get('cpu_busy_pct'), servers)
    if busy is None:
        reasons.append('cpu_measurement_missing')
    elif busy >= CPU_SATURATION_PCT:
        reasons.append('cpu_saturated')
    return list(dict.fromkeys(reasons))


def max_phase_p99(rows, phase):
    values = []
    for row in rows:
        entry = (row.get('latency_ms') or {}).get(phase)
        if isinstance(entry, dict) and is_finite_number(entry.get('p99')):
            values.append(float(entry['p99']))
    return round(max(values), 3) if values else None


def arm_summary(stage):
    totals = stage['totals']
    lag = stage['lag']
    service_cores = stage['service_cores']
    return dict(
        arm=stage['arm'],
        clean=stage['clean'],
        stop_reasons=stage['stop_reasons'],
        bases=stage['geometry']['bases'],
        expected_partitions=stage['geometry']['expected_partitions'],
        observed_partitions=stage['partition_summary']['union_observed_partitions'],
        actual_partition_count=stage['partition_summary']['actual_partition_count'],
        planned=totals['planned'],
        launched=totals['launched'],
        orders_created=totals['orders_created'],
        completed=totals['completed'],
        verified_payments=totals['verified_payments'],
        combined_paid_tps=totals['combined_paid_tps'],
        combined_http_qps=totals['combined_http_qps'],
        max_visible_p99_ms=totals['max_visible_p99_ms'],
        max_pay_p99_ms=totals['max_pay_p99_ms'],
        start_skew_ms=stage['sync']['start_skew_ms'],
        overlap_ratio=stage['sync']['overlap_ratio'],
        busiest_partition=lag['busiest_partition'],
        busiest_partition_start_lag=lag.get('busiest_partition_start_lag'),
        busiest_partition_peak_lag=lag['busiest_partition_peak_lag'],
        busiest_partition_end_lag=lag.get('busiest_partition_end_lag'),
        busiest_partition_growth=lag['busiest_partition_growth'],
        busiest_partition_growth_per_s=lag['busiest_partition_growth_per_s'],
        total_lag_start=lag.get('total_lag_start'),
        total_lag_end=lag.get('total_lag_end'),
        total_lag_peak=lag['total_lag_peak'],
        window_commit_ratio=lag.get('window_commit_ratio'),
        lag_complete=lag.get('complete'),
        lag_missed_samples=lag.get('missed_samples'),
        produced_by_partition=lag.get('produced_by_partition'),
        committed_by_partition=lag.get('committed_by_partition'),
        client_failure_total=stage['rejections']['client_failure_total'],
        seckill_backlog_rejected=stage['rejections']['seckill_backlog_rejected'],
        service_cores=service_cores,
        service_cpu_busy_pct=stage['service_cpu_busy_pct'],
    )


def build_comparison(probe_stages):
    grouped = {}
    for stage in probe_stages:
        key = (stage['rate'], stage['seconds'])
        entry = grouped.setdefault(
            key,
            dict(
                rate=stage['rate'],
                seconds=stage['seconds'],
                total_per_activity=stage['rate'] * stage['seconds'],
                combined_planned=2 * stage['rate'] * stage['seconds'],
                order=[],
                arms={},
            ),
        )
        arm = stage['arm']
        require(arm in ARMS and arm not in entry['arms'], 'Duplicate or unknown collision arm')
        entry['order'].append(arm)
        entry['arms'][arm] = arm_summary(stage)
    result = []
    for entry in grouped.values():
        complete = set(entry['arms']) == set(ARMS)
        entry['complete_pair'] = complete
        entry['both_clean'] = complete and all(entry['arms'][a]['clean'] for a in ARMS)
        if complete:
            ov = entry['arms']['overlap']
            co = entry['arms']['complementary']
            delta = dict(
                actual_partition_count=co['actual_partition_count'] - ov['actual_partition_count'],
                client_failure_total=co['client_failure_total'] - ov['client_failure_total'],
                seckill_backlog_rejected=co['seckill_backlog_rejected'] - ov['seckill_backlog_rejected'],
            )
            for key in ('busiest_partition_peak_lag', 'busiest_partition_growth_per_s',
                        'combined_paid_tps', 'max_visible_p99_ms', 'max_pay_p99_ms'):
                if is_finite_number(co.get(key)) and is_finite_number(ov.get(key)):
                    diff = co[key] - ov[key]
                    delta[key] = diff if key == 'busiest_partition_peak_lag' else round(diff, 3)
                else:
                    delta[key] = None
            if is_finite_number(co['service_cores'].get('total')) and is_finite_number(ov['service_cores'].get('total')):
                delta['service_cores_total'] = round(
                    co['service_cores']['total'] - ov['service_cores']['total'], 3)
            else:
                delta['service_cores_total'] = None
            entry['complementary_minus_overlap'] = delta
        result.append(entry)
    return result


def build_boundary(comparison, tiers=TIERS):
    per_arm = {}
    for arm in ARMS:
        clean_rates = [t['rate'] for t in comparison if arm in t['arms'] and t['arms'][arm]['clean']]
        overloaded = [t for t in comparison if arm in t['arms'] and not t['arms'][arm]['clean']]
        first_over = overloaded[0] if overloaded else None
        per_arm[arm] = dict(
            highest_clean_rate=max(clean_rates, default=0),
            first_overloaded_rate=first_over['rate'] if first_over else None,
            stop_reasons=first_over['arms'][arm]['stop_reasons'] if first_over else [],
        )
    highest_paired_clean = max((t['rate'] for t in comparison if t['both_clean']), default=0)
    attempted_rates = [t['rate'] for t in comparison]
    skipped_rates = [rate for rate, _, _ in tiers if rate not in attempted_rates]
    return dict(
        highest_paired_clean_rate=highest_paired_clean,
        attempted_rates=attempted_rates,
        skipped_rates=skipped_rates,
        tier_40_reached=40 in attempted_rates,
        arms=per_arm,
    )


def sign_jwt(secret, user_id, role='USER'):
    def encode(obj):
        raw = json.dumps(obj, separators=(',', ':')).encode('utf8')
        return base64.urlsafe_b64encode(raw).decode('ascii').rstrip('=')
    iat = int(time.time())
    header = encode(dict(alg='HS512'))
    body = encode(dict(sub=str(user_id), userId=user_id, role=role, iat=iat, exp=iat + 900, jti=f'load-{user_id}'))
    data = f'{header}.{body}'
    sig = base64.urlsafe_b64encode(hmac.new(secret.encode('utf8'), data.encode('utf8'), hashlib.sha512).digest())
    return data + '.' + sig.decode('ascii').rstrip('=')


def local_post_json(port, path, token, idempotency_key=None, body=None):
    headers = {'Authorization': 'Bearer ' + token}
    if idempotency_key is not None:
        headers['Idempotency-Key'] = idempotency_key
    encoded = None
    if body is not None:
        encoded = json.dumps(body).encode('utf8')
        headers['Content-Type'] = 'application/json'
    req = urllib.request.Request(f'http://127.0.0.1:{port}{path}', data=encoded, headers=headers, method='POST')
    with urllib.request.urlopen(req, timeout=5) as resp:
        require(resp.status in (200, 202), f'Unexpected replay HTTP status {resp.status}')
        payload = json.loads(resp.read().decode('utf8'))
    require(isinstance(payload, dict) and payload.get('code') == 0, 'Replay response returned error code')
    return payload.get('data')


def publish_collision_summary(data):
    comparison = data.get('comparison') or []
    lines = [
        '### Activity collision comparison (4 lanes / 8 partitions)',
        '',
        '| Tier | Arm | Clean | Partitions | Busiest P | Peak Lag | Lag Growth/s | Paid/Planned | Paid TPS | Visible P99 ms | Pay P99 ms | Failures | Service Cores (or/sk) |',
        '| --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |',
    ]
    for tier in comparison:
        for arm in tier['order']:
            item = tier['arms'][arm]
            sc = item['service_cores']
            cell = lambda value: 'n/a' if value is None else str(value)
            cores_cell = f"{cell(sc.get('order'))}/{cell(sc.get('seckill'))}"
            lines.append(
                f"| 2x{tier['rate']}/s x {tier['seconds']}s | {arm} | {item['clean']} | "
                f"{item['actual_partition_count']} | {cell(item['busiest_partition'])} | "
                f"{cell(item['busiest_partition_peak_lag'])} | {cell(item['busiest_partition_growth_per_s'])} | "
                f"{item['verified_payments']}/{item['planned']} | {cell(item['combined_paid_tps'])} | "
                f"{cell(item['max_visible_p99_ms'])} | {cell(item['max_pay_p99_ms'])} | "
                f"{item['client_failure_total']} | {cores_cell} |"
            )
    boundary = data.get('boundary')
    if boundary:
        lines += [
            '',
            f"Highest paired clean rate: {boundary['highest_paired_clean_rate']}/s per activity. "
            f"Attempted tiers: {boundary['attempted_rates']}. Skipped tiers: {boundary['skipped_rates']}.",
        ]
    if os.getenv('GITHUB_STEP_SUMMARY'):
        with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a', encoding='utf8') as output:
            output.write('\n'.join(lines) + '\n')


class CollisionRunner(orders.Orders):
    redis_issuance = True

    def __init__(self, stack):
        require_mode()
        super().__init__(stack, 'plain', lanes=LANES, mode='smoke')
        self.measure_stages = True
        self.data.update(
            experiment=SUITE,
            workload=SUITE,
            scope='plain-collision',
            transport='direct',
            gateway=False,
            lanes=LANES,
            topic_partitions=TOPIC_PARTITIONS,
            guarded_capture_percent=100,
            await_posting=True,
            merge_merchant_poll=True,
            pair_stages=[],
            pools=[],
        )
        self.next_first = FIRST_START
        self.unselected_drafts = []
        self.published_rows = []
        self.partial_activities = set()
        self.lag_probe = None

    def allocate_firsts(self, count):
        require(type(count) is int and count > 0, 'Draft batch count must be positive')
        firsts = [self.next_first + i * FIRST_STRIDE for i in range(count)]
        require(all(valid_first(f) for f in firsts), 'Collision buyer namespace exhausted')
        self.next_first += count * FIRST_STRIDE
        return firsts

    def collision_env(self):
        return self.driver_environment() | dict(
            CHECKOUT_SCALE='true',
            CHECKOUT_ROUTE='direct',
            MODE='component-orders',
            SUITE=SUITE,
            CHECKOUT_SECOND_STACK='false',
            RUNNER_ENVIRONMENT='github-hosted',
            RUNNER_OS='Linux',
            GITHUB_EVENT_NAME='workflow_dispatch',
            GITHUB_ACTIONS='true',
        )

    def collision_command(self, step, payload, timeout=90):
        cmd = ['taskset', '-c', self.client, 'node', DRIVER, step]
        return json.loads(lab.execute(cmd, self.collision_env(), json.dumps(payload), timeout=timeout))

    def start_lag_probe(self):
        order_jar = lab.ROOT / 'mall-order-service' / 'target' / 'mall-order-service-1.0.0-SNAPSHOT.jar'
        require(order_jar.is_file(), 'Missing order service jar for lag probe')
        directory = self.directory / 'lag-probe'
        directory.mkdir()
        with zipfile.ZipFile(order_jar) as archive:
            for name in archive.namelist():
                if re.fullmatch(r'BOOT-INF/lib/[^/]+\.jar', name):
                    with archive.open(name) as source, (directory / name.split('/')[-1]).open('xb') as dest:
                        shutil.copyfileobj(source, dest)
        cp = f'{directory}:{directory}/*'
        lab.execute(['javac', '-proc:none', '-cp', cp, '-d', str(directory), str(lab.ROOT / LAG_PROBE_SOURCE)])
        bootstrap = ','.join(f'127.0.0.1:{port}' for port in lab.BROKER_PORTS)
        probe = subprocess.Popen(
            ['taskset', '-c', self.client, 'java', '-Xmx64m', '-XX:ActiveProcessorCount=1',
             '-XX:TieredStopAtLevel=1', '-cp', cp, 'CollisionLagProbe',
             bootstrap, lab.TOPIC, lab.GROUP, str(TOPIC_PARTITIONS)],
            cwd=directory,
            stdout=subprocess.PIPE,
            stdin=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self.stack.callback(probe.stdout.close)
        self.stack.callback(probe.stdin.close)
        self.stack.callback(lab.stop_app, probe)
        require(cloud_paths.read_line(probe, 20) == 'ready', 'Collision lag probe did not start')
        self.pids['lag_probe'] = probe.pid
        return probe

    def read_lag(self):
        require(self.lag_probe is not None and self.lag_probe.poll() is None, 'Lag probe is not running')
        self.lag_probe.stdin.write('read\n')
        self.lag_probe.stdin.flush()
        return parse_lag_sample(cloud_paths.read_line(self.lag_probe, 5))

    def drain_lag(self, label, timeout=45):
        deadline = time.monotonic() + timeout
        consecutive = 0
        last = None
        while time.monotonic() < deadline:
            self.check_apps()
            sample = self.read_lag()
            if sample['available'] and sample['covered'] and sample['total_lag'] == 0 and self.ready():
                consecutive += 1
                last = sample
                if consecutive >= 2:
                    return last
            else:
                consecutive = 0
            time.sleep(0.5)
        raise RuntimeError(f'Kafka lag did not drain for {label}')

    def seckill_rejections(self):
        payload = lab.fetch(self.ports['seckill'], 'prometheus')
        reading = lab.value(payload, 'mall_seckill_admission_backlog_rejected_total')
        require(reading is not None and reading >= 0 and reading.is_integer(),
                'Missing seckill backlog rejection counter')
        return int(reading)

    def create_draft_batch(self, count, total, seconds):
        require(total in ALLOWED_TOTALS and seconds in ALLOWED_SECONDS, 'Invalid draft stock or duration')
        firsts = self.allocate_firsts(count)
        raw = self.collision_command(
            'drafts',
            dict(first=firsts[0], count=count, total=total, seconds=seconds),
            timeout=max(60, count * 4),
        )
        return parse_drafts(raw, firsts)

    def build_tier_pool(self, rate, seconds):
        total = rate * seconds
        pool = []
        while len(pool) < MAX_DRAFTS_PER_TIER:
            batch = INITIAL_POOL_BATCH if not pool else min(FOLLOWUP_POOL_BATCH, MAX_DRAFTS_PER_TIER - len(pool))
            pool.extend(self.create_draft_batch(batch, total, seconds))
            selected = select_pair_quad(pool)
            if selected is not None:
                chosen = {d['activity'] for arm in ARMS for d in selected[arm]}
                for draft in pool:
                    if draft['activity'] not in chosen:
                        self.unselected_drafts.append(dict(activity=draft['activity'], first=draft['first'], total=total))
                histogram = collections.Counter(d['base_partition'] for d in pool)
                self.data['pools'].append(dict(
                    rate=rate,
                    seconds=seconds,
                    total=total,
                    created=len(pool),
                    selected=len(chosen),
                    base_histogram={str(p): histogram.get(p, 0) for p in range(TOPIC_PARTITIONS)},
                ))
                self.save()
                return selected
        raise RuntimeError(f'Could not select overlap and complementary pairs within {MAX_DRAFTS_PER_TIER} drafts')

    def verify_partial_row(self, row, released=False):
        act, first, planned = row['activity'], row['first'], row['planned']
        charged = """o.status=1 AND o.stock_restored=0 AND r.state='CREATED' AND s.quantity=1
            AND c.captured_amount=1 AND c.refunded_at IS NULL AND c.next_attempt IS NULL
            AND l.state='PAID' AND l.captured_amount=1 AND l.refunded_at IS NULL AND l.refunded_amount=0
            AND l.reason='SETTLED' AND l.paid_at=c.captured_at AND o.pay_time=c.captured_at"""
        unpaid = ("o.status=2 AND o.stock_restored=1 AND r.state='RELEASED' AND s.quantity=0" if released else
                  "o.status=0 AND o.stock_restored=0 AND r.state='CREATED' AND s.quantity=1")
        unpaid += ' AND o.pay_time IS NULL AND c.order_id IS NULL AND l.order_id IS NULL'
        facts = self.sql(f"""
            SELECT o.user_id,o.order_id,r.kafka_partition,r.kafka_offset,
                   CONCAT(r.admission_epoch,':',r.allocation_slot,':',r.allocation_version),o.status
            FROM mall_order.seckill_order o
            JOIN mall_order.seckill_kafka_durable_record r ON r.order_id=o.order_id AND r.user_id=o.user_id
            JOIN mall_seckill.seckill_sold_contribution s ON s.activity_id=o.activity_id AND s.order_id=o.order_id
            LEFT JOIN mall_order.local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id
            LEFT JOIN mall_order.order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id
            WHERE o.activity_id={act} AND r.activity_id=o.activity_id
              AND r.request_key=CONCAT('plain-',o.activity_id,'-',o.user_id)
              AND o.stock_bucket=-3 AND o.event_flags=0
              AND o.coupon_id IS NULL AND o.pay_amount=1 AND o.total_amount=1 AND o.discount_amount=0
              AND (({charged}) OR ({unpaid}))
        """)
        values = [tuple(v.split('\t')) for v in facts.splitlines() if v.strip()]
        statuses = {'1', '2' if released else '0'}
        if any(len(v) != 6 or v[-1] not in statuses for v in values):
            return False
        actual_rows = [v[:-1] for v in values]
        actual_set = set(actual_rows)
        client_rows = {tuple(map(str, rec)) for rec in self.receipts[act]}
        actual_orders = len(actual_rows)
        if not (len(client_rows) == len(self.receipts[act]) <= actual_orders <= row['launched']
                and len(actual_set) == actual_orders
                and client_rows <= actual_set
                and all(first <= int(v[0]) < first + row['launched'] for v in actual_rows)
                and len({v[0] for v in actual_rows}) == actual_orders
                and len({v[1] for v in actual_rows}) == actual_orders
                and len({v[2:4] for v in actual_rows}) == actual_orders
                and len({v[4] for v in actual_rows}) == actual_orders):
            return False
        captured = {int(v[0]) for v in values if v[-1] == '1'}
        paid_total = len(captured)
        if not (row['completed'] <= paid_total <= actual_orders):
            return False
        if act in self.bounds:
            confirmed, attempted = self.bounds[act]
            if not confirmed <= captured <= attempted:
                return False
        cohort = f'user_id BETWEEN {first} AND {first + planned - 1}'
        totals = self.sql(f"""
            SELECT total_stock, sold_count,
            (SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id={act}),
            (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_record WHERE activity_id={act}),
            (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_quarantine),
            (SELECT COUNT(*) FROM mall_order.local_channel_charge WHERE {cohort}),
            (SELECT COUNT(*) FROM mall_order.order_payment_ledger WHERE {cohort}),
            (SELECT COUNT(*) FROM mall_coupon.coupon_settlement WHERE {cohort})
            FROM mall_seckill.seckill_activity WHERE id={act}
        """)
        counts = list(map(int, totals.split()))
        expected_sold = paid_total if released else actual_orders
        if counts != [planned, expected_sold, actual_orders, actual_orders, 0, paid_total, paid_total, 0]:
            return False
        row['counts'] = counts
        row['actual_orders'] = actual_orders
        row['verified_payments'] = paid_total
        row['unreconciled_failures'] = row['launched'] - actual_orders
        self.bounds[act] = (captured, captured)
        return True

    def verify_row(self, row, released=False):
        if row['activity'] in self.partial_activities:
            return self.verify_partial_row(row, released=released)
        return self.verify(row, True, released=released)

    def verify_activity_partitions(self, row, complete):
        act = row['activity']
        expected_orders = row.get('actual_orders', row['launched'])
        raw = self.sql(f"""
            SELECT user_id, kafka_partition, kafka_offset, allocation_slot, stock_bucket
            FROM mall_order.seckill_kafka_durable_record
            WHERE activity_id={act}
            ORDER BY user_id
        """)
        records = [tuple(map(int, line.split())) for line in raw.splitlines() if line.strip()]
        require(len(records) == expected_orders, 'Durable record count disagrees with verified orders')
        key_check = self.sql(f"""
            SELECT COUNT(*), COUNT(DISTINCT request_key),
                   COALESCE(SUM(request_key <> CONCAT('plain-', activity_id, '-', user_id)), 0)
            FROM mall_order.seckill_kafka_durable_record
            WHERE activity_id={act}
        """)
        total_keys, distinct_keys, bad_keys = map(int, key_check.split())
        require(total_keys == distinct_keys == expected_orders and bad_keys == 0,
                'Duplicate or malformed original request keys')
        evidence = wallet_checkout.verify_partition_records(
            records, act, row['first'], row['planned'], LANES,
            complete=complete, topic_partitions=TOPIC_PARTITIONS,
        )
        prefix = f'seckill:{{{act}}}:'
        cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw']
        owners = int(lab.execute([*cli, 'HLEN', prefix + 'kd:owners']))
        buckets = lab.execute([*cli, 'MGET', *[prefix + 'stock:' + str(i) for i in range(16)]]).splitlines()
        require(owners == expected_orders and len(buckets) == 16
                and all(b.isdigit() for b in buckets)
                and sum(map(int, buckets)) == row['planned'] - expected_orders,
                'Redis reservation owners or stock buckets diverged')
        evidence['redis_owners'] = owners
        evidence['redis_remaining'] = sum(map(int, buckets))
        row['partition_evidence'] = evidence
        return evidence

    def verify_canary_replay(self, stage):
        before = self.read_lag()
        for row in stage['rows']:
            act = row['activity']
            receipt = self.receipts[act][0]
            user = int(receipt[0])
            token = sign_jwt(self.jwt, user)
            key = f'plain-{act}-{user}'
            buy_replay = local_post_json(
                self.ports['seckill'], f'/api/seckill/{act}/buy?receiptVersion=2', token, idempotency_key=key)
            require(
                isinstance(buy_replay, dict)
                and buy_replay.get('orderId') == receipt[1]
                and buy_replay.get('partition') == int(receipt[2])
                and str(buy_replay.get('offset')) == str(receipt[3])
                and buy_replay.get('allocationToken') == receipt[4]
                and buy_replay.get('state') == 'KAFKA_DURABLE_ACCEPTED'
                and buy_replay.get('protocolVersion') == 'redis-kafka-durable-v1',
                'Original-key buy replay diverged from original durable receipt',
            )
            pay_replay = local_post_json(
                self.ports['order'], f'/api/orders/{receipt[1]}/pay-confirmed?receiptVersion=2', token,
                body=dict(expectedPayAmount='1.00', expectedCouponId='NONE'),
            )
            require(
                isinstance(pay_replay, dict)
                and pay_replay.get('orderId') == receipt[1]
                and pay_replay.get('paymentStatus') == 'CAPTURED'
                and pay_replay.get('merchantStatus') in ('PAID', 'PENDING'),
                'Original payment replay diverged',
            )
            require(self.verify_row(row), 'Canary replay mutated accounting records')
        after = self.read_lag()
        require(after['available'] and after['end'] == before['end'] and after['total_lag'] == 0,
                'Canary replay produced unexpected Kafka records')
        stage['replay_checked'] = True
        self.save()

    def execute_pair_driver(self, drafts, rate, seconds):
        payload = dict(drafts=[dict(activity=d['activity'], first=d['first']) for d in drafts],
                       rate=rate, seconds=seconds)
        cmd = ['taskset', '-c', self.client, 'node', DRIVER, 'run']
        env = self.collision_env()
        samples = []
        started = time.monotonic()
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as data:
            data.write(json.dumps(payload).encode('utf8'))
            data.seek(0)
            with subprocess.Popen(cmd, cwd=lab.ROOT, env=env, stdin=data, stdout=out,
                                  stderr=subprocess.PIPE, text=True) as proc:
                try:
                    while proc.poll() is None:
                        self.check_apps()
                        require(time.monotonic() - started < seconds + 120, 'Collision driver deadline exceeded')
                        samples.append(self.read_lag())
                        time.sleep(LAG_SAMPLE_INTERVAL_S)
                    samples.append(self.read_lag())
                    if proc.returncode:
                        hint = proc.stderr.read().strip()
                        reason = hint if re.fullmatch('[a-z0-9_]{1,68}', hint) else 'exited'
                        raise RuntimeError(f'Collision driver failed ({reason})')
                finally:
                    lab.stop_app(proc)
            out.seek(0)
            result = json.load(out)
        return result, samples

    def run_pair(self, kind, arm, drafts, rate, seconds):
        self.phase(f'{kind} {arm} 2x{rate}/s over {seconds}s')
        geometry = pair_geometry(arm, drafts)
        before_lag = self.drain_lag(f'pre-{kind}-{arm}-{rate}')
        pub = self.collision_command(
            'publish',
            dict(drafts=[dict(activity=d['activity'], first=d['first']) for d in drafts]),
            timeout=45,
        )
        require(isinstance(pub, dict) and pub.get('published') is True, 'Selected activity pair did not publish')
        initial_order = self.order_counters(self.ports['order'])
        initial_rejected = self.seckill_rejections()
        before_timers = self.read_timers()
        sql_before = profile.statement_snapshot(self.sql)
        cores_before = profile.cpu_snapshot(self.pids)
        sched_before = {name: profile.scheduler(proc.pid) for name, proc in self.apps.items()}
        cpu_before = lab.cpu_ticks()
        result, lag_samples = self.execute_pair_driver(drafts, rate, seconds)
        cpu_after = lab.cpu_ticks()
        cores_after = profile.cpu_snapshot(self.pids)
        sched_after = {name: profile.scheduler(proc.pid) for name, proc in self.apps.items()}
        after_timers = self.read_timers()
        sql_after = profile.statement_snapshot(self.sql)
        after_rejected = self.seckill_rejections()
        sync = validate_run_payload(result, drafts, rate, seconds)
        rows = result['rows']
        for row in rows:
            act = row['activity']
            self.receipts[act] = row.pop('receipts')
            unconfirmed = row.pop('unconfirmed', None)
            row['audit_passed'] = False
            recovered = row.get('recovered', 0)
            if len(self.receipts[act]) == row['launched']:
                if unconfirmed is not None:
                    self.bounds[act] = orders.payment_bounds(row, unconfirmed)
                else:
                    require(row['completed'] + recovered == row['launched'] and not row['failures'],
                            'Incomplete orders without timeout evidence')
            else:
                require(kind == 'probe' and bool(row['failures']),
                        'Missing receipts outside an overloaded probe')
                self.partial_activities.add(act)
                if unconfirmed is not None:
                    missing = unconfirmed.get('missing')
                    lost = unconfirmed.get('lostCaptures')
                    cohort = set(range(row['first'], row['first'] + row['launched']))
                    require(isinstance(missing, list) and isinstance(lost, list)
                            and len(missing) + len(lost) == len(set(missing + lost))
                            and set(missing + lost) <= cohort,
                            'Contradictory unconfirmed payment bounds on overloaded probe')
        lab.until(lambda: all(self.verify_row(row) for row in rows), 45, 'Order or payment records differ')
        part_evidences = []
        for row in rows:
            complete = (row['activity'] not in self.partial_activities and row['launched'] == row['planned'])
            part_evidences.append(self.verify_activity_partitions(row, complete=complete))
        coords_a = {(str(r[2]), str(r[3])) for r in self.receipts[rows[0]['activity']]}
        coords_b = {(str(r[2]), str(r[3])) for r in self.receipts[rows[1]['activity']]}
        require(coords_a.isdisjoint(coords_b), 'Cross-activity Kafka partition offset collision')
        after_lag = self.drain_lag(f'post-{kind}-{arm}-{rate}')
        lag_summary = summarize_lag(lag_samples, geometry['expected_partitions'], before_lag, after_lag, seconds=seconds)
        combined_counts = {
            str(p): sum(int(ev['counts_by_partition'].get(str(p), 0)) for ev in part_evidences)
            for p in range(TOPIC_PARTITIONS)
        }
        expected_set = set(geometry['expected_partitions'])
        for p in range(TOPIC_PARTITIONS):
            key = str(p)
            produced = lag_summary['produced_by_partition'][key]
            require(produced >= combined_counts[key], f'Kafka produced fewer records than audited on partition {p}')
            if p not in expected_set:
                require(produced == 0 and combined_counts[key] == 0,
                        f'Unexpected Kafka traffic on unallocated partition {p}')
        union_observed = sorted({p for ev in part_evidences for p in ev['observed_partitions']})
        if all(row['activity'] not in self.partial_activities and row['launched'] == row['planned'] for row in rows):
            if kind == 'probe':
                require(union_observed == geometry['expected_partitions'],
                        'Observed active partitions did not match expected collision geometry')
        verified_total = sum(row.get('verified_payments', row['launched']) for row in rows)
        lab.until(lambda: self.order_counters(self.ports['order'])['posted'] - initial_order['posted'] >= verified_total,
                  8, 'Missing merchant posting observations')
        end_order = self.order_counters(self.ports['order'])
        delta = {k: end_order[k] - initial_order[k] for k in initial_order}
        require(delta['posted'] == verified_total
                and not any(delta[k] for k in ('invalid', 'quarantined', 'failed', 'split')),
                'Merchant posting anomalies across dual activities')
        for row in rows:
            totals = row['per_second']['totals']
            require(sum(row['calls'].values()) == totals['total_calls']
                    and totals['total_paid'] == row['completed']
                    and totals['final_inflight'] == 0,
                    'Request or completion counts differ from timeline')
            row['audit_passed'] = True
            row['status'] = ('completed'
                             if row['completed'] == row['planned'] and row['activity'] not in self.partial_activities
                             else 'incomplete')
            steady = json.loads(lab.execute(['node', 'perf/chain/cloud-component.cjs', 'evaluate'],
                                            data=json.dumps(row)))
            row['window'] = dict(
                eligible=steady['eligible'],
                reasons=steady['reasons'],
                http_qps=steady['http_qps'],
                completion_tps=steady['paid_tps'],
                net_backlog=steady['net_backlog'],
                effective_inflight=steady['effective_inflight'],
            )
            require(not steady['eligible'] or row['window']['effective_inflight'] is not None,
                    'Missing effective inflight on eligible window')
        cores = profile.core_delta(cores_before, cores_after)
        service_cores = {k: cores[k] for k in ('order', 'seckill') if k in cores}
        if 'order' in service_cores and 'seckill' in service_cores:
            service_cores['total'] = round(service_cores['order'] + service_cores['seckill'], 3)
        busy = lab.busy_pct(cpu_before, cpu_after)
        paid_tps_values = [row['window']['completion_tps'] for row in rows if is_finite_number(row['window']['completion_tps'])]
        http_qps_values = [row['window']['http_qps'] for row in rows if is_finite_number(row['window']['http_qps'])]
        stage = dict(
            kind=kind,
            arm=arm,
            rate=rate,
            seconds=seconds,
            geometry=geometry,
            sync=sync,
            rows=rows,
            partition_summary=dict(
                expected_partitions=geometry['expected_partitions'],
                union_observed_partitions=union_observed,
                actual_partition_count=len(union_observed),
                combined_counts_by_partition=combined_counts,
            ),
            lag=lag_summary,
            totals=dict(
                planned=sum(row['planned'] for row in rows),
                launched=sum(row['launched'] for row in rows),
                orders_created=sum(row.get('actual_orders', row['launched']) for row in rows),
                completed=sum(row['completed'] for row in rows),
                verified_payments=verified_total,
                combined_paid_tps=round(sum(paid_tps_values), 3) if len(paid_tps_values) == 2 else None,
                combined_http_qps=round(sum(http_qps_values), 3) if len(http_qps_values) == 2 else None,
                max_visible_p99_ms=max_phase_p99(rows, 'visible'),
                max_pay_p99_ms=max_phase_p99(rows, 'pay'),
            ),
            rejections=dict(
                client_failures_by_activity={row['activity']: dict(row['failures']) for row in rows},
                client_failure_total=sum(sum(row['failures'].values()) for row in rows),
                seckill_backlog_rejected=after_rejected - initial_rejected,
            ),
            cores=cores,
            service_cores=service_cores,
            cpu_busy_pct=busy,
            service_cpu_busy_pct=service_cpu_busy_pct(busy, self.servers),
            scheduler={name: profile.schedule_delta(sched_before[name], sched_after[name]) for name in self.apps},
            transaction_phases=orders.transaction_phases(before_timers, after_timers),
            statements=profile.statement_delta(sql_before, sql_after),
            delta=delta,
        )
        stop = arm_stop_reasons(stage, self.servers) if kind == 'probe' else []
        stage['stop_reasons'] = stop
        stage['clean'] = not stop
        self.data['pair_stages'].append(stage)
        self.published_rows.extend(rows)
        self.save()
        if kind == 'single':
            self.verify_canary_replay(stage)
        return stage

    def closing_row(self, row, released=False):
        if row['activity'] not in self.partial_activities:
            return self.closing(row, released=released)
        act, first = row['activity'], row['first']
        require(DECIMAL_ID.fullmatch(str(act)) and valid_first(first), 'Unexpected closure identity')
        facts = self.sql(f"""
            SELECT a.status,a.sold_count,i.total_stock,i.available,q.quantity,q.closed
            FROM mall_seckill.seckill_activity a JOIN mall_seckill.sku_activity_allocation q ON q.activity_id=a.id
            JOIN mall_seckill.sku_inventory i ON i.product_code='BENCH-{first}'
            WHERE a.id={act} AND BINARY a.product_code='BENCH-{first}'
                AND BINARY q.product_code='BENCH-{first}' AND BINARY i.product_code='BENCH-{first}'
        """)
        row['closing_inventory'] = list(map(int, facts.split()))
        n = row['planned']
        sold = row['verified_payments'] if released else row['actual_orders']
        return row['closing_inventory'] == [2, sold, n, n - sold, n, 1]

    def observe_expiry_row(self, row):
        orders_created = row.get('actual_orders', row['launched'])
        verified = row.get('verified_payments', orders_created)
        unpaid = orders_created - verified
        if unpaid == 0:
            return
        remaining = cloud_expiry.order_deadline(self, row['activity'])
        row['unpaid_recovery'] = dict(remaining_seconds=remaining, cancelled=unpaid, complete=False)
        self.phase('observe unpaid releases after closure')
        time.sleep(remaining)
        lab.until(
            lambda: self.closing_row(row, True) and self.verify_row(row, released=True),
            150,
            'Unpaid order, stock release or payment evidence differs after expiry',
        )
        row['unpaid_recovery']['complete'] = True
        self.save()

    def verify_unselected_drafts(self):
        if not self.unselected_drafts:
            self.data['unselected_drafts_verified'] = 0
            return
        ids = [d['activity'] for d in self.unselected_drafts]
        require(all(DECIMAL_ID.fullmatch(act) for act in ids), 'Invalid unselected draft identifier')
        id_list = ','.join(ids)
        raw = self.sql(f"""
            SELECT COUNT(*),
                   COALESCE(SUM(status NOT IN (0, 2) OR sold_count <> 0), 0),
                   (SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id IN ({id_list})),
                   (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_record WHERE activity_id IN ({id_list}))
            FROM mall_seckill.seckill_activity WHERE id IN ({id_list})
        """)
        total, bad, order_rows, durable_rows = map(int, raw.split())
        require(total == len(ids) and bad == 0 and order_rows == 0 and durable_rows == 0,
                'Unselected draft activity received unexpected opens or orders')
        self.data['unselected_drafts_verified'] = total

    def reconcile_closures(self):
        self.phase('reconcile closed inventory')
        ids = [row['activity'] for row in self.published_rows]
        require(ids and all(DECIMAL_ID.fullmatch(act) for act in ids), 'Missing published activities')
        remaining = int(self.sql(f"""
            SELECT COALESCE(MAX(TIMESTAMPDIFF(SECOND, NOW(), end_time)), 0)
            FROM mall_seckill.seckill_activity WHERE id IN ({','.join(ids)})
        """).strip())
        require(remaining <= 900, 'Unexpected activity closure deadline')
        deadline = time.monotonic() + max(155, max(0, remaining) + 90)
        pending = list(self.published_rows)
        while pending:
            self.check_apps()
            still_open = []
            for row in pending:
                if self.closing_row(row):
                    require(self.verify_row(row), 'Payment record changed at closure')
                    row['closed'] = True
                else:
                    still_open.append(row)
            self.save()
            if not still_open:
                break
            require(time.monotonic() < deadline, 'Published activity did not return exact inventory at closure')
            pending = still_open
            time.sleep(3)
        for row in self.published_rows:
            self.observe_expiry_row(row)
        self.verify_unselected_drafts()
        self.save()

    def run(self):
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        self.launch()
        for k in ('coupon', 'gateway'):
            lab.check_loopback(lab.PORTS[k])
        seckill_prom = lab.fetch(self.ports['seckill'], 'prometheus')
        order_prom = lab.fetch(self.ports['order'], 'prometheus')
        limits = cloud_paths.local_rule(seckill_prom, 'mall_seckill_local', 'qps')
        require(limits == dict(concurrency=cloud_claims.UNREACHABLE_LIMIT, qps=0), 'Reachable Sentinel rule')
        matched, gauges = wallet_checkout.partition_gauges(order_prom, seckill_prom, LANES)
        require(matched, 'Activity or topic partition gauges do not match 4/8 layout')
        order_assigned = lab.order_assignment(order_prom)
        require(order_assigned == [1] * TOPIC_PARTITIONS, 'Unexpected order consumer partition assignment')
        sales_assigned = lab.assignments(seckill_prom, 'seckill-sold-counter-group')
        require(sum(sales_assigned) >= TOPIC_PARTITIONS, 'Missing sales consumer partition assignment')
        self.data.update(
            observed_limits=limits,
            partition_gauges=gauges,
            order_assignment=order_assigned,
            assignments=sales_assigned,
        )
        self.lag_probe = self.start_lag_probe()
        initial_offsets = self.drain_lag('initial')
        self.data['initial_offsets'] = initial_offsets
        self.save()
        single_drafts = self.create_draft_batch(2, 1, 1)
        single = self.run_pair('single', 'canary', single_drafts, 1, 1)
        require(single['totals']['completed'] == 2 and single.get('replay_checked') is True,
                'Canary dual-activity pair did not complete cleanly')
        warmup_drafts = self.create_draft_batch(2, WARMUP_PAIR[0] * WARMUP_PAIR[1], WARMUP_PAIR[1])
        warmup = self.run_pair('warmup', 'warmup', warmup_drafts, WARMUP_PAIR[0], WARMUP_PAIR[1])
        require(warmup['totals']['completed'] == 2 * WARMUP_PAIR[0] * WARMUP_PAIR[1],
                'Warmup dual-activity pair did not complete cleanly')
        for rate, seconds, order in TIERS:
            selected = self.build_tier_pool(rate, seconds)
            tier_arms = []
            for arm in order:
                tier_arms.append(self.run_pair('probe', arm, selected[arm], rate, seconds))
            if not all(stage['clean'] for stage in tier_arms):
                self.data['stop_tier'] = rate
                self.data['stop_reasons'] = {stage['arm']: stage['stop_reasons']
                                             for stage in tier_arms if stage['stop_reasons']}
                break
        self.reconcile_closures()
        final_offsets = self.drain_lag('final')
        total_produced = sum(final_offsets['end'][p] - initial_offsets['end'][p] for p in range(TOPIC_PARTITIONS))
        total_orders = sum(row.get('actual_orders', row['launched']) for row in self.published_rows)
        require(total_produced >= total_orders and final_offsets['total_lag'] == 0,
                'Final Kafka offset accounting disagrees with reconciled orders')
        self.data['final_offsets'] = final_offsets
        probe_stages = [s for s in self.data['pair_stages'] if s['kind'] == 'probe']
        comparison = build_comparison(probe_stages)
        boundary = build_boundary(comparison, TIERS)
        self.data['comparison'] = comparison
        self.data['boundary'] = boundary
        self.data['highest_observed_input'] = boundary['highest_paired_clean_rate']
        self.data['passed'] = bool(comparison) and all(t['complete_pair'] for t in comparison)
        self.phase('finished')
        require(self.data['passed'], 'No complete collision comparison tier')


def main():
    with ExitStack() as stack:
        runner = CollisionRunner(stack)
        try:
            runner.run()
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Failure during', runner.data.get('phase'), type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '', flush=True)
            sys.exit(1)
        finally:
            publish_collision_summary(runner.data)


if __name__ == '__main__':
    main()
