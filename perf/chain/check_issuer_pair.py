import json
import os
import sys
from pathlib import Path

import cloud_claims as claims
import cloud_issuer_threads as issuer


def require(valid, message):
    if not valid:
        raise ValueError(message)


def check_striped_profile(data, comparison, target, profile, wake, fetch=75):
    profiles = ('64x128', '64x256') if comparison in issuer.FUSED_CONTROLS else ('64x256',)
    if comparison in issuer.COST_CONTROLS:
        profiles = ('64x128',)
    require(data.get('issuer_comparison') == comparison and profile in profiles and target in issuer.FAST_TARGETS
            and data.get('observed_batch_wake_size') == wake and data.get('inflight_limit') == 1536
            and data.get('pacing') == 'tick' and data.get('fetch_ms') == fetch and data.get('issue_fetch_min_bytes') == 32768
            and data.get('requested_sql_cache_limit') == 8192 and data.get('preflight_mode') == 'combined'
            and data.get('snapshot_mode') == 'reuse' and data.get('ahead_mode') == 'ahead' and data.get('lock_plan') == 'both'
            and data.get('wallet_arm') == data.get('ledger_arm') == 'prepared' and data.get('admission_arm') is None
            and 'combine_wallets' not in data, 'Unexpected striped issuer profile')
    durability = data.get('durability', {})
    mysql = durability.get('mysql', [])
    require(mysql[:3] == ['1', '1', '1'] and len(mysql) == 4 and mysql[3] in ('ON', '1')
            and durability.get('redis') == 'AOF everysec' and durability.get('acks') == 'all'
            and durability.get('min_isr') == 2 and durability.get('replicas') == 3,
            'Missing striped issuer durability')
    logs = data.get('issuer_logs', {})
    sizes = logs.get('partition_bytes', [])
    require(logs.get('replicas') == 3 and logs.get('partitions') == len(sizes) == 8
            and all(type(size) is int and size >= 61 for size in sizes)
            and logs.get('bytes_per_replica') == sum(sizes) and logs.get('total_bytes') == 3 * sum(sizes),
            'Missing striped issuer broker evidence')


def check_striped_stage(row, limit, storage=None):
    require(row['qualified'] is claims.qualified(row) and row['planned'] == row['rate'] * row['seconds'],
            'Inconsistent striped window')
    buckets = row.get('bucket_counts', [])
    require(len(buckets) == 2 and sum(b[1] for b in buckets) == row['planned']
            and sum(b[2] for b in buckets) == row['delivered']
            and all(b[0] == i and b[1] >= b[2] == b[3] >= 0 for i, b in enumerate(buckets)),
            'Unbalanced striped issuer quotas')
    writes = row.get('writes', {})
    require(writes.get('pacing') == 'tick' and writes.get('early') == 0 and 0 <= writes['past_end'] <= writes['observed']
            and (row['stop'] or not writes['past_end']), 'Incorrect striped write timing')
    try:
        issuer.verify_connections(row, limit)
        issuer.verify_client_diagnostics(row, storage)
        claims.verify_wakes(row['delta'])
    except RuntimeError as error:
        raise ValueError(str(error)) from error


def check_diagnostic_plan(rows):
    plan = [('warmup', 10, 60), *(('probe', rate, 30) for rate in issuer.fast_rates(4500)), ('repeat', 4500, 60)]
    require(len(rows) <= 16 and len(plan) + 2 <= 16, 'Too many diagnostic cohorts')
    step = 0
    retries = set()
    for index, row in enumerate(rows):
        require(step < len(plan) and (row['kind'], row['rate'], row['seconds']) == plan[step]
                and row['writes'].get('cohort') == index and row['planned'] < claims.SLOT_STRIDE,
                'Unexpected diagnostic ladder')
        if 'recheck' in row:
            require(step > 0 and step not in retries and len(retries) < 2 and index + 1 < len(rows)
                    and claims.window_miss(row) and row['recheck'] == row['stop_at']['reason'],
                    'Unexpected diagnostic boundary recheck')
            retries.add(step)
        else:
            if step > 0 and not row['qualified']:
                require(index == len(rows) - 1, 'Continued diagnostic after overload')
                return
            step += 1
    require(step == len(plan), 'Incomplete diagnostic ladder')


def check_arm(data, sha, target, wait, profile, reference, comparison='wake', buckets=1):
    require(comparison in issuer.PAIRED_CONTROLS, 'Unknown paired measurement')
    striped = comparison in issuer.STRIPED_CONTROLS
    require(target != 4500 or comparison in issuer.PACING_CONTROLS, '4500 requires a striped diagnostic for pacing')
    if comparison in issuer.COST_CONTROLS:
        require(data.get('issuer_fused') is True, 'Batch cost comparison requires fused preflight')
    elif comparison in issuer.FUSED_CONTROLS:
        require(data.get('issuer_fused') is ((comparison == 'striped-fused') != reference),
                'Inconsistent fused preflight order')
    else:
        require('issuer_fused' not in data, 'Unexpected fused SQL evidence')
    control = comparison if reference else 'none'
    wake = 24 if control == 'wake' or comparison == 'striped-buffer' or (comparison == 'striped-wake' and not reference) else 8
    fetch = 75
    if comparison in issuer.COST_CONTROLS:
        wake, fetch = issuer.cost_limits(comparison, reference)
        require(data.get('observed_fetch_ms') == fetch, 'Unverified consumer wait')
    else:
        require('observed_fetch_ms' not in data, 'Unexpected consumer wait comparison')
    if striped:
        check_striped_profile(data, comparison, target, profile, wake, fetch)
    else:
        require('issuer_comparison' not in data and 'observed_batch_wake_size' not in data,
                'Unexpected striped issuer evidence')
    if comparison == 'striped-buffer':
        require(data.get('issuer_buyer_storage') == ('array' if reference else 'buffer'), 'Wrong buyer storage arm')
    else:
        require('issuer_buyer_storage' not in data and all('client_diagnostics' not in row.get('writes', {})
                for row in data['stages']), 'Unexpected buyer storage experiment')
    narrow_fused = comparison in issuer.FUSED_MEASUREMENTS and profile == '64x128'
    if comparison == 'striped-keepalive' or narrow_fused:
        limit = 100 if reference and not narrow_fused else 10000
        require(data.get('issuer_keep_alive_requests') == data.get('observed_keep_alive_requests') == limit
                and data.get('keep_alive_probe') == dict(available=True, port=24181 if reference else 23181, requests=limit),
                'Missing measured Tomcat keep-alive limit')
    else:
        require(not {'issuer_keep_alive_requests', 'observed_keep_alive_requests', 'keep_alive_probe'}.intersection(data),
                'Unexpected Tomcat keep-alive override')
    if comparison in ('templates', 'wallet'):
        require(target == 1600 and wait == 12 and profile == '64x256' and buckets == 2 and
                data.get('template_count') == (10 if reference or comparison == 'wallet' else 1), 'Wrong active template layout')
        if comparison == 'wallet':
            require(data.get('combine_wallets') is (not reference), 'Wrong wallet grouping arm')
    else:
        require('template_count' not in data, 'Unexpected template diagnostic')
    if comparison in ('first', 'first-session') or striped:
        expected_first = comparison != 'first' or not reference
        require(buckets == 2 and wait == 12 and data.get('issuer_collect_first') is expected_first
                and data.get('observed_collect_first') is expected_first, 'Wrong first request policy')
    else:
        require('issuer_collect_first' not in data and 'observed_collect_first' not in data,
                'Unexpected first request policy')
    if comparison in ('session', 'first-session') or striped:
        require(data.get('issuer_local_session') is (striped or not reference), 'Wrong JDBC session arm')
    else:
        require('issuer_local_session' not in data, 'Unexpected JDBC session override')
    require(buckets in (1, 2) and (comparison not in ('blocks', 'buckets', 'view') or buckets == 2)
            and data['buckets'] == (1 if control == 'buckets' else buckets), 'Unexpected coupon bucket count')
    view = buckets == 2 and comparison != 'buckets' and control != 'view'
    proof = data.get('revocation_probe', {})
    require(proof.get('issued') == proof.get('denied') == proof.get('denied_replays') == 8
            and proof.get('checked') == 24 and proof.get('reconciled') is True and 2 <= proof.get('calls', 0) <= 24,
            'Unverified live revocation behavior')
    require(data.get('issuer_view') is view, 'Unexpected template view selection')
    span = 4 if buckets == 2 and comparison != 'buckets' and control != 'blocks' else 0
    require(data['issuer_span'] == span, 'Unexpected partition block width')
    require(data.get('issuer_bound_producer_ms') == data.get('issuer_producer_ms') == (5 if control == 'producer' else 20),
            'Incorrect producer delay')
    require(data.get('revocation_wait_us') == (0 if control == 'revocation' else 1000),
            'Incorrect revocation setting')
    expected = 'none' if control == 'compression' else 'lz4'
    require(data['issuer_codec'] == expected and data['issuer_logs']['codec'] == expected, 'Unexpected issuer codec')
    initial = 128 if control == 'heap' else 384
    require(data['issuer_initial_mib'] == initial and data.get('issuer_heap') == dict(
        InitialHeapSize=initial * 1024**2, MaxHeapSize=384 * 1024**2), 'Incorrect heap evidence')
    redo = 100 if control == 'redo' else 512
    require(data['issuer_control'] == control and data['issuer_redo_mib'] == redo
            and data['issuer_redo_bytes'] == redo * 1024**2, 'Unexpected measured redo capacity')
    require(profile in ('64x128', '64x256', '128x256'), 'Unexpected issuer profile')
    width, threads = map(int, profile.split('x'))
    if comparison == 'width':
        require((width, threads) == (128, 256), 'Incorrect width comparison')
        if reference:
            width = 64
    prefix = 'reference' if reference else 'fast'
    require(data['revision'] == sha and data['variant'] == f'{prefix}-{target}'
            and data['second_stack'] is reference and data['phase'] == 'finished'
            and data['batch_wake_size'] == wake
            and data['issuer_target'] == target and data['linger_ms'] == wait
            and data['workload'] == 'claims' and data['limit_arm'] == 'direct'
            and data['guards'] == dict(enforced=None, concurrency=2147483647)
            and data['direct_batch'] == width and data['servlet_limit'] == threads,
            'Incorrect profile or incomplete issuer experiment')
    require(data['stages'] and data['stages'][0]['kind'] == 'warmup', 'Missing warmup')
    for row in data['stages']:
        n = row['delivered']
        if striped:
            check_striped_stage(row, data.get('issuer_keep_alive_requests'), data.get('issuer_buyer_storage'))
        if comparison in issuer.FUSED_MEASUREMENTS:
            try:
                require(row.get('fused_preflight') == issuer.verify_fused(row, data['issuer_fused']),
                        'Unverified fused preflight measurements')
            except (RuntimeError, KeyError) as error:
                raise ValueError('Invalid fused preflight evidence') from error
        if comparison in ('templates', 'wallet'):
            if comparison == 'wallet' and not row['failures']:
                issuer.verify_wallet_groups(row['delta'], n, not reference)
            size = data['template_count']
            slices = row.get('template_slices', [])
            require(len(slices) == size and row['planned'] % (size * 2) == 0, 'Wrong template count or demand')
            quota = row['planned'] // size
            total = 0
            for index, part in enumerate(slices):
                credited = part['inventory'][1]
                require(part['index'] == index and 0 <= credited <= quota
                        and part['inventory'] == [quota, credited, credited, credited]
                        and list(map(int, part['redis'])) == [quota - credited, credited, 0],
                        'Unbalanced template evidence')
                breakdown = part['bucket_counts']
                require(len(breakdown) == 2 and sum(b[1] for b in breakdown) == quota
                        and sum(b[2] for b in breakdown) == credited
                        and all(b[0] == i and b[1] >= b[2] == b[3] >= 0 for i, b in enumerate(breakdown)),
                        'Incorrect quota evidence within a template')
                total += credited
            require(total == n, 'Template credits differ from the cohort')
        if data['buckets'] == 2:
            require(data['partitions'] == 8 and data['issue_workers'] == 2 and data['assignment'] == [4, 4],
                    'Unexpected assignment')
            counters = row['delta']
            if row.get('qualified'):
                require(counters['fresh_views'] >= counters['admission_count'] > 0 if view else counters['fresh_views'] == 0,
                        'Missing template view evidence')
            require(counters['issuer_routed'] == (n if span else 0) and
                    counters['credit_single_sum'] + counters['credit_mixed_sum'] >= n, 'Missing routing evidence')
        require(row['audited'] and row['inventory'] == [row['planned'], n, n, n]
                and list(map(int, row['redis'])) == [row['planned'] - n, n, 0]
                and n == row['accepted'] + row['unacknowledged']
                and row['launched'] == row['accepted'] + sum(row['failures'].values()),
                'Unresolved coupon accounting')
        require(row['client_limit'] == 1536 and row['endpoint_port'] == (24181 if reference else 23181)
                and row['admission_before']['threads'] == row['admission_after']['threads'] == threads,
                'Unexpected client or server limits')
        if (comparison in ('session', 'first-session') or striped) and n:
            sql = row.get('sql', {})
            commits = sql.get('mall_coupon:COMMIT:other', {}).get('count', 0)
            reads = sql.get('mall_coupon:SELECT:session_readonly', {}).get('count', 0)
            require(commits > 0 and (reads == 0 if data['issuer_local_session'] else reads > 0),
                    'Missing JDBC session evidence')
        if (comparison == 'revocation' or striped) and row.get('qualified'):
            checks = row['delta']
            require(checks['auth_keys'] == checks['auth_checks'] == checks['jwt_checks'] == n
                    and 0 < checks['auth_calls'] <= n <= checks['auth_calls'] * (16 if data['revocation_wait_us'] else 1),
                    'Missing revocation evidence')
        if (comparison in ('width', 'revocation') or striped) and row.get('qualified'):
            boundary = row.get('http_boundary') or {}
            require(boundary.get('count') == row['accepted'] > 0, 'Incomplete end-to-end timing evidence')
        timeline = row['timeline']
        require(sum(t['sent'] for t in timeline) == row['launched']
                and sum(t['late'] for t in timeline) == n - row['within_500ms']
                and sum(t['registered'] for t in timeline) == sum(t['credited'] for t in timeline) == n
                and all(t['pending_end'] >= 0 for t in timeline)
                and (not timeline or timeline[-1]['pending_end'] == 0), 'Timeline totals differ from receipts')
    if target == 4500:
        check_diagnostic_plan(data['stages'])


def compare(candidate, reference):
    for field in ('revision', 'cpu_set', 'cpus', 'machine', 'java', 'processors_per_service', 'durability',
                  'inflight_limit', 'direct_batch', 'servlet_limit', 'coupon_pool', 'issue_workers', 'partitions', 'pacing',
                  'fetch_ms', 'issue_fetch_min_bytes', 'requested_sql_cache_limit', 'preflight_mode',
                  'snapshot_mode', 'lock_plan', 'ahead_mode', 'assignment', 'application_compilation_flags'):
        trial = reference.get('issuer_control')
        if field == 'fetch_ms' and trial in issuer.COST_CONTROLS:
            require(candidate.get('issuer_comparison') == reference.get('issuer_comparison') == trial
                    and all((d['batch_wake_size'], d[field]) == issuer.cost_limits(trial, second)
                            for second, d in [(False, candidate), (True, reference)]), 'Incorrect batch cost settings')
        elif field == 'direct_batch' and trial == 'width':
            require((candidate[field], reference[field]) == (128, 64), 'Incorrect measured admission widths')
        else:
            require(candidate[field] == reference[field], 'Different deployment settings for ' + field)
    if reference.get('issuer_control') in issuer.STRIPED_CONTROLS:
        for arm in (candidate, reference):
            require(arm.get('passed') is True and arm.get('qualified_waits', 0) > 0,
                    'Striped issuer target not sustained by ' + arm['variant'])
            try:
                issuer.require_target(arm, arm['issuer_target'])
            except RuntimeError as error:
                raise ValueError(arm['variant'] + ' ' + str(error)) from error


def batch_costs(row, data):
    delta = row['delta']
    n = row['delivered']
    counts = {k: delta.get(k) for k in ('admission_count', 'fetch_batches', 'delivery_count', 'ledger_confirmations')}
    require(all(type(v) in (int, float) and 0 < v <= n and v == int(v) for v in counts.values())
            and delta['admission_sum'] == delta['fetch_records'] == delta['delivery_sum'] == n
            and delta['admission_linger'] == delta['linger_target'] + delta['linger_deadline'] > 0
            and delta['linger_interrupted'] == 0, 'Missing clean batch observations')
    return dict(wake=data['observed_batch_wake_size'], fetch_ms=data['observed_fetch_ms'],
                mean_admission=round(n / counts['admission_count'], 3),
                mean_fetch=round(n / counts['fetch_batches'], 3), waited=delta['admission_linger'],
                early=delta['linger_target'], **counts)


def fused_costs(data):
    result = []
    for row in data['stages']:
        if row['rate'] != data['issuer_target'] or not row['qualified']:
            continue
        sql = row['sql']
        commits = sql['mall_coupon:COMMIT:other']['count']
        statements = sum(value['count'] for value in sql.values())
        delivered = row['delivered']
        require(delivered == row['planned'] > 0 and row['audited'] and not row['stop']
                and not row['failures'] and 0 < commits <= statements, 'Invalid issuer cost sample')
        result.append(dict(fused=data['issuer_fused'], seconds=row['seconds'], delivered=delivered,
                           fresh=row['fused_preflight']['fresh'], sql_per_1000=round(1000 * statements / delivered, 3),
                           commits_per_1000=round(1000 * commits / delivered, 3),
                           confirmation_p99_ms=row['send_to_confirm_ms']['p99'], tail_ms=row['tail_ms']))
        if data.get('issuer_comparison') in issuer.COST_CONTROLS:
            result[-1].update(batch_costs(row, data))
    require([r['seconds'] for r in result] == [30, 60], 'Incomplete issuer cost comparison')
    return result


def main(phase):
    require(phase in ('before', 'after'), 'Unknown comparison step')
    sha = os.environ['GITHUB_SHA']
    target = int(os.environ['ISSUER_TARGET'])
    wait = int(os.environ['ISSUER_WAIT_MS'])
    arm = os.environ['ISSUER_PROFILE']
    control = os.environ['ISSUER_CONTROL']
    buckets = int(os.environ['ISSUER_BUCKETS'])
    require(wait == 12, 'The issuer comparison needs a positive wait budget')
    root = Path('target')
    candidate = json.loads((root / f'claims-fast-{target}.json').read_text(encoding='utf8'))
    check_arm(candidate, sha, target, wait, arm, False, control, buckets)
    if phase == 'after':
        reference = json.loads((root / f'claims-reference-{target}.json').read_text(encoding='utf8'))
        check_arm(reference, sha, target, wait, arm, True, control, buckets)
        compare(candidate, reference)
        if control in issuer.FUSED_MEASUREMENTS:
            print(json.dumps(fused_costs(candidate) + fused_costs(reference), allow_nan=False))
        print('Verified same-runner issuer comparison', control, arm)


if __name__ == '__main__':
    main(sys.argv[1])
