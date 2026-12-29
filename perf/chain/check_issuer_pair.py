import json
import os
import sys
from pathlib import Path


def require(valid, message):
    if not valid:
        raise ValueError(message)


def check_arm(data, sha, target, wait, profile, reference, comparison='wake', buckets=1):
    require(comparison in ('wake', 'redo', 'heap', 'compression', 'buckets', 'blocks', 'producer', 'view', 'width', 'revocation', 'templates', 'wallet', 'session', 'first', 'first-session'), 'Unknown paired measurement')
    if comparison in ('templates', 'wallet'):
        require(target == 1600 and wait == 12 and profile == '64x256' and buckets == 2 and
                data.get('template_count') == (10 if reference or comparison == 'wallet' else 1), 'Wrong active template layout')
        if comparison == 'wallet':
            require(data.get('combine_wallets') is (not reference), 'Wrong wallet grouping arm')
    else:
        require('template_count' not in data, 'Unexpected template diagnostic')
    if comparison in ('first', 'first-session'):
        expected_first = comparison == 'first-session' or not reference
        require(buckets == 2 and wait == 12 and data.get('issuer_collect_first') is expected_first
                and data.get('observed_collect_first') is expected_first, 'Wrong first request policy')
    else:
        require('issuer_collect_first' not in data and 'observed_collect_first' not in data,
                'Unexpected first request policy')
    if comparison in ('session', 'first-session'):
        require(data.get('issuer_local_session') is (not reference), 'Wrong JDBC session arm')
    else:
        require('issuer_local_session' not in data, 'Unexpected JDBC session override')
    control = comparison if reference else 'none'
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
            and data['batch_wake_size'] == (24 if control == 'wake' else 8)
            and data['issuer_target'] == target and data['linger_ms'] == wait
            and data['workload'] == 'claims' and data['limit_arm'] == 'direct'
            and data['guards'] == dict(enforced=None, concurrency=2147483647)
            and data['direct_batch'] == width and data['servlet_limit'] == threads,
            'Incorrect profile or incomplete issuer experiment')
    require(data['stages'] and data['stages'][0]['kind'] == 'warmup', 'Missing warmup')
    for row in data['stages']:
        n = row['delivered']
        if comparison in ('templates', 'wallet'):
            if comparison == 'wallet' and not row['failures']:
                from cloud_issuer_threads import verify_wallet_groups
                verify_wallet_groups(row['delta'], n, not reference)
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
        if comparison in ('session', 'first-session') and n:
            sql = row.get('sql', {})
            commits = sql.get('mall_coupon:COMMIT:other', {}).get('count', 0)
            reads = sql.get('mall_coupon:SELECT:session_readonly', {}).get('count', 0)
            require(commits > 0 and (reads > 0 if reference else reads == 0), 'Missing JDBC session evidence')
        if comparison == 'revocation' and row.get('qualified'):
            checks = row['delta']
            require(checks['auth_keys'] == checks['auth_checks'] == checks['jwt_checks'] == n
                    and 0 < checks['auth_calls'] <= n <= checks['auth_calls'] * (1 if reference else 16),
                    'Missing revocation evidence')
        if comparison in ('width', 'revocation') and row.get('qualified'):
            boundary = row.get('http_boundary') or {}
            require(boundary.get('count') == row['accepted'] > 0, 'Incomplete end-to-end timing evidence')
        timeline = row['timeline']
        require(sum(t['sent'] for t in timeline) == row['launched']
                and sum(t['late'] for t in timeline) == n - row['within_500ms']
                and sum(t['registered'] for t in timeline) == sum(t['credited'] for t in timeline) == n
                and all(t['pending_end'] >= 0 for t in timeline)
                and (not timeline or timeline[-1]['pending_end'] == 0), 'Timeline totals differ from receipts')


def compare(candidate, reference):
    for field in ('revision', 'cpu_set', 'cpus', 'machine', 'java', 'processors_per_service', 'durability',
                  'inflight_limit', 'direct_batch', 'servlet_limit', 'coupon_pool', 'issue_workers', 'partitions', 'pacing',
                  'fetch_ms', 'issue_fetch_min_bytes', 'requested_sql_cache_limit', 'preflight_mode',
                  'snapshot_mode', 'lock_plan', 'ahead_mode', 'assignment', 'application_compilation_flags'):
        if field == 'direct_batch' and reference.get('issuer_control') == 'width':
            require((candidate[field], reference[field]) == (128, 64), 'Incorrect measured admission widths')
        else:
            require(candidate[field] == reference[field], 'Different deployment settings for ' + field)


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
        print('Verified same-runner issuer comparison', control, arm)


if __name__ == '__main__':
    main(sys.argv[1])
