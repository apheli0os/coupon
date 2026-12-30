import hashlib
import io
import json
import re
import subprocess
import sys
import zipfile


def require(valid, message):
    if not valid:
        raise ValueError(message)


def validate(run, repo, branch, revision):
    require(run['head_sha'] == revision and run['head_branch'] == branch
            and run['event'] == 'workflow_dispatch' and run['head_repository']['full_name'] == repo
            and run['path'] == '.github/workflows/checkout-performance.yml'
            and run['status'] == 'completed' and run['conclusion'] == 'success', 'Unexpected benchmark run')


def verify_sample(data, revision, target, wait=0, profile='64x128', buckets=1):
    require(buckets in (1, 2) and data.get('buckets') == buckets, 'Unexpected number of coupon buckets')
    experiments = {'issuer_collect_first', 'issuer_local_session', 'observed_collect_first',
                   'issuer_keep_alive_requests', 'observed_keep_alive_requests', 'keep_alive_probe',
                   'issuer_comparison', 'observed_batch_wake_size', 'issuer_buyer_storage', 'issuer_fused',
                   'single_preflight', 'observed_single_preflight'}
    require(not experiments.intersection(data),
            'Experimental collection or session settings cannot promote a default profile')
    require('template_count' not in data, 'Template diagnostics are not promotion evidence')
    proof = data.get('revocation_probe', {})
    require(proof.get('issued') == proof.get('denied') == proof.get('denied_replays') == 8
            and proof.get('checked') == 24 and proof.get('reconciled') is True and 2 <= proof.get('calls', 0) <= 24,
            'Unverified live revocation behavior')
    require(data.get('issuer_view') is (buckets == 2), 'Incorrect template view')
    require(data.get('issuer_span') == (4 if buckets == 2 else 0), 'Incorrect partition routing')
    require(data.get('issuer_producer_ms') == data.get('issuer_bound_producer_ms') == 20, 'Unverified producer delay')
    require(profile in ('64x128', '64x256', '128x256'), 'Unsupported issuer profile')
    batch, threads = (int(v) for v in profile.split('x'))
    require(data.get('direct_batch') == batch and data.get('servlet_limit') == threads, 'Unexpected issuer profile')
    require(data['revision'] == revision and data['workload'] == 'claims' and data['phase'] == 'finished'
            and data['passed'] is True and data['variant'] == 'fast-' + str(target)
            and data['confirmed_rate'] == data['issuer_target'] == target, 'Incorrect benchmark target')
    require(data['limit_arm'] == 'direct' and data['inflight_limit'] == 1536
            and data['guards'] == dict(enforced=None, concurrency=2147483647), 'Unexpected admission mode')
    require(wait in (0, 12) and data['linger_ms'] == wait
            and bool(data['qualified_waits']) == bool(wait), 'Incorrect coalescing budget or no observations')
    require(data.get('requested_sql_cache_limit') == 8192, 'Unexpected SQL cache request')
    require(data.get('issue_fetch_min_bytes') == 32768 and data.get('fetch_ms') == 75, 'Unexpected issue fetch profile')
    require(data.get('batch_wake_size') == 8 and data.get('second_stack') is False,
            'Candidate did not use the selected early wake policy')
    require(data.get('issuer_control') == 'none' and data.get('issuer_redo_mib') == 512
            and data.get('issuer_redo_bytes') == 512 * 1024**2, 'Unexpected redo capacity')
    require(data.get('issuer_initial_mib') == 384 and data.get('issuer_heap') == dict(
        InitialHeapSize=384 * 1024**2, MaxHeapSize=384 * 1024**2), 'Unverified heap settings')
    logs = data.get('issuer_logs', {})
    partitions = logs.get('partition_bytes', [])
    require(data.get('issuer_codec') == logs.get('codec') == 'lz4'
            and logs.get('replicas') == 3 and logs.get('partitions') == len(partitions) == 8
            and all(type(size) is int and size >= 61 for size in partitions)
            and logs.get('bytes_per_replica') == sum(partitions) and logs.get('total_bytes') == sum(partitions) * 3,
            'Missing broker segment evidence')
    storage = data['durability']
    require(storage['mysql'][:3] == ['1', '1', '1'] and storage['mysql'][3] in ('ON', '1')
            and storage['redis'] == 'AOF everysec' and storage['acks'] == 'all'
            and storage['min_isr'] == 2 and storage['replicas'] == 3, 'Incorrect durability')
    require(all(r['audited'] and not r['failures'] for r in data['stages']), 'Unresolved accounting')
    for kind, seconds in [('probe', 30), ('repeat', 60)]:
        rows = [r for r in data['stages'] if r['kind'] == kind and r['rate'] == target
                and r['seconds'] == seconds and r['qualified']]
        require(len(rows) == 1, 'Missing successful target window')
        row = rows[0]
        total = target * seconds
        require(row['admission_before']['threads'] == row['admission_after']['threads'] == data['servlet_limit']
                and row['client_limit'] == 1536, 'Unexpected runtime thread or arrival limit')
        counters = row['delta']
        require(data.get('revocation_wait_us') == 1000 and counters.get('jwt_checks') == counters.get('auth_checks')
                == counters.get('auth_keys') == total and 0 < counters.get('auth_calls', 0) < total <= 16 * counters['auth_calls']
                and counters.get('auth_us', 0) > 0 and counters.get('jwt_us', 0) > 0,
                'Missing per-buyer authentication evidence')
        large = counters.get('large_calls', -1)
        require(0 <= large <= counters['admission_count'] and 65 * large <= counters['large_rows'] <= batch * large
                and 0 <= total - counters['large_rows'] <= (counters['admission_count'] - large) * 64,
                'Unverified admission shape')
        if buckets == 2:
            require(data.get('partitions') == 8 and data.get('issue_workers') == 2 and data.get('assignment') == [4, 4]
                    and counters.get('issuer_routed') == total, 'Unverified routing')
            for scope, width in [('single', 1), ('mixed', 2)]:
                count = counters.get('credit_' + scope + '_count')
                records = counters.get('credit_' + scope + '_sum')
                require(type(count) is int and type(records) is int and 0 <= count * width <= records
                        and bool(count) == bool(records), 'Invalid credit batch shape')
            require(counters['credit_single_sum'] + counters['credit_mixed_sum'] >= total,
                    'Unverified confirmation batches')
            require(counters.get('fresh_views', 0) >= counters['admission_count'] > 0,
                    'Missing combined bucket reads')
            demand = total // 2
            require(row.get('bucket_counts') == [[i, demand, demand, demand] for i in range(2)]
                    and counters.get('ledger_bucket_reads') == counters.get('hits_batch_quota_read')
                    and counters.get('ledger_bucket_reads', 0) >= counters['admission_count']
                    and counters.get('preflight_fresh') == total and counters.get('ledger_summaries') == 0,
                    'Unverified bucket ownership or locked read path')
        else:
            require(row.get('bucket_counts') == [], 'Unexpected quota stripes')
        require(counters.get('delivery_reads') == total, 'Unmatched bound delivery reads')
        require(data.get('snapshot_mode') == 'reuse' and counters.get('snapshot_verified') == total
                and counters.get('snapshot_decoded') == 0, 'Incomplete verified wallet snapshot reuse')
        require(data['ahead_mode'] == 'ahead' and counters['ahead_unavailable'] == 0
                and 0 <= counters['ahead_used'] <= counters['ahead_started'] and counters['ahead_used'] <= total
                and counters['ahead_used'] % batch == counters['ahead_started'] % batch == 0, 'Inconsistent read-ahead evidence')
        require(counters['admission_sum'] == total and 0 < counters['admission_count'] <= total <= counters['admission_count'] * batch,
                'Inconsistent admission batch counts')
        require(0 < counters['publisher_queued'] == counters['publisher_started']
                and counters['publisher_inline'] >= 0 and counters['publisher_queued'] + counters['publisher_inline'] == total
                and counters['publisher_abandoned'] == counters['publisher_depth'] == 0,
                'Incomplete post-commit publication')
        require(row['delta']['dispatch_created'] == total and row['delta']['dispatch_decoded'] == 0,
                'First sends did not match the new issuance path')
        require(not row['stop'] and row['launched'] == row['accepted'] == row['delivered'] == row['planned'] == total
                and row['writes']['observed'] == total and row['writes']['early'] == row['writes']['past_end'] == 0
                and row['inventory'] == [total] * 4 and list(map(int, row['redis'])) == [0, total, 0]
                and min(row['within_500ms'], row['scheduled_within_500ms']) * 100 >= 99 * total,
                'Incomplete, late or unbalanced target window')


def check(repo, branch, revision, run_id, target, wait, profile='64x128', buckets='1'):
    require(re.fullmatch('ai/bench-[a-z0-9][a-z0-9-]*', branch) and re.fullmatch('[0-9a-f]{40}', revision)
            and run_id > 0 and target in (1600, 2000, 2250, 2500, 3000, 4000), 'Invalid promotion parameters')

    def fetch(path):
        return subprocess.check_output(['gh', 'api', f'repos/{repo}/{path}'])

    base = f'actions/runs/{run_id}'
    run = json.loads(fetch(base))
    validate(run, repo, branch, revision)
    name = f"checkout-claims-fast-{target}-{run['run_attempt']}"
    rows = [a for a in json.loads(fetch(base + '/artifacts'))['artifacts'] if a['name'] == name and not a['expired']]
    require(len(rows) == 1 and rows[0]['size_in_bytes'] < 4000000, 'Missing unique fast benchmark artifact')
    artifact = rows[0]
    raw = fetch(f"actions/artifacts/{artifact['id']}/zip")
    require('sha256:' + hashlib.sha256(raw).hexdigest() == artifact['digest'], 'Incorrect artifact digest')
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        files = archive.infolist()
        require(len(files) == 1 and files[0].filename == f'claims-fast-{target}.json'
                and files[0].file_size < 10000000, 'Unexpected benchmark report')
        verify_sample(json.loads(archive.read(files[0])), revision, target, wait, profile, int(buckets))
    require(json.loads(fetch('commits/' + branch))['sha'] == revision, 'Experiment head has changed')
    print('Verified direct issuance', target, 'buyers/s at', revision)


if __name__ == '__main__':
    check(*sys.argv[1:4], int(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6]), *sys.argv[7:])
