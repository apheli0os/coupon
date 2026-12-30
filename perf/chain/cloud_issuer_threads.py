import argparse
import json
import os
import select
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_claims as claims
import cloud_profile as profile

THREAD_LIMITS = (128, 256, 512, claims.WIDE_CLIENT)


FAST_TARGETS = (1600, 2000, 2250, 2500, 3000, 4000, 4500)
FUSED_CONTROLS = ('striped-fused', 'striped-fused-reverse')
PACING_CONTROLS = ('striped-wake', 'striped-keepalive', 'striped-buffer')
STRIPED_CONTROLS = (*PACING_CONTROLS, *FUSED_CONTROLS)
SINGLE_CONTROLS = ('single-read', 'single-read-reverse')
PAIRED_CONTROLS = (*SINGLE_CONTROLS, 'wake', 'redo', 'heap', 'compression', 'buckets', 'blocks', 'producer', 'view', 'width',
                   'revocation', 'templates', 'wallet', 'session', 'first', 'first-session', *STRIPED_CONTROLS)
ISSUER_REDO_MIB = 512
ISSUER_WAKE_SIZE = 8
ISSUER_PRODUCER_WAIT = 20
REFERENCE_WAKE_SIZE = 24
ISSUER_FETCH_MIN_BYTES = 32768
ISSUER_FETCH_FLAG = f'--mall.coupon.issue.fetch-min-bytes={ISSUER_FETCH_MIN_BYTES}'
ISSUER_CACHE_LIMIT = 8192
ISSUER_CACHE_FLAG = f'--spring.datasource.hikari.data-source-properties.prepStmtCacheSqlLimit={ISSUER_CACHE_LIMIT}'


def fast_rates(target):
    lab.require(target in FAST_TARGETS, 'Unsupported fast target')
    return tuple(n for n in (100, 200, 400, 600, 1000, *FAST_TARGETS) if n <= target)


def receive_cohort(stream, timeout):
    deadline = time.monotonic() + timeout
    data = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        lab.require(remaining > 0 and select.select([stream], [], [], remaining)[0], 'Issuer client timed out')
        chunk = os.read(stream.fileno(), 65536)
        lab.require(chunk and len(data) + len(chunk) <= 32 * 1024 * 1024, 'Invalid issuer client frame')
        data.extend(chunk)
        if b'\n' in chunk:
            lab.require(chunk.endswith(b'\n') and chunk.count(b'\n') == 1, 'Unexpected extra issuer frame')
            return data.decode('utf8')


def stop_client(process):
    try:
        process.stdin.close()
        process.wait(timeout=4)
    except (OSError, subprocess.TimeoutExpired):
        lab.stop_app(process)


def timing_map(lines, size):
    result = {}
    for line in lines:
        fields = line.split()
        if len(fields) != 4 or fields[0] == '-':
            continue
        lab.require(all(word.isdecimal() for word in fields), 'Invalid listener observation')
        index, begin, end, status = map(int, fields)
        lab.require(0 <= index < size and index not in result and begin <= end and status in (200, 202),
                    'Unmatched listener observation')
        result[index] = begin, end
    return result


def connection_evidence(driver, timings):
    trial = driver['trial']
    cohort = driver['samples'][:claims.WIDE_CLIENT]
    lab.require(trial['connected'] == claims.WIDE_CLIENT // 2 and len(timings) == len(cohort)
                and len(trial['timings']) == len(cohort), 'Incomplete paired connection cohort')
    groups = {name: [] for name in ('cold', 'warm', 'opened', 'preconnected', 'reused')}
    for index, (user, sent, finished, claim) in enumerate(cohort):
        arm, route, us = trial['timings'][index]
        begin, end = timings[index]
        first, last = begin - driver['epoch'], end - driver['epoch']
        lab.require(arm == ((index >> 1) ^ (index >> 2)) & 1 and route in (arm, 2)
                    and type(us) is int and us >= 0 and claim and 0 <= sent <= finished,
                    'Invalid paired connection trace')
        admit, delivered = driver['issue_times'][user]
        write = us / 1000
        sample = dict(launch_to_parse=first - sent, write=write, write_to_parse=first - sent - write, service=last - first,
                      response=finished - last, http=finished - sent, parse_to_register=admit - begin,
                      register_to_confirm=delivered - admit, confirmation=delivered - driver['epoch'] - sent)
        groups[('cold', 'warm')[arm]].append(sample)
        groups[('opened', 'preconnected', 'reused')[route]].append(sample)
    result = {}
    for name, samples in groups.items():
        if not samples:
            continue
        values = {}
        for key in samples[0]:
            measured = [item[key] for item in samples]
            values[key] = dict(claims.quantiles(measured), mean=round(sum(measured) / len(measured), 3),
                               negative=sum(t < 0 for t in measured))
        result[name] = dict(count=len(samples), timely=sum(s['confirmation'] <= 500 for s in samples), ms=values)
    return dict(arms=result, connected=trial['connected'], prepare_ms=round(trial['prepare_ms'], 3))


def read_connection_log(folder, driver):
    count = min(claims.WIDE_CLIENT, len(driver['samples']))
    path = folder / 'burst.log'
    consumed = 0
    observed = 0
    logs = {}
    for _ in range(80):
        if path.is_file() and path.stat().st_size > observed:
            with path.open('rb') as source:
                source.seek(consumed)
                chunk = source.read(16 * 1024 * 1024)
                observed = source.tell()
            completed = chunk.rfind(b'\n') + 1
            if completed:
                delta = timing_map(chunk[:completed].decode('utf8').splitlines(), count)
                lab.require(logs.keys().isdisjoint(delta), 'Duplicate burst timing across flushes')
                logs.update(delta)
                consumed += completed
                if len(logs) == count:
                    return connection_evidence(driver, logs)
        time.sleep(0.25)
    raise RuntimeError(f'Parsed burst observations {len(logs)}/{count} after {consumed} bytes')


def listener_capacity(lines, port, ceiling):
    listeners = [line.split() for line in lines.splitlines() if line.split()[:1] == ['LISTEN']]
    matching = [row for row in listeners if len(row) >= 5 and row[3].endswith(f':{port}')]
    lab.require(len(matching) == 1 and matching[0][2].isdecimal()
                and int(matching[0][2]) == claims.WIDE_CLIENT and ceiling >= claims.WIDE_CLIENT,
                'Unexpected burst listen queue')
    return dict(backlog=int(matching[0][2]), somaxconn=ceiling)


def observe_keep_alive(app):
    lab.check_host()
    if app.poll() is not None:
        return dict(available=False, reason='process')
    try:
        raw = lab.execute(['java', '-XX:ActiveProcessorCount=1', '-Xmx128m', '--add-modules', 'jdk.attach',
                           'perf/chain/IssuerConnectorProbe.java'], timeout=20)
    except subprocess.TimeoutExpired:
        return dict(available=False, reason='timeout')
    except (OSError, RuntimeError):
        return dict(available=False, reason='launcher')
    fields = raw.split()
    if len(fields) == 2 and fields[0] == 'unavailable' and fields[1] in (
            'scope', 'process', 'attach', 'connector', 'attribute'):
        return dict(available=False, reason=fields[1])
    if len(fields) != 3 or not all(x.isascii() and x.isdecimal() for x in fields):
        return dict(available=False, reason='malformed')
    pid, port, requests = map(int, fields)
    if pid != app.pid or app.poll() is not None or port != lab.PORTS['coupon']:
        return dict(available=False, reason='listener')
    return dict(available=True, port=port, requests=requests)


def verify_connections(row, limit):
    writes = row['writes']
    groups = writes.get('connections', {})
    trace = writes.get('turnover', {})
    lab.require(set(groups) == {'fresh', 'reused'} and all(
        type(trace.get(k)) is int and trace[k] >= 0
        for k in ('sockets', 'max_writes_per_socket', 'missing_socket', 'replies', 'close_headers')),
        'Incomplete connection trace')
    for name, group in groups.items():
        lab.require(name + '_p99_us' in trace and all(type(group.get(k)) is int and group[k] >= 0
                    for k in ('count', 'total_write_us', 'max_write_us', 'over_100ms')),
                    'Incomplete socket write times')
        n, maximum = group['count'], group['max_write_us']
        p99 = trace[name + '_p99_us']
        lab.require((type(p99) is int and 0 <= p99 <= maximum if n else p99 is None and maximum == 0)
                    and maximum - 1 <= group['total_write_us'] <= n * maximum
                    and 0 <= group['over_100ms'] <= n and bool(group['over_100ms']) == (maximum > 100000),
                    'Inconsistent socket write times')
    fresh = groups['fresh']['count']
    observed = writes['observed']
    sockets = trace['sockets']
    peak = trace['max_writes_per_socket']
    known = observed - trace['missing_socket']
    lab.require(fresh + groups['reused']['count'] == observed <= row['launched']
                and fresh <= sockets + trace['missing_socket'] and 0 <= sockets <= known <= sockets * peak
                and peak <= known and peak + sockets <= known + 1 and (limit is None or peak <= limit)
                and 0 <= trace['close_headers'] <= trace['replies'] <= observed
                and trace['close_headers'] <= sockets + trace['missing_socket']
                and (row['failures'] or (not trace['missing_socket'] and trace['replies'] == row['accepted'] == observed)),
                'Unmatched socket lifecycle evidence')


def verify_client_diagnostics(row, storage):
    def quantity(value):
        return type(value) in (float, int) and 0 <= value < float('inf')

    def count(value):
        return type(value) is int and value >= 0

    def fields(values, names):
        return type(values) is dict and set(values) == set(names.split())

    writes = row.get('writes', {})
    if storage is None:
        lab.require('client_diagnostics' not in writes, 'Unexpected client diagnostics')
        return
    evidence = writes.get('client_diagnostics')
    lab.require(storage in ('array', 'buffer') and fields(evidence, 'storage memory_bytes preparation window event_loop worst_delay')
                and evidence['storage'] == storage and writes.get('prepared_buyers') == row['planned']
                and quantity(writes.get('preparation_ms')) and quantity(row.get('client_cpu_cores')),
                'Missing buyer storage evidence')
    memory = evidence['memory_bytes']
    lab.require(fields(memory, 'before_prepare after_prepare window_start window_end')
                and all(fields(point, 'heap_used external rss') and all(count(v) and v > 0 for v in point.values())
                        for point in memory.values()), 'Incomplete client memory evidence')
    for name in ('preparation', 'window'):
        phase = evidence[name]
        lab.require(fields(phase, 'elapsed_ms user_us system_us main_runtime_ms main_runnable_ms gc')
                    and quantity(phase['elapsed_ms']) and count(phase['user_us']) and count(phase['system_us'])
                    and quantity(phase['main_runtime_ms']) and quantity(phase['main_runnable_ms']),
                    'Incomplete client CPU or scheduler evidence')
        gc = phase['gc']
        elapsed = phase['elapsed_ms']
        lab.require(fields(gc, 'count major_count total_ms max_ms max_at_ms') and count(gc['count'])
                    and count(gc['major_count']) and gc['major_count'] <= gc['count']
                    and quantity(gc['max_ms']) and quantity(gc['total_ms']) and gc['max_ms'] <= gc['total_ms'] <= elapsed
                    and (quantity(gc['max_at_ms']) and gc['max_at_ms'] + gc['max_ms'] <= elapsed + .002
                         if gc['count'] else gc['max_at_ms'] is None and gc['total_ms'] == 0),
                    'Invalid client GC evidence')
    loop = evidence['event_loop']
    lab.require(fields(loop, 'resolution_ms samples p99_ms max_ms') and loop['resolution_ms'] == 10
                and count(loop['samples']) and (quantity(loop['p99_ms']) and quantity(loop['max_ms'])
                and loop['p99_ms'] <= loop['max_ms'] if loop['samples'] else
                row['stop'] and loop['p99_ms'] is None and loop['max_ms'] is None), 'Invalid event loop evidence')
    delay = evidence['worst_delay']
    gc = evidence['window']['gc']
    lab.require(fields(delay, 'due_ms observed_ms gc_count gc_major_count gc_overlap_ms')
                and quantity(delay['due_ms']) and quantity(delay['observed_ms']) and quantity(row.get('delay_ms'))
                and delay['due_ms'] <= delay['observed_ms'] <= evidence['window']['elapsed_ms']
                and abs(delay['observed_ms'] - delay['due_ms'] - row['delay_ms']) <= .002
                and count(delay['gc_count']) and count(delay['gc_major_count'])
                and delay['gc_major_count'] <= delay['gc_count'] <= gc['count']
                and delay['gc_major_count'] <= gc['major_count'] and quantity(delay['gc_overlap_ms'])
                and delay['gc_overlap_ms'] <= min(gc['total_ms'], row['delay_ms'] + .002)
                and (delay['gc_count'] or not delay['gc_overlap_ms']), 'Invalid client delay correlation')
    stop = row.get('stop_at') or {}
    if stop.get('reason') == 'late':
        lab.require(abs(stop['due_ms'] - delay['due_ms']) <= .001 and abs(stop['observed_ms'] - delay['observed_ms']) <= .001,
                    'Missing stopped buyer delay')


def tcp_stats(source):
    lines = source.splitlines()
    fields = ('ListenOverflows', 'ListenDrops', 'TCPSynRetrans', 'TCPTimeouts')
    for i in range(len(lines) - 1):
        if not lines[i].startswith('TcpExt:') or not lines[i + 1].startswith('TcpExt:'):
            continue
        names, values = lines[i].split(), lines[i + 1].split()
        if len(names) != len(values):
            return {}
        raw = dict(zip(names, values))
        return {k: int(raw[k]) for k in fields if raw.get(k, '').isdigit()}
    return {}


def observe_tcp():
    try:
        return tcp_stats(Path('/proc/net/netstat').read_text(encoding='ascii'))
    except OSError:
        return {}


def tcp_delta(before, after):
    return {k: after[k] - v for k, v in before.items() if k in after and after[k] >= v}


ISSUER_LOG_STATS = r"""
for part in 0 1 2 3 4 5 6 7; do
  for segment in /tmp/kraft-combined-logs/coupon-issue-v2-"$part"/[0-9]*.log; do
    if test ! -s "$segment"; then continue; fi
    bytes=$(stat -c '%s' "$segment")
    header=$(od -An -tu1 -j 16 -N 7 "$segment")
    set -- $header
    test "$#" = 7
    printf '%s %s %s %s\n' "$part" "$bytes" "$1" "$(($7 & 7))"
  done
done
"""


def log_sizes(raw, codec):
    lab.require(codec in ('none', 'lz4'), 'Unexpected Kafka compression')
    expected = 3 if codec == 'lz4' else 0
    sizes = [0] * 8
    for line in raw.splitlines():
        fields = line.split()
        lab.require(len(fields) == 4 and all(v.isascii() and v.isdigit() for v in fields), 'Invalid local segment report')
        part, size, magic, compression = map(int, fields)
        lab.require(part in range(8) and size >= 61 and magic == 2 and compression == expected,
                    'Unexpected topic record batch header')
        sizes[part] += size
    lab.require(min(sizes) > 0, 'Missing populated issuer partition')
    return sizes


def observe_segments(name, codec):
    lab.check_host()
    sizes = [log_sizes(lab.execute(['docker', 'exec', name + '-' + str(node), 'sh', '-ec', ISSUER_LOG_STATS]), codec)
             for node in (1, 2, 3)]
    lab.require(sizes[0] == sizes[1] == sizes[2], 'Issuer log replica sizes do not match at drain')
    return dict(codec=codec, partitions=8, replicas=3, partition_bytes=sizes[0],
                bytes_per_replica=sum(sizes[0]), total_bytes=sum(map(sum, sizes)))


REVOCATION_FIRST = 809000000


def validate_revocations(reply, issued, totals, counters, wait, asynchronous=False):
    claims_by_user = reply['claims']
    expected = {}
    lab.require(len(claims_by_user) == 16, 'Missing identity decisions')
    for offset, value in enumerate(claims_by_user):
        if offset % 4 in (0, 3):
            lab.require(isinstance(value, str) and value.isascii() and value.isdigit() and 0 < int(value) < 2**63,
                        'Missing receipt for active buyer')
            expected[REVOCATION_FIRST + offset] = int(value)
        else:
            lab.require(value is None, 'Revoked buyer received a claim')
    lab.require(len(set(expected.values())) == len(issued) == 8 and dict(issued) == expected
                and totals == [16, 8, 8, 8], 'Wrong owner, wallet, quota or replay after logout')
    checks = 24 + (len(issued) if asynchronous else 0)
    lab.require(counters['auth_checks'] == counters['jwt_checks'] == counters['auth_keys'] == checks
                and 0 < counters['auth_calls'] <= checks <= counters['auth_calls'] * (16 if wait else 1),
                'Missing identity probe evidence')
    return dict(issued=len(issued), denied=8, denied_replays=8, checked=counters['auth_checks'],
                calls=counters['auth_calls'], reconciled=True)


def admission_width(batch, threads):
    if os.environ.get('ISSUER_CONTROL') != 'width':
        return batch
    lab.require((batch, threads) == (128, 256), 'The width comparison needs a 128x256 candidate')
    return 64 if lab.SECOND_STACK else 128


def http_boundary(row, samples):
    timer = row['timers'].get(claims.CLAIM_HTTP_TIMER)
    count = len(samples)
    if not count or row['failures'] or not timer or timer['count'] != count or row['accepted'] != count:
        return None
    lab.require(all(key and 0 <= sent <= end for _, sent, end, key in samples), 'Invalid request timing')
    elapsed = sum(end - sent for _, sent, end, _ in samples)
    recorded = timer['total_ms']
    connections = row.get('writes', {}).get('connections', {})
    extra = {}
    if connections:
        lab.require(set(connections) == {'fresh', 'reused'} and sum(x['count'] for x in connections.values()) == count,
                    'Unmatched client writes')
        spent = sum(x['total_write_us'] for x in connections.values()) / 1000
        extra = dict(write_ms=round(spent / count, 3), remaining_ms=round((elapsed - recorded - spent) / count, 3))
    return dict(**extra, count=count, client_total_ms=round(elapsed, 3), servlet_total_ms=recorded,
                client_mean_ms=round(elapsed / count, 3), servlet_mean_ms=round(recorded / count, 3),
                difference_ms=round((elapsed - recorded) / count, 3))


def enable_async_burst(runner):
    lab.require(runner.data.get('burst_only') and runner.data.get('issuer_target') == claims.BURST_TARGET
                and runner.data.get('issuer_control') == 'none' and not lab.SECOND_STACK,
                'Asynchronous admission requires a dedicated burst')
    runner.data['admission_arm'] = 'async'
    runner.admission_arm = 'async'


def configure_target(runner, target, wait):
    lab.require(wait in (0, 12), 'Invalid admission coalescing budget')
    runner.direct_rates = () if target == claims.BURST_TARGET else fast_rates(target)
    runner.ahead_mode = 'ahead'
    runner.snapshot_mode = 'reuse'
    prefix = 'reference' if lab.SECOND_STACK else 'fast'
    comparison = os.environ.get('ISSUER_CONTROL', 'wake' if lab.SECOND_STACK else 'none')
    control = comparison if lab.SECOND_STACK else 'none'
    lab.require(comparison in PAIRED_CONTROLS
                or (not lab.SECOND_STACK and comparison == 'none'), 'Unexpected issuer control')
    lab.require(target != 4500 or comparison in PACING_CONTROLS, '4500 requires a striped diagnostic')
    buckets = int(os.environ.get('ISSUER_BUCKETS', '1'))
    lab.require(buckets in (1, 2) and (comparison not in ('buckets', 'blocks', 'view') or buckets == 2), 'Invalid issuer bucket count')
    if target == claims.BURST_TARGET:
        lab.require(not lab.SECOND_STACK and comparison == 'none' and wait == 12 and buckets == 2
                    and runner.direct_batch == 64 and runner.servlet_limit == 256, 'Unexpected burst configuration')
        runner.data['burst_only'] = True
    if comparison in SINGLE_CONTROLS:
        lab.require((target, buckets, wait, runner.direct_batch, runner.servlet_limit) == (1600, 1, 12, 64, 128),
                    'Unexpected single claim profile')
        runner.data['single_preflight'] = (comparison == 'single-read') != lab.SECOND_STACK
    if comparison in ('first', 'first-session'):
        lab.require(buckets == 2 and wait == 12, 'First request measurement needs striped lanes and bounded waiting')
        runner.data['issuer_collect_first'] = comparison == 'first-session' or not lab.SECOND_STACK
    if comparison in ('session', 'first-session'):
        runner.data['issuer_local_session'] = not lab.SECOND_STACK
    if comparison in STRIPED_CONTROLS:
        lab.require((buckets, wait, runner.direct_batch, runner.servlet_limit) == (2, 12, 64, 256)
                    and runner.data.get('partitions') == 8 and runner.data.get('issue_workers') == 2,
                    'Unexpected striped issuer profile')
        runner.data.update(issuer_comparison=comparison, issuer_collect_first=True, issuer_local_session=True)
        if comparison in FUSED_CONTROLS:
            lab.require(target <= 4000, 'Fused SQL comparisons require an established target')
            runner.data['issuer_fused'] = (comparison == 'striped-fused') != lab.SECOND_STACK
        if comparison == 'striped-buffer':
            runner.data['issuer_buyer_storage'] = 'array' if lab.SECOND_STACK else 'buffer'
        if comparison == 'striped-keepalive':
            runner.data['issuer_keep_alive_requests'] = 100 if lab.SECOND_STACK else 10000
            runner.data['keep_alive_probe'] = dict(available=False, reason='not_sampled')
    if comparison in ('templates', 'wallet'):
        lab.require(target == 1600 and wait == 12 and buckets == 2
                    and runner.direct_batch == 64 and runner.servlet_limit == 256, 'Unexpected template diagnostic')
        runner.data['template_count'] = 10 if lab.SECOND_STACK or comparison == 'wallet' else 1
        if comparison == 'wallet':
            runner.data['combine_wallets'] = not lab.SECOND_STACK
    runner.data['revocation_wait_us'] = 0 if control == 'revocation' else 1000
    runner.data['issuer_view'] = buckets == 2 and comparison != 'buckets' and control != 'view'
    runner.data['issuer_span'] = 4 if buckets == 2 and comparison != 'buckets' and control != 'blocks' else 0
    wake_24 = control == 'wake' or comparison == 'striped-buffer' or (comparison == 'striped-wake' and not lab.SECOND_STACK)
    runner.data.update(buckets=1 if control == 'buckets' else buckets, variant=f'{prefix}-{target}', issuer_target=target, linger_ms=wait, ahead_mode=runner.ahead_mode,
                       snapshot_mode=runner.snapshot_mode, requested_sql_cache_limit=ISSUER_CACHE_LIMIT,
                       issue_fetch_min_bytes=ISSUER_FETCH_MIN_BYTES,
                       issuer_producer_ms=5 if control == 'producer' else ISSUER_PRODUCER_WAIT,
                       issuer_codec='none' if control == 'compression' else 'lz4',
                       issuer_initial_mib=128 if control == 'heap' else 384,
                       issuer_redo_mib=100 if control == 'redo' else ISSUER_REDO_MIB, issuer_control=control,
                       batch_wake_size=REFERENCE_WAKE_SIZE if wake_24 else ISSUER_WAKE_SIZE)


def require_target(data, target):
    if target == claims.BURST_TARGET:
        rows = data['stages'][1:]
        lab.require(data.get('burst_only') and data.get('passed') and data['confirmed_rate'] is None
                    and [(r['kind'], r['rate'], r['seconds']) for r in rows] == list(claims.BURST_PLAN)
                    and all(claims.burst_qualified(r) for r in rows), 'Short burst not confirmed')
        return
    lab.require(data.get('confirmed_rate') == target and data.get('passed'), 'Target not sustained')
    if data.get('combine_wallets'):
        lab.require(all(r['delta']['wallet_group_transactions'] > 0 for r in data['stages']
                        if r['rate'] == target and r['qualified']), 'Target never exercised grouped wallets')
    for kind, duration in (('probe', 30), ('repeat', 60)):
        qualified = [r for r in data['stages'] if r['kind'] == kind and r['rate'] == target and r['seconds'] == duration
                     and r['qualified'] and r['audited'] and not r['stop'] and not r['failures']]
        lab.require(len(qualified) == 1 and qualified[0]['scheduled_within_500ms'] * 100 >= 99 * target * duration,
                    'Scheduled wallet objective missed')


def view_option(enabled):
    return '--mall.coupon.issue.combined-bucket-view=' + str(enabled).lower()


def fresh_views(payload):
    count = lab.value(payload, 'mall_coupon_issue_ledger_bucket_fresh_total')
    lab.require(count is not None and count.is_integer() and count >= 0, 'Missing fresh bucket view counter')
    return int(count)


def verify_views(delta, enabled, minimum):
    if enabled:
        lab.require(delta['fresh_views'] >= minimum, 'Missing combined template and history check')
    else:
        lab.require(delta['fresh_views'] == 0, 'Unexpected combined template and history check')


def auth_counters(payload, expected):
    lab.require(expected in (0, 1000) and lab.value(payload, 'mall_auth_claim_wait_us') == expected,
                'Unexpected revocation strategy')
    result = {}
    for key, metric in [('auth_checks', 'mall_auth_claim_revocation_seconds_count'),
                        ('jwt_checks', 'mall_auth_claim_verify_seconds_count'),
                        ('auth_calls', 'mall_auth_claim_lookup_size_count'),
                        ('auth_keys', 'mall_auth_claim_lookup_size_sum'),
                        ('large_calls', 'mall_coupon_issue_batch_wide_count'),
                        ('large_rows', 'mall_coupon_issue_batch_wide_sum')]:
        value = lab.value(payload, metric)
        lab.require(value is not None and value >= 0 and value.is_integer(), 'Missing measurement ' + key)
        result[key] = int(value)
    for key, step in [('auth_us', 'revocation'), ('jwt_us', 'verify')]:
        elapsed = lab.value(payload, f'mall_auth_claim_{step}_seconds_sum')
        lab.require(elapsed is not None and elapsed >= 0, 'Missing timing ' + key)
        result[key] = round(elapsed * 1000000)
    return result


def wallet_group_counters(payload, enabled):
    lab.require(lab.value(payload, 'mall_coupon_issue_wallet_grouping') == int(enabled),
                'Unexpected wallet grouping at runtime')
    result = {}
    for tag in ('transactions', 'rows', 'fallbacks', 'lookups', 'evictions'):
        value = lab.value(payload, 'mall_coupon_issue_wallet_combined_' + tag + '_total')
        lab.require(value is not None and value >= 0 and value.is_integer(), 'Missing grouping evidence')
        result['wallet_group_' + tag] = int(value)
    return result


def verify_wallet_groups(delta, n, enabled):
    groups = delta['wallet_group_transactions']
    rows = delta['wallet_group_rows']
    lab.require(0 <= groups <= delta['delivery_count'] and groups * 2 <= rows <= min(n, groups * 256)
                and delta['wallet_group_fallbacks'] == 0 and (enabled or groups == 0)
                and groups <= delta['wallet_group_lookups'] == delta['wallet_group_evictions'] <= rows - groups
                and delta['delivery_sum'] == n, 'Wallet groups do not reconcile')


def verify_auth(delta, expected, wait, width, asynchronous=False):
    if asynchronous:
        lab.require(delta['worker_submissions'] == expected, 'Missing async admission submissions')
    checks = expected * (2 if asynchronous else 1)
    lab.require(delta['auth_checks'] == delta['jwt_checks'] == delta['auth_keys'] == checks
                and 0 <= delta['auth_calls'] <= checks <= delta['auth_calls'] * (16 if wait else 1)
                and min(delta['auth_us'], delta['jwt_us']) >= 0, 'Mismatched verification or revocation population')
    large = delta['large_calls']
    lab.require(0 <= large <= delta['admission_count'] and 65 * large <= delta['large_rows'] <= width * large
                and 0 <= expected - delta['large_rows'] <= (delta['admission_count'] - large) * 64,
                'Inconsistent admission width distribution')


def producer_option(millis):
    lab.require(millis in (5, ISSUER_PRODUCER_WAIT), 'Unexpected producer delay')
    return '--spring.kafka.producer.properties[linger.ms]=' + str(millis)


def verify_producer(coupon, expected):
    actual = lab.value(coupon, 'mall_coupon_issue_producer_linger_ms')
    lab.require(actual == expected and expected in (5, ISSUER_PRODUCER_WAIT), 'Incorrect producer delay')
    return int(actual)


def routing_options(span):
    if not span:
        return []
    return ['--mall.coupon.issue.partition-by-bucket=true', f'--mall.coupon.issue.partitions-per-bucket={span}']


def routing_ready(span):
    if not span:
        return True
    metrics = lab.fetch(lab.PORTS['coupon'], 'prometheus')
    return lab.value(metrics, 'mall_coupon_issue_partition_enabled') == 1 and lab.value(
        metrics, 'mall_coupon_issue_partition_span') == span


def credit_counters(payload, span):
    def read(name, *tags):
        count = lab.value(payload, 'mall_coupon_issue_' + name, *tags)
        lab.require(count is not None and count.is_integer() and count >= 0, 'Missing coupon routing counter ' + name)
        return int(count)

    if span:
        lab.require(read('partition_enabled') == 1 and read('partition_span') == span, 'Coupon routing unavailable')
    else:
        lab.require('mall_coupon_issue_partition_enabled' not in payload, 'Unexpected coupon routing')
    counters = dict(issuer_routed=read('partition_routed_total') if span else 0)
    for scope in ('single', 'mixed'):
        for suffix in ('count', 'sum'):
            counters[f'credit_{scope}_{suffix}'] = read('credit_attempts_' + suffix, f'scope="{scope}"')
    return counters


def verify_routing(delta, span, delivered):
    lab.require(delta['issuer_routed'] == (delivered if span else 0), 'Inconsistent routed coupon count')
    for scope, width in [('single', 1), ('mixed', 2)]:
        groups, records = (delta[f'credit_{scope}_{suffix}'] for suffix in ('count', 'sum'))
        lab.require(0 <= groups * width <= records and bool(groups) == bool(records), 'Invalid credit batch shape')
    lab.require(delta['credit_mixed_sum'] + delta['credit_single_sum'] >= delivered, 'Missing coupon credit attempts')


def dispatch_counters(payload, enabled):
    lab.require(lab.value(payload, 'mall_coupon_issue_reuse_created') == int(enabled), 'Unexpected first send mode')
    counters = {}
    for name in ('dispatch_created', 'dispatch_decoded'):
        count = lab.value(payload, 'mall_coupon_issue_operations_total', f'outcome="{name}"')
        lab.require(count is not None and count >= 0 and count.is_integer(), 'Missing initial dispatch evidence')
        counters[name] = int(count)
    return counters


def verify_issuer_fetch(payload, wake=ISSUER_WAKE_SIZE):
    observed = lab.value(payload, 'mall_coupon_issue_batch_wake_size')
    lab.require(observed == wake, 'Unexpected early wake size')
    lab.require(lab.value(payload, 'mall_coupon_issue_fetch_override_bytes') == ISSUER_FETCH_MIN_BYTES
                and lab.value(payload, 'mall_coupon_issue_fetch_override_ms') == 75,
                'Unexpected coupon fetch minimum or deadline')
    return int(observed)


def delivery_reads(payload):
    count = lab.value(payload, 'mall_coupon_issue_ledger_delivery_reads_total')
    lab.require(count is not None and count >= 0 and count.is_integer(), 'Missing bound claim reads')
    return int(count)


def publisher_counters(payload):
    lab.require(lab.value(payload, 'mall_coupon_issue_publisher_capacity') == 128,
                'Incorrect first send queue capacity')
    values = {}
    for cause in ('queued', 'inline', 'abandoned'):
        value = lab.value(payload, 'mall_coupon_issue_publisher_actions_total', f'outcome="{cause}"')
        lab.require(value is not None and value.is_integer() and value >= 0, 'Missing first send counters')
        values['publisher_' + cause] = int(value)
    count = lab.value(payload, 'mall_coupon_issue_publisher_delay_seconds_count')
    elapsed = lab.value(payload, 'mall_coupon_issue_publisher_delay_seconds_sum')
    depth = lab.value(payload, 'mall_coupon_issue_publisher_depth')
    lab.require(count is not None and count.is_integer() and count >= 0 and elapsed is not None and elapsed >= 0
                and depth is not None and depth.is_integer() and 0 <= depth <= 128, 'Missing first send timing')
    values.update(publisher_started=int(count), publisher_wait_us=round(elapsed * 1000000), publisher_depth=int(depth))
    return values


def verify_publisher(delta, accepted):
    queued = delta['publisher_queued']
    lab.require(0 <= queued == delta['publisher_started'] and delta['publisher_inline'] >= 0
                and queued + delta['publisher_inline'] == accepted
                and delta['publisher_abandoned'] == delta['publisher_depth'] == 0,
                'First sends do not reconcile after drain')
    if accepted:
        lab.require(queued > 0, 'Publisher was never used')


def verify_dispatch(row, enabled):
    delta = row['delta']
    original = delta['dispatch_created']
    decoded = delta['dispatch_decoded']
    lab.require(original + decoded == delta['accepted'], 'First sends do not match the accepted issues')
    lab.require((decoded if enabled else original) == 0, 'Unexpected first dispatch source')


def record_writes(row, driver, mode):
    writes = driver.get('writes', {})
    count = len(driver['samples'])
    lab.require(mode in ('loop', 'tick') and writes.get('pacing') == mode, 'Missing pacing evidence')
    for field in ('early', 'observed', 'past_end', 'max_delay_us'):
        lab.require(type(writes.get(field)) is int and writes[field] >= 0, 'Invalid request timing')
    lab.require(writes['early'] == 0 and writes['past_end'] <= writes['observed'] <= count,
                'Unreliable request timestamps')
    if not driver['failures']:
        lab.require(writes['observed'] == count, 'Not all requests reached the send queue')
    if writes['observed']:
        margin = writes.get('end_margin_us')
        lab.require(type(margin) is int and (margin <= 0 or not writes['past_end'])
                    and (margin >= 0 or writes['past_end']), 'Unexpected request write margin')
    if not driver['stop']:
        lab.require(not writes['past_end'], 'Late writes cannot qualify')
    row['writes'] = writes


def ahead_counters(payload, mode):
    enabled = lab.value(payload, 'mall_coupon_issue_ahead_enabled')
    lab.require(mode in ('inline', 'ahead') and (enabled == 1 if mode == 'ahead' else enabled is None),
                'Unexpected speculative wallet reader')
    result = {}
    for outcome in ('started', 'used', 'skipped', 'unavailable'):
        count = lab.value(payload, 'mall_coupon_issue_ahead_total', f'outcome="{outcome}"')
        if mode == 'ahead':
            lab.require(count is not None and count.is_integer() and count >= 0, 'Missing prefetch evidence')
            result['ahead_' + outcome] = int(count)
        else:
            lab.require(count is None, 'Control used a speculative reader')
    return result


def verify_ahead(row, batch=64):
    lab.require(batch in (64, 128), 'Invalid read-ahead width')
    delta = row['delta']
    started, used = delta['ahead_started'], delta['ahead_used']
    lab.require(delta['ahead_unavailable'] == 0 and 0 <= used <= started and used <= delta['preflight_fresh']
                and all(delta['ahead_' + k] % batch == 0 for k in ('started', 'skipped', 'used')),
                'Speculative reads do not match complete admission batches')
    if used:
        timing = row['timers'].get('mall_coupon_issue_wait:admission_ahead', {})
        lab.require(timing.get('count', 0) * batch >= used, 'Missing prefetched batch timer')


def single_measurement(payload, expected):
    enabled = lab.value(payload, 'mall_coupon_issue_single_preflight_enabled')
    hits = lab.value(payload, 'mall_coupon_issue_single_preflight_hits_total')
    lab.require(enabled == int(expected) and hits is not None and hits.is_integer() and hits >= 0
                and (expected or not hits), 'Missing or inconsistent single claim metrics')
    return bool(enabled), int(hits)


def single_evidence(row, enabled):
    delta = row['delta']
    hits = delta['single_hits']
    batches = delta['admission_count']
    lab.require(type(hits) is int and 0 <= hits <= batches and (enabled or not hits),
                'Inconsistent single claim hit count')
    if not row['failures'] and not row.get('stop'):
        n = row['accepted']
        fresh = delta['preflight_fresh']
        singles = hits if enabled else n - fresh
        lab.require(n == delta['admission_sum'] and 0 <= singles <= batches <= n
                    and type(fresh) is int and 0 <= fresh <= n
                    and (fresh == n if enabled else hits == 0)
                    and 2 * (batches - singles) <= n - singles <= 64 * (batches - singles),
                    'Single claim workload does not reconcile')
        return dict(enabled=enabled, hits=hits, singles=int(singles), grouped=int(n - singles))
    return dict(enabled=enabled, hits=hits, singles=None, grouped=None)


def preflight_counters(payload, mode):
    enabled = lab.value(payload, 'mall_coupon_issue_preflight_enabled')
    lab.require(mode in ('separate', 'combined') and enabled == int(mode == 'combined'),
                'Unexpected wallet preflight mode')
    lab.require(lab.value(payload, 'mall_coupon_reconcile_page_size') == 1024,
                'Wallet audit page size differs between arms')
    observed = {}
    for outcome in ('fresh', 'history', 'failed'):
        count = lab.value(payload, 'mall_coupon_issue_preflight_requests_total', f'outcome="{outcome}"')
        lab.require(count is not None and count.is_integer() and count >= 0, 'Missing wallet preflight evidence')
        observed['preflight_' + outcome] = int(count)
    return observed


def fused_counters(payload, expected):
    prefix = 'mall_coupon_issue_fused_bucket_'
    lab.require(lab.value(payload, prefix + 'enabled') == int(expected), 'Incorrect fused preflight setting')
    counts = {}
    for name in ('reads', 'fresh', 'history', 'fallback'):
        observed = (lab.value(payload, prefix + 'reads_total') if name == 'reads' else
                    lab.value(payload, prefix + 'requests_total', f'outcome="{name}"'))
        lab.require(observed is not None and observed >= 0 and observed.is_integer(),
                    'Missing fused preflight counter ' + name)
        counts['fused_' + name] = int(observed)
    return counts


def verify_fused(row, enabled):
    delta = row['delta']
    reads, fresh, history, fallback = (delta['fused_' + k] for k in ('reads', 'fresh', 'history', 'fallback'))
    lab.require(all(type(n) is int and n >= 0 for n in (reads, fresh, history, fallback)),
                'Unexpected fused counter delta')
    if not enabled:
        lab.require(not any((reads, fresh, history, fallback)), 'Reference used fused preflight')
    elif not row['failures'] and not row.get('stop'):
        lab.require(history == 0 and 0 < reads <= fresh <= row['accepted'] <= row['planned']
                    and fresh <= 64 * reads and fresh + fallback <= row['accepted']
                    and fresh <= delta['preflight_fresh'] and reads <= delta['ledger_bucket_reads'],
                    'Incomplete fused fresh-buyer coverage')
    return dict(enabled=enabled, reads=reads, fresh=fresh, history=history, fallback=fallback,
                separately_checked=delta['preflight_fresh'] - fresh)


def verify_preflight(row, mode):
    delta = row['delta']
    fresh = delta['preflight_fresh']
    lab.require(delta['preflight_history'] == delta['preflight_failed'] == 0, 'Unexpected preflight fallback')
    if delta['admission_sum'] > delta['admission_count']:
        reading = row['timers'].get('mall_coupon_issue_wait:admission_prelock', {})
        lab.require(reading.get('count', 0) > 0 and reading.get('mean_ms', -1) >= 0,
                    'Missing admission prelock timing')
    if mode == 'separate':
        lab.require(fresh == 0, 'Control used a combined preflight')
    else:
        requests, batches = delta['admission_sum'], delta['admission_count']
        lab.require(0 <= requests - batches <= fresh <= requests, 'Missing preflight coverage')
        lab.require(delta['ledger_lookups'] == 0, 'Unexpected key lookup for synthetic first-time buyers')


def snapshot_counters(payload, mode):
    enabled = lab.value(payload, 'mall_coupon_issue_reuse_verified')
    lab.require(mode in ('decode', 'reuse') and enabled == int(mode == 'reuse'), 'Unexpected wallet snapshot mode')
    counters = {}
    for source in ('verified', 'decoded'):
        count = lab.value(payload, 'mall_coupon_issue_wallet_snapshot_total', f'source="{source}"')
        lab.require(count is not None and count.is_integer() and count >= 0, 'Missing wallet snapshot evidence')
        counters['snapshot_' + source] = int(count)
    return counters


def verify_source(row, mode):
    fresh = row['delta']['snapshot_decoded']
    reused = row['delta']['snapshot_verified']
    lab.require(fresh >= 0 and reused >= 0 and fresh + reused >= row['delivered'], 'Unmatched wallet sources')
    if mode == 'decode':
        lab.require(reused == 0, 'Control reused a decoded snapshot')
    elif not row.get('stop') and row['delivered']:
        lab.require(reused > 0, 'No verified snapshot reached the wallet')
        if not row['delta']['retry'] and not row['delta']['dispatch_failed']:
            lab.require(reused >= row['delivered'] and fresh == 0, 'Unexplained repeated wallet decode')


def read_process(path):
    fields = {}
    for line in path.read_text(encoding='ascii', errors='replace').splitlines():
        key, _, value = line.partition(':')
        if key == 'Threads':
            fields['threads'] = int(value.strip())
        if key == 'VmRSS':
            size, unit = value.split()
            lab.require(unit == 'kB', 'Unexpected resident size unit')
            fields['rss_kib'] = int(size)
    lab.require(len(fields) == 2 and min(fields.values()) > 0, 'Missing JVM process counters')
    return fields


COMMIT_COUNTERS = b'''SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED),COUNT_STAR,SUM_TIMER_WAIT,
    (SELECT COALESCE(SUM(SUM_TIMER_WRITE),0) FROM performance_schema.file_summary_by_event_name
        WHERE EVENT_NAME IN ('wait/io/file/innodb/innodb_log_file','wait/io/file/sql/binlog')),
    (SELECT COALESCE(SUM(SUM_TIMER_MISC),0) FROM performance_schema.file_summary_by_event_name
        WHERE EVENT_NAME IN ('wait/io/file/innodb/innodb_log_file','wait/io/file/sql/binlog'))
    ,counters.*
    FROM performance_schema.events_statements_summary_global_by_event_name
    CROSS JOIN (SELECT
        MAX(IF(VARIABLE_NAME='Innodb_redo_log_current_lsn', VARIABLE_VALUE, NULL)) AS log_lsn,
        MAX(IF(VARIABLE_NAME='Innodb_redo_log_checkpoint_lsn', VARIABLE_VALUE, NULL)) AS checkpoint_lsn,
        MAX(IF(VARIABLE_NAME='Innodb_buffer_pool_pages_dirty', VARIABLE_VALUE, NULL)) AS dirty_pages,
        MAX(IF(VARIABLE_NAME='Innodb_data_written', VARIABLE_VALUE, NULL)) AS engine_written,
        MAX(IF(VARIABLE_NAME='Innodb_buffer_pool_wait_free', VARIABLE_VALUE, NULL)) AS wait_free,
        MAX(IF(VARIABLE_NAME='Innodb_log_waits', VARIABLE_VALUE, NULL)) AS log_waits
        FROM performance_schema.global_status
        WHERE VARIABLE_NAME IN ('Innodb_redo_log_current_lsn','Innodb_redo_log_checkpoint_lsn',
              'Innodb_buffer_pool_pages_dirty','Innodb_data_written','Innodb_buffer_pool_wait_free','Innodb_log_waits')
    ) AS counters WHERE EVENT_NAME='statement/sql/commit';\n'''


LOCK_FIELDS = ('bucket_reserve', 'bucket_confirm', 'bucket_rebalance', 'bucket_other',
               'template', 'issue', 'wallet', 'other')
LOCK_WAITS = b'''SELECT
    COUNT(IF(bucket AND LOCATE('SETISSUED=',stmt)>0,1,NULL)),
    COUNT(IF(bucket AND LOCATE('SETCONFIRMED=',stmt)>0,1,NULL)),
    COUNT(IF(bucket AND LOCATE('SETQUOTA=',stmt)>0,1,NULL)),
    COUNT(IF(bucket,1,NULL)),
    COUNT(IF(object_name='coupon_template',1,NULL)),
    COUNT(IF(object_name='coupon_claim_issue',1,NULL)),
    COUNT(IF(object_name='user_coupon',1,NULL)),COUNT(*)
    FROM (SELECT r.OBJECT_NAME AS object_name, r.OBJECT_NAME='coupon_template_bucket' AS bucket,
          UPPER(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(COALESCE(e.SQL_TEXT,''),CHAR(96),''),
              ' ',''),CHAR(10),''),CHAR(13),''),CHAR(9),'')) AS stmt
          FROM performance_schema.data_lock_waits w
          STRAIGHT_JOIN performance_schema.data_locks r
            ON r.ENGINE=w.ENGINE AND r.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
          LEFT JOIN performance_schema.events_statements_current e
            ON e.THREAD_ID=w.REQUESTING_THREAD_ID AND e.END_EVENT_ID IS NULL
          WHERE r.OBJECT_SCHEMA='mall_coupon' AND r.LOCK_TYPE='RECORD') AS waiting_rows;\n'''


def read_locks(client):
    begin = time.monotonic_ns()
    lab.require(client.stdin.write(LOCK_WAITS) == len(LOCK_WAITS), 'Lock sample interrupted')
    reply = receive_cohort(client.stdout, 4).strip().split('\t')
    lab.require(len(reply) == len(LOCK_FIELDS) and all(v.isascii() and v.isdigit() for v in reply),
                'Malformed lock sample')
    values = list(map(int, reply))
    values[-1] -= sum(values[3:-1])
    values[3] -= sum(values[:3])
    lab.require(min(values) >= 0, 'Overlapping lock categories')
    return dict(zip(LOCK_FIELDS, values)), round((time.monotonic_ns() - begin) / 1000000, 3)


def lock_profile(samples, start, end):
    points = [(stamp, item['locks']) for stamp, item in samples if start <= stamp < end and 'locks' in item]
    totals = dict.fromkeys(LOCK_FIELDS, 0)
    busy = []
    delays = []
    for stamp, (counts, elapsed) in points:
        delays.append(elapsed)
        if sum(counts.values()):
            busy.append(dict(at_ms=stamp - start, waits={k: v for k, v in counts.items() if v}))
            for name, count in counts.items():
                totals[name] += count
    return dict(samples=len(points), busy=len(busy), edges=totals, observations=busy,
                observation_ms=claims.quantiles(delays))


def read_commits(client):
    lab.require(client.poll() is None, 'MySQL counter connection exited')
    begin = time.monotonic_ns()
    lab.require(client.stdin.write(COMMIT_COUNTERS) == len(COMMIT_COUNTERS), 'MySQL observation interrupted')
    reply = receive_cohort(client.stdout, 4).strip().split('\t')
    lab.require(len(reply) == 11 and all(v.isascii() and v.isdigit() for v in reply), 'Malformed MySQL observation')
    return (*map(int, reply), round((time.monotonic_ns() - begin) / 1000000, 3))


def commit_intervals(samples, start, end):
    points = [v['commits'] for _, v in samples if 'commits' in v]
    result = []
    for a, b in zip(points, points[1:]):
        if a[0] >= end or b[0] <= start:
            continue
        lab.require(b[0] > a[0] and all(b[i] >= a[i] for i in range(1, 5)), 'MySQL observation reset')
        lab.require(b[5] >= b[6] and all(b[i] >= a[i] for i in (5, 6, 8, 9, 10)), 'InnoDB counter reset')
        count = b[1] - a[1]
        elapsed = (b[2] - a[2]) / 1e9
        result.append(dict(from_ms=a[0] - start, to_ms=b[0] - start, commits=count,
                           commit_ms=round(elapsed, 3), mean_ms=round(elapsed / count, 3) if count else None,
                           log_write_ms=round((b[3] - a[3]) / 1e9, 3), log_misc_ms=round((b[4] - a[4]) / 1e9, 3),
                           redo_bytes=b[5] - a[5], checkpoint_bytes=b[6] - a[6],
                           checkpoint_age_bytes=b[5] - b[6], dirty_pages=b[7], written_bytes=b[8] - a[8],
                           buffer_waits=b[9] - a[9], log_waits=b[10] - a[10], observation_ms=b[11]))
    return result


def observe(stop, path, processes=None, client=None):
    readings = []
    sample_at = 0
    while not stop.wait(.25):
        values = read_process(path)
        if processes:
            values.update(cpu=lab.cpu_ticks(), cores=profile.cpu_snapshot(processes))
        at = time.time_ns() // 1_000_000
        if client is not None:
            values['locks'] = read_locks(client)
        if client is not None and at >= sample_at:
            values['commits'] = read_commits(client)
            sample_at = at + 1000
        readings.append((at, values))
    return readings


def host_intervals(samples, start, end, servers):
    groups = {}
    for stamp, record in samples:
        if start <= stamp < end and 'cpu' in record:
            groups.setdefault((stamp - start) // 1000, []).append((stamp, record))
    result = []
    for second, values in sorted(groups.items()):
        if len(values) < 2:
            continue
        when, first = values[0]
        until, last = values[-1]
        cpu = lab.busy_pct(first['cpu'], last['cpu'])
        ratios = profile.cpu_breakdown(first['cpu'], last['cpu'])
        if not all('cpu' + i in cpu and 'cpu' + i in ratios for i in servers):
            continue
        busy = sum(cpu['cpu' + i] for i in servers) / len(servers)
        waiting = sum(ratios['cpu' + i]['iowait'] for i in servers) / len(servers)
        result.append(dict(second=second, span_ms=until - when, busy_pct=round(busy, 2),
                           iowait_pct=round(waiting, 2), cores=profile.core_delta(first['cores'], last['cores'])))
    return result


def summarize(samples, start, end):
    selected = [values for instant, values in samples if start <= instant < end]
    if not selected:
        return dict(samples=0)
    return dict(samples=len(selected),
                peak_threads=max(x['threads'] for x in selected),
                peak_rss_mib=round(max(x['rss_kib'] for x in selected) / 1024, 1))


class ThreadExperiment(claims.ClaimRunner):
    def __init__(self, stack, limit, snapshot=None, preflight=None, ahead=None, pacing=None, fast_batch=None):
        lab.require(fast_batch is None or ((fast_batch, limit) in ((64, 128), (64, 256), (128, 256))
                                           and pacing == 'tick'), 'Unsupported batch and thread limits')
        lab.require(pacing is None or (pacing in ('loop', 'tick') and not any((snapshot, preflight, ahead))),
                    'Conflicting client pacing comparison')
        self.pacing = pacing
        if pacing:
            preflight = 'combined'
        lab.require(ahead is None or (ahead in ('inline', 'ahead') and preflight is None and snapshot is None),
                    'Conflicting read experiments')
        if ahead:
            preflight = 'combined'
        self.ahead_mode = ahead
        lab.require(preflight is None or (preflight in ('separate', 'combined') and limit in (128, 256) and snapshot is None),
                    'Invalid wallet preflight comparison')
        lab.require(snapshot is None or (snapshot in ('decode', 'reuse') and limit == 256),
                    'Snapshot comparison requires 256 servlet workers')
        lab.require(limit in THREAD_LIMITS, 'Unsupported servlet budget')
        super().__init__(stack, 1, 2, False, 0, 75, None, 0, 'direct', direct_batch=fast_batch or 64,
                         wallet='prepared', ledger='prepared', lock_plan='both')
        self.preflight_mode = preflight
        self.snapshot_mode = snapshot
        self.servlet_limit = limit
        self.process_samples = []
        self.generator = None
        self.monitor = None
        self.data.update(variant=f'servlet-{limit}', servlet_limit=limit)

        if preflight:
            self.direct_rates = tuple(sorted((*claims.DIRECT_RATES, 2250, 2500)))
            self.data.update(variant='preflight-' + preflight, preflight_mode=preflight)
        if pacing:
            self.data.update(variant='pacing-' + pacing, pacing=pacing)
        if ahead:
            self.data.update(variant='overlap-' + ahead, ahead_mode=ahead)
        if snapshot:
            self.direct_rates = tuple(sorted((*claims.DIRECT_RATES, 2500)))
            self.data.update(variant='snapshot-' + snapshot, snapshot_mode=snapshot)

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if self.preflight_mode and service == 'coupon':
            options.append('--mall.coupon.issue.combined-preflight=' + str(self.preflight_mode == 'combined').lower())
            options.append('--mall.coupon.reconcile-bound-pages=true')
        if self.data.get('issuer_target') and service == 'coupon':
            options.append('--mall.coupon.issue.revocation-wait-us=' + str(self.data['revocation_wait_us']))
            if self.data.get('burst_only'):
                options.append(f'--server.tomcat.accept-count={claims.WIDE_CLIENT}')
                options.extend(['--server.tomcat.accesslog.enabled=true',
                                '--server.tomcat.accesslog.directory=' + str(self.directory),
                                '--server.tomcat.accesslog.rotate=false',
                                '--server.tomcat.accesslog.prefix=burst', '--server.tomcat.accesslog.suffix=.log',
                                '--server.tomcat.accesslog.pattern=%{X-Bench-Index}i %{begin:msec}t %{end:msec}t %s'])
            if 'issuer_collect_first' in self.data:
                options.append('--mall.coupon.issue.collect-first=' + str(self.data['issuer_collect_first']).lower())
            if 'issuer_local_session' in self.data:
                local = str(self.data['issuer_local_session']).lower()
                options.append('--spring.datasource.hikari.data-source-properties[useLocalSessionState]=' + local)
            if 'single_preflight' in self.data:
                options.append('--mall.coupon.issue.single-preflight=' + str(self.data['single_preflight']).lower())
            if 'issuer_fused' in self.data:
                options.append('--mall.coupon.issue.fused-bucket-preflight=' + str(self.data['issuer_fused']).lower())
            if 'issuer_keep_alive_requests' in self.data:
                options.append('--server.tomcat.max-keep-alive-requests=' + str(self.data['issuer_keep_alive_requests']))
            if 'combine_wallets' in self.data:
                options.append('--mall.coupon.issue.combine-wallets=' + str(self.data['combine_wallets']).lower())
            options.append(view_option(self.data['issuer_view']))
            options.append(producer_option(self.data['issuer_producer_ms']))
            options += routing_options(self.data['issuer_span'])
            options.append('--spring.kafka.producer.compression-type=' + self.data['issuer_codec'])
            options.append('--mall.coupon.issue.batch-wake-size=' + str(self.data['batch_wake_size']))
            options += [ISSUER_CACHE_FLAG, ISSUER_FETCH_FLAG, '--mall.coupon.issue.reuse-created-dispatch=true', '--mall.coupon.issue.async-first-send=true',
                        '--mall.coupon.issue.first-send-capacity=128', '--mall.coupon.issue.prepared-delivery-read=true']
        if self.ahead_mode == 'ahead' and service == 'coupon':
            options.append('--mall.coupon.issue.read-ahead=true')
        if self.snapshot_mode and service == 'coupon':
            options.append('--mall.coupon.issue.reuse-verified-snapshots=' + str(self.snapshot_mode == 'reuse').lower())
        return options

    def ready(self):
        if not super().ready() or not routing_ready(self.data.get('issuer_span', 0)):
            return False
        if self.data.get('burst_only') and 'listener_capacity' not in self.data:
            self.data['listener_capacity'] = listener_capacity(
                lab.execute(['ss', '-Hlnt']), lab.PORTS['coupon'], int(Path('/proc/sys/net/core/somaxconn').read_text()))
        return True

    def issuer_counters(self, coupon):
        counters = super().issuer_counters(coupon)
        if self.data.get('issuer_target'):
            wake = verify_issuer_fetch(coupon, self.data['batch_wake_size'])
            if self.data.get('issuer_comparison') in STRIPED_CONTROLS:
                self.data['observed_batch_wake_size'] = wake
            if 'single_preflight' in self.data:
                enabled, hits = single_measurement(coupon, self.data['single_preflight'])
                self.data['observed_single_preflight'] = enabled
                counters['single_hits'] = hits
            if 'issuer_fused' in self.data:
                counters.update(fused_counters(coupon, self.data['issuer_fused']))
            if 'issuer_collect_first' in self.data:
                actual = lab.value(coupon, 'mall_coupon_issue_batch_collect_first')
                lab.require(actual == int(self.data['issuer_collect_first']), 'Unexpected first request policy')
                self.data['observed_collect_first'] = bool(actual)
            counters.update(auth_counters(coupon, self.data['revocation_wait_us']))
            if 'combine_wallets' in self.data:
                counters.update(wallet_group_counters(coupon, self.data['combine_wallets']))
            counters.update(dispatch_counters(coupon, True))
            self.data['issuer_bound_producer_ms'] = verify_producer(coupon, self.data['issuer_producer_ms'])
            counters.update(publisher_counters(coupon))
            if self.data['buckets'] == 2:
                counters['fresh_views'] = fresh_views(coupon)
                counters.update(credit_counters(coupon, self.data['issuer_span']))
            counters['delivery_reads'] = delivery_reads(coupon)
        if self.preflight_mode:
            counters.update(preflight_counters(coupon, self.preflight_mode))
        if self.ahead_mode:
            counters.update(ahead_counters(coupon, self.ahead_mode))
        if self.snapshot_mode:
            counters.update(snapshot_counters(coupon, self.snapshot_mode))
        return counters

    def driver_environment(self):
        env = super().driver_environment()
        if self.pacing:
            env['CLAIM_PACING'] = self.pacing
        if self.data.get('issuer_comparison') in STRIPED_CONTROLS:
            env.update(CLAIM_CONNECTION_TRACE='true', ISSUER_CONTROL=self.data['issuer_comparison'])
        if self.data.get('issuer_comparison') == 'striped-buffer':
            env['CLAIM_BUYER_STORAGE'] = self.data['issuer_buyer_storage']
        if self.data.get('burst_only'):
            env['CLAIM_BURST'] = 'true'
        if self.data.get('template_count'):
            env['CLAIM_TEMPLATE_COUNT'] = str(self.data['template_count'])
        if self.data.get('combine_wallets'):
            env['CLAIM_COMBINE_WALLETS'] = 'true'
        return env

    def issue_session(self, first, rate, seconds):
        if self.generator is None:
            lab.check_host()
            command = ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-claims.cjs', '--session']
            self.generator = self.stack.enter_context(subprocess.Popen(
                command, env=self.driver_environment(), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0))
            self.stack.callback(stop_client, self.generator)
        lab.require(self.generator.poll() is None, 'Issuer client exited between cohorts')
        frame = f'{first} {rate} {seconds}\n'.encode('ascii')
        lab.require(self.generator.stdin.write(frame) == len(frame), 'Incomplete cohort command')
        return receive_cohort(self.generator.stdout, seconds + 25)

    def check_revocations(self):
        lab.check_host()
        wait = self.data['revocation_wait_us']
        before = auth_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'), wait)
        raw = lab.execute(['taskset', '-c', self.client, 'node', 'perf/chain/cloud-claims.cjs', '--check-revocations'],
                          self.driver_environment(), timeout=25)
        reply = json.loads(raw)
        template = int(reply['template'])
        lab.require(0 < template < 2**63, 'Missing identity probe template')
        self.drain(template, 8)
        after = auth_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'), wait)
        rows = self.sql(f"""
            SELECT i.user_id, i.claim_id FROM mall_coupon.coupon_claim_issue i
            JOIN mall_coupon.user_coupon w ON w.id=i.claim_id AND w.template_id=i.template_id AND w.user_id=i.user_id
            WHERE i.template_id={template} AND i.user_ordinal=1 AND i.retry_at IS NULL AND i.delivered_at IS NOT NULL
              AND i.request_key=CONCAT('issue-',i.user_id) AND w.status=0 AND w.order_id IS NULL
        """)
        totals = self.sql(f"""
            SELECT total, received, (SELECT COUNT(*) FROM mall_coupon.coupon_claim_issue WHERE template_id={template}),
                   (SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={template})
            FROM mall_coupon.coupon_template WHERE id={template}
        """)
        buckets = self.sql(f"""
            SELECT bucket_id,quota,issued,confirmed FROM mall_coupon.coupon_template_bucket
            WHERE template_id={template} ORDER BY bucket_id
        """)
        lab.require([list(map(int, line.split())) for line in buckets.splitlines()] == (
            [[0, 8, 4, 4], [1, 8, 4, 4]] if self.data['buckets'] == 2 else []), 'Revocation quota mismatch')
        prefix = 'coupon:{' + str(template) + '}:'
        projection = lab.execute(['docker', 'exec', self.redis, 'redis-cli', '--raw', 'EVAL',
                                  "return {redis.call('GET',KEYS[1]) or 'missing',redis.call('HLEN',KEYS[2])}", '2',
                                  prefix + 'stock', prefix + 'claims'])
        lab.require(projection.splitlines() == ['8', '8'], 'Revocation projection mismatch')
        return validate_revocations(reply, [tuple(map(int, row.split())) for row in rows.splitlines()],
                                    list(map(int, totals.split())), {k: after[k] - v for k, v in before.items()}, wait,
                                    self.admission_arm == 'async')

    def capture_profiles(self):
        super().capture_profiles()
        if self.data.get('issuer_target'):
            self.data['issuer_logs'] = observe_segments(self.name, self.data['issuer_codec'])
            self.phase('verify revoked and active claims')
            self.data['revocation_probe'] = self.check_revocations()
            self.save()
            if 'issuer_keep_alive_requests' in self.data:
                self.phase('verify Tomcat connector')
                probe = observe_keep_alive(self.apps['coupon'])
                self.data['keep_alive_probe'] = probe
                self.data['observed_keep_alive_requests'] = probe.get('requests')
                self.save()
                lab.require(probe['available'] and probe['requests'] == self.data['issuer_keep_alive_requests'],
                            'Unverified Tomcat keep-alive limit: ' + probe.get('reason', 'mismatch'))

    def commit_monitor(self):
        if not self.data.get('issuer_target'):
            return None
        if self.monitor is None:
            lab.check_host()
            command = ['mysql', '--no-defaults', '--protocol=TCP', '--host=127.0.0.1', f'--port={lab.MYSQL_PORT}',
                       '--user=root', '--batch', '--skip-column-names', '--unbuffered', '--connect-timeout=4']
            self.monitor = self.stack.enter_context(subprocess.Popen(
                command, env=os.environ | {'MYSQL_PWD': self.password}, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0))
            self.stack.callback(stop_client, self.monitor)
            read_commits(self.monitor)
        return self.monitor

    def issue_traffic(self, row, first, rate, seconds):
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            observer = pool.submit(observe, stop, Path('/proc') / str(self.pids['coupon']) / 'status',
                                   dict(self.pids) if self.data.get('issuer_target') else None, self.commit_monitor())
            before = observe_tcp() if self.pacing else {}
            try:
                raw = (self.issue_session(first, rate, seconds) if self.data.get('issuer_target')
                       else super().issue_traffic(row, first, rate, seconds))
                if self.data.get('issuer_comparison') == 'striped-buffer':
                    self.pending_client_frame = row, raw
            finally:
                stop.set()
                if self.pacing:
                    row['host_tcp_delta'] = tcp_delta(before, observe_tcp())
            readings = observer.result(timeout=5)
        self.process_samples = readings
        return raw

    def diagnostics(self):
        if getattr(self, 'pending_client_frame', None):
            row, raw = self.pending_client_frame
            self.pending_client_frame = None
            try:
                row['writes'] = json.loads(raw)['writes']
            except (ValueError, KeyError, TypeError):
                pass
        super().diagnostics()

    def audit_claims(self, row, first, driver, template):
        if self.data.get('issuer_comparison') == 'striped-buffer':
            self.pending_client_frame = None
            row['writes'] = driver['writes']
        passed = super().audit_claims(row, first, driver, template)
        if self.pacing:
            record_writes(row, driver, self.pacing)
        if passed and self.data.get('issuer_comparison') in STRIPED_CONTROLS:
            verify_connections(row, self.data.get('issuer_keep_alive_requests'))
            verify_client_diagnostics(row, self.data.get('issuer_buyer_storage'))
            if 'issuer_fused' in self.data:
                row['fused_preflight'] = verify_fused(row, self.data['issuer_fused'])
        if passed and row['rate'] == claims.BURST_TARGET and not row['failures']:
            row['connections'] = read_connection_log(self.directory, driver)
        if self.data.get('issuer_target'):
            if passed:
                row['http_boundary'] = http_boundary(row, driver['samples'])
                if not row['failures']:
                    verify_auth(row['delta'], row['accepted'], self.data['revocation_wait_us'], self.direct_batch,
                                self.admission_arm == 'async')
                    if 'combine_wallets' in self.data:
                        verify_wallet_groups(row['delta'], row['delivered'], self.data['combine_wallets'])
            evidence = row['writes']['boundary']
            lab.require(0 <= evidence['shortage'] <= evidence['polls'] <= evidence['rounds'], 'Invalid I/O polling evidence')
            lab.require(row['writes']['cohort'] == len(self.data['stages']) - 1, 'Unexpected issuer cohort')
            if passed and not row.get('stop'):
                groups = row['delta']['admission_count']
                if not row['failures']:
                    lab.require(0 <= row['delta']['admission_sum'] == row['accepted'] <= self.direct_batch * groups,
                                'Admission batch counts do not match candidate width')
                if self.data['buckets'] == 2:
                    if not row['failures']:
                        verify_views(row['delta'], self.data['issuer_view'], groups)
                    verify_routing(row['delta'], self.data['issuer_span'], row['delivered'])
                verify_dispatch(row, True)
                verify_publisher(row['delta'], row['accepted'])
                lab.require(row['delta']['delivery_reads'] >= row['delivered'], 'Unverified bound claim reads')
        if passed and self.preflight_mode:
            verify_preflight(row, self.preflight_mode)
            if 'single_preflight' in self.data:
                row['single_evidence'] = single_evidence(row, self.data['single_preflight'])
        if passed and self.ahead_mode == 'ahead':
            verify_ahead(row, self.direct_batch)
        if passed and self.snapshot_mode:
            verify_source(row, self.snapshot_mode)
        start = driver['epoch']
        end = start + row['seconds'] * 1000
        if driver['stop']:
            end = start + max((item[2] for item in driver['samples']), default=0)
        if self.data.get('issuer_target'):
            row['host_intervals'] = host_intervals(self.process_samples, start, end, self.servers.split(','))
            row['commit_intervals'] = commit_intervals(self.process_samples, start, end)
            row['lock_profile'] = lock_profile(self.process_samples, start, end)
            left, right = claims.sample_span(driver, row['seconds'])
            row['profile_range_ms'] = [left - start, right - start]
        row['process_envelope'] = summarize(self.process_samples, start, end)
        self.process_samples = []
        if passed and not row.get('stop'):
            lab.require(row['process_envelope']['samples'] >= row['seconds'] * 2, 'Missing process observations')
        return passed


def client_summary(data):
    if data['issuer_comparison'] != 'striped-buffer':
        return []
    lines = ['', f"Buyer storage {data['issuer_buyer_storage']}. The window includes client drain. "
             "GC overlap shows timing only. Event loop intervals include the 10 ms sampling period.",
             '', '| Stage | Buyers/s | Heap / external / RSS after preparation (MiB) | Window CPU cores | '
             'Main thread runnable ms | Loop P99 / max ms | Window GC count / total / max ms | '
             'Worst due / observed ms | GC overlap ms |',
             '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |']
    for row in data['stages']:
        sample = row.get('writes', {}).get('client_diagnostics')
        if not sample:
            continue
        try:
            verify_client_diagnostics(row, data['issuer_buyer_storage'])
        except RuntimeError:
            lines.append(f"| {row['kind']} | {row['rate']} | incomplete evidence | - | - | - | - | - | - |")
            continue
        memory = sample['memory_bytes']['after_prepare']
        sizes = ' / '.join(f'{memory[k] / 1024**2:.1f}' for k in ('heap_used', 'external', 'rss'))
        window = sample['window']
        gc = window['gc']
        loop = sample['event_loop']
        intervals = f"{loop['p99_ms']} / {loop['max_ms']}" if loop['samples'] else 'no samples'
        delay = sample['worst_delay']
        lines.append(f"| {row['kind']} | {row['rate']} | {sizes} | {row['client_cpu_cores']:.2f} | "
                     f"{window['main_runnable_ms']} | {intervals} | {gc['count']} / {gc['total_ms']} / {gc['max_ms']} | "
                     f"{delay['due_ms']} / {delay['observed_ms']} | {delay['gc_overlap_ms']} |")
    return lines


def publish_connections(data):
    destination = os.getenv('GITHUB_STEP_SUMMARY')
    if not destination or data.get('issuer_comparison') not in STRIPED_CONTROLS:
        return
    outcome = 'passed' if data.get('passed') is True else 'failed'
    lines = [f"### {data['issuer_comparison']} / {data['variant']} / target {outcome}",
             f"Observed early wake size {data.get('observed_batch_wake_size', 'unavailable')}."]
    if 'keep_alive_probe' in data:
        probe = data['keep_alive_probe']
        lines.append(f"Tomcat requests per connection requested {data['issuer_keep_alive_requests']}, "
                     f"observed {probe.get('requests', probe.get('reason'))}.")
    lines += ["Socket counts and peak writes per socket cover this cohort only. Close headers count successful responses.",
              "", "| Stage | Buyers/s | Within 500 ms from send / schedule / planned | Sockets | Peak writes/socket | "
              "Close headers | Fresh / reused writes | "
              "Fresh per 1000 writes | Fresh / reused write P99 µs |",
              "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for row in data['stages']:
        if not row.get('audited'):
            continue
        writes = row['writes']
        trace = writes['turnover']
        fresh, reused = (writes['connections'][k]['count'] for k in ('fresh', 'reused'))
        turnover = round(fresh * 1000 / writes['observed'], 2) if writes['observed'] else '-'
        p99 = [trace[k + '_p99_us'] if trace[k + '_p99_us'] is not None else '-' for k in ('fresh', 'reused')]
        lines.append(f"| {row['kind']} | {row['rate']} | {row['within_500ms']} / {row['scheduled_within_500ms']} "
                     f"/ {row['planned']} | {trace['sockets']} | {trace['max_writes_per_socket']} | "
                     f"{trace['close_headers']} | {fresh} / {reused} | {turnover} | {p99[0]} / {p99[1]} |")
    lines.extend(client_summary(data))
    with Path(destination).open('a', encoding='utf8') as report:
        report.write('\n'.join(lines) + '\n\n')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--threads', type=int, choices=THREAD_LIMITS, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--snapshot', choices=('decode', 'reuse'))
    mode.add_argument('--preflight', choices=('separate', 'combined'))
    mode.add_argument('--overlap', choices=('inline', 'ahead'))
    mode.add_argument('--pacing', choices=('loop', 'tick'))
    mode.add_argument('--fast-target', type=int, choices=(*FAST_TARGETS, claims.BURST_TARGET))
    parser.add_argument('--fast-batch', type=int, choices=(64, 128))
    parser.add_argument('--fast-wait-ms', type=int, choices=(0, 12), default=0)
    parser.add_argument('--async-burst', action='store_true')
    args = parser.parse_args()
    if args.async_burst and args.fast_target != claims.BURST_TARGET:
        parser.error('Async burst not selected')
    if args.threads == 128 and not args.fast_target:
        parser.error('The narrow issuer profile requires a separate fast target')
    if args.fast_batch and not args.fast_target:
        parser.error('Fast width requires an isolated target')
    if args.fast_wait_ms and not args.fast_target:
        parser.error('A batch wait comparison requires a fast target')
    lab.check_host()
    with ExitStack() as stack:
        pacing = 'tick' if args.fast_target else args.pacing
        batch = admission_width(args.fast_batch or 64, args.threads) if args.fast_target else None
        runner = ThreadExperiment(stack, args.threads, args.snapshot, args.preflight, args.overlap, pacing, batch)
        if args.fast_target:
            configure_target(runner, args.fast_target, args.fast_wait_ms)
            if args.async_burst:
                enable_async_burst(runner)
        try:
            runner.run()
            if args.fast_target:
                require_target(runner.data, args.fast_target)
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Thread comparison stopped during', runner.data['phase'], type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            claims.publish_summary(runner.data)
            publish_connections(runner.data)


if __name__ == '__main__':
    main()
