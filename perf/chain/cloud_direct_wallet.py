import hashlib
import json
import math
import os
import re
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path
from statistics import median

import cloud_checkout as lab
import cloud_claims as claims
import cloud_issuer_threads as issuer
import cloud_profile as profile
from cloud_checkout import require


PLAN = (('warmup', 10, 30), ('probe', 200, 30), ('probe', 600, 30), ('probe', 1000, 30),
        ('probe', 1600, 30), ('repeat', 1600, 60))
CEILING_PLAN = (*PLAN, ('probe', 2000, 30), ('probe', 3000, 30), ('repeat', 3000, 60),
                ('probe', 4000, 30), ('repeat', 4000, 60))
STEADY_PLAN = (*CEILING_PLAN[:7], ('repeat', 2000, 60), *CEILING_PLAN[7:])
ARMS = ('async', 'direct')
FILL_ARMS = ('direct', 'collected')
FILL_SUITES = ('component-wallet-fill', 'component-wallet-fill-reverse')
CEILING_SUITE = 'component-wallet-ceiling'
AUTH_ARMS = ('waiting', 'plain')
AUTH_SUITES = ('component-wallet-auth', 'component-wallet-auth-reverse')
SAMPLE = 808000000
OUTPUT = lab.ROOT / 'target'


BURST_SUITE = 'component-wallet-burst'
BURST_RATES = (2000, 3000, 4000, 5000, 6000, 8000, 10000)


def burst_rate():
    if os.environ.get('SUITE') != BURST_SUITE:
        return None
    value = os.environ.get('WALLET_RATE')
    require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch' and value in {str(n) for n in BURST_RATES},
            'A manual wallet rate is required')
    return int(value)


def wallet_plan(steady, ceiling):
    rate = burst_rate()
    if rate is not None:
        require(steady and ceiling, 'Fixed rate requires the isolated direct listener')
        return (('warmup', 600, 15), ('ready', 600, 15), ('probe', rate, 30 if rate <= 8000 else 15))
    return STEADY_PLAN if steady else CEILING_PLAN if ceiling else PLAN


def may_continue(row):
    if row['qualified']:
        return True
    return (row['kind'] == 'warmup' and row['audited'] and not row['stop'] and not row['failures']
            and row['wallet_rows'] == row['observed_delivered'] == row['launched'] == row['planned']
            and not row['sustained_growth'] and row['drain_ms'] <= 1000 and row['delay_ms'] <= 100
            and row['writes']['observed'] == row['planned'] and not row['writes']['past_end'])


def backlog_profile(middle):
    width = len(middle) // 3
    require(width >= 3 and len(middle) == 3 * width, 'Expected three equal observation periods')
    sent = sum(t['sent'] for t in middle)
    diff = [t['sent'] - t['delivered'] - t['failures'] for t in middle]
    streak = longest = 0
    for change in diff:
        streak = streak + 1 if change > 0 else 0
        longest = max(longest, streak)
    net = sum(diff)
    levels = [t['outstanding'] for t in middle]
    bands = [levels[i:i + width] for i in range(0, len(levels), width)]
    typical = [median(band) for band in bands]
    noise = median([abs(level - center) for band, center in zip(bands, typical) for level in band])
    rising = typical[0] < typical[1] < typical[2] and typical[2] - typical[0] > max(1, noise)
    high_tail = min(levels[-3:]) > typical[0] + max(1, 2 * noise)
    step = typical[2] - typical[0] > max(1, 2 * noise) and high_tail
    hard = net * 20 > sent
    legacy = net > 0 and (longest >= 3 or hard)
    growing = hard or rising or step or (high_tail and longest >= 3)
    return dict(net=net, longest=longest, legacy=legacy, medians=typical, noise=noise, hard=hard,
                rising=rising, step=step, high_tail=high_tail, growing=growing)


def check_socket_counts(row):
    writes = row['writes']
    pool = writes.get('pool')
    if row['kind'] != 'probe':
        require(pool is None, 'Unexpected pool during startup')
        return
    require(pool and pool['requested'] == claims.WIDE_CLIENT and math.isfinite(pool['setup_ms'])
            and pool['setup_ms'] >= 0 and all(type(pool[k]) is int and pool[k] >= 0
            for k in ('used', 'unused', 'expired', 'cold', 'reused', 'free'))
            and pool['used'] + pool['unused'] + pool['expired'] == pool['requested']
            and pool['used'] + pool['cold'] == writes['connections']['fresh']['count']
            and pool['reused'] == writes['connections']['reused']['count']
            and pool['used'] + pool['cold'] + pool['reused'] == writes['observed'],
            'Unmatched preconnected socket counts')


def burst_report(data):
    print('wallet-scope', json.dumps({k: data[k] for k in (
        'run_id', 'run_attempt', 'issuer_target', 'cpus', 'cpu_set', 'durability', 'buckets', 'direct_batch',
        'servlet_limit', 'inflight_limit', 'guards', 'verified_issuance_logs', 'passed')}), flush=True)
    for row in data['stages']:
        delta = row['delta']
        writes = row['writes']
        commits = row['commit_intervals']
        n = sum(t['commits'] for t in commits)
        stats = dict(summary(row), **{k: row[k] for k in (
            'audited', 'peak', 'delay_ms', 'stop_at', 'cores', 'client_cpu_cores', 'host_tcp_delta', 'backlog',
            'commits', 'inventory', 'redis', 'durable_without_response', 'timeline', 'sustained_growth', 'longest_growth')})
        stats.update(pool=writes.get('pool'), boundary=writes.get('boundary'),
            elapsed_ms=row['elapsed_ms'], delivered_before_stop=row['delivered_before_stop'],
            client=writes['client_diagnostics'], socket={k: writes[k] for k in (
            'early', 'observed', 'past_end', 'max_delay_us', 'end_margin_us', 'connections')},
            db_commit_ms=round(sum(t['commit_ms'] for t in commits) / n, 3) if n else None,
            counts={k: delta[k] for k in ('accepted', 'delivered', 'direct_rows', 'direct_batches',
                    'ledger_inserts', 'fetch_records', 'conflict', 'sentinel_rejected', 'admission_overflow',
                    'Innodb_row_lock_waits', 'Innodb_log_waits', 'Innodb_buffer_pool_wait_free')})
        print('wallet-window', json.dumps(stats, separators=(',', ':'), allow_nan=False), flush=True)


def selected_arms():
    suite = os.environ.get('SUITE')
    if suite in (CEILING_SUITE, BURST_SUITE):
        return ('ceiling',)
    if suite in AUTH_SUITES:
        require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Wallet auth requires a manual workflow')
        return AUTH_ARMS if suite == AUTH_SUITES[0] else AUTH_ARMS[::-1]
    return FILL_ARMS if suite in FILL_SUITES else ARMS


def identity(value):
    require(isinstance(value, str) and re.fullmatch('[1-9][0-9]{0,18}', value)
            and int(value) < 2**63, 'Invalid coupon identifier')
    return int(value)


def receipt_map(samples, first):
    result = {}
    for i, (buyer, sent, end, receipt) in enumerate(samples):
        require(buyer == first + i and 0 <= sent <= end and math.isfinite(end), 'Invalid buyer or HTTP clock')
        if receipt is not None:
            result[buyer] = identity(receipt)
    require(len(set(result.values())) == len(result), 'Duplicate coupon across buyers')
    return result


def summarize(row, driver, first):
    rate, seconds = row['rate'], row['seconds']
    samples = driver['samples']
    recipients = receipt_map(samples, first)
    total, sent = row['planned'], len(samples)
    require(0 < sent <= total and len(recipients) + sum(driver['failures'].values()) == sent
            and driver['client_limit'] == claims.WIDE_CLIENT and 0 < driver['peak'] <= claims.WIDE_CLIENT
            and driver['port'] == lab.PORTS['coupon'] and driver['quota_headers'] == 0,
            'Unmatched arrivals, client capacity or admission')
    issuer.record_writes(row, driver, 'tick')
    calls, posts, polls = (driver[key + '_bins'] for key in ('http', 'post', 'poll'))
    require(len(calls) == len(posts) == len(polls) >= seconds
            and all(type(v) is int and v >= 0 for bins in (calls, posts, polls) for v in bins)
            and all(x == y + z for x, y, z in zip(calls, posts, polls))
            and sum(calls) == driver['http_calls'] == sent + driver['polls']
            and sum(posts) == sent and sum(polls) == driver['polls']
            and 0 <= driver['pending'] <= sent and driver['polls'] <= driver['pending'] * 6,
            'HTTP calls and poll counts differ')
    actual, scheduled = [], []
    timeline = [dict(second=i, sent=0, delivered=0, failures=0, http=calls[i]) for i in range(len(calls))]
    for i, (_, begin, end, receipt) in enumerate(samples):
        require(i * 1000 / rate <= begin + .001 and begin < seconds * 1000 and end < (len(calls) + 1) * 1000,
                'Request outside schedule')
        if int(end / 1000) == len(timeline):
            timeline.append(dict(second=len(timeline), sent=0, delivered=0, failures=0, http=0))
        timeline[int(begin / 1000)]['sent'] += 1
        timeline[int(end / 1000)]['delivered' if receipt else 'failures'] += 1
        if receipt:
            actual.append(end - begin)
            scheduled.append(end - i * 1000 / rate)
    outstanding = 0
    for item in timeline:
        outstanding += item['sent'] - item['delivered'] - item['failures']
        require(0 <= outstanding <= driver['peak'], 'Impossible outstanding buyers')
        item['outstanding'] = outstanding
    require(not outstanding, 'Incomplete HTTP drain')
    middle = timeline[5:seconds - 1]
    profile = backlog_profile(middle)
    halted = (driver['stop_at'] or {}).get('observed_ms')
    last = max(s[2] for s in samples)
    row.update(elapsed_ms=round(max(last, halted or 0), 3),
               delivered_before_stop=sum(s[3] is not None and s[2] <= halted for s in samples) if halted else None)
    elapsed = max(seconds * 1000, last)
    complete = sent == len(recipients) == total and not driver['stop'] and not driver['failures']
    row.update(launched=sent, observed_delivered=len(actual), timeline=timeline,
               delivered_ms=claims.quantiles(actual), scheduled_ms=claims.quantiles(scheduled),
               within_500ms=sum(t <= 500 for t in actual), scheduled_within_500ms=sum(t <= 500 for t in scheduled),
               drain_ms=round(elapsed - seconds * 1000, 3) if complete else None,
               backlog=profile if complete else None, net_backlog=profile['net'] if complete else None,
               sustained_growth=profile['growing'] if complete else None,
               longest_growth=profile['longest'] if complete else None,
               http_qps=round(sum(calls[5:seconds - 1]) / len(middle), 3) if complete else None,
               delivered_tps=round(sum(t['delivered'] for t in middle) / len(middle), 3) if complete else None,
               including_tail_tps=round(sent * 1000 / elapsed, 3) if complete else None)
    row.update({k: driver[k] for k in ('pending', 'polls', 'http_calls', 'peak', 'delay_ms', 'stop',
                                      'stop_at', 'failures', 'client_cpu_cores')})
    return recipients


def verify_accounts(direct, total, expected, actual, inventory, buckets, redis):
    n = len(actual)
    require(len(dict(actual)) == len(set(actual.values())) == n and n <= total
            and all(actual.get(buyer) == claim for buyer, claim in expected.items()), 'Wrong wallet owner or receipt ID')
    require(not buckets and inventory == [total, n, 0 if direct else n, n], 'Unbalanced template or issuance rows')
    require(redis == ([str(total), '0', '0'] if direct else [str(total - n), str(n), '0']),
            'Unbalanced reservations or stale holds')


def qualified(row):
    return (row['audited'] and row['planned'] == row['launched'] == row['observed_delivered'] == row['wallet_rows']
            and not row['stop'] and not row['failures'] and row['delay_ms'] <= 100
            and row['writes']['observed'] == row['planned'] and not row['writes']['past_end']
            and min(row['within_500ms'], row['scheduled_within_500ms']) * 100 >= row['planned'] * 99
            and row['drain_ms'] <= 1000 and not row['sustained_growth'])


def verify_auth(delta, lo, hi):
    checks = delta['auth_checks']
    require(lo <= checks == delta['jwt_checks'] == delta['auth_keys'] <= hi
            and 0 < delta['auth_calls'] <= checks <= delta['auth_calls'] * 16,
            'Missing authentication or revocation checks')


def verify_probe_auth(delta, direct):
    verify_auth(delta, 28, 28 if direct else 32)


def verify_measurements(row, direct):
    delta = row['delta']
    n = row['wallet_rows']
    require(delta['accepted'] == delta['delivered'] == n
            and not any(delta[k] for k in ('conflict', 'dispatch_failed', 'cleanup_failed', 'shard_failed',
                                          'reconcile_pages', 'sentinel_rejected', 'admission_overflow')),
            'Invalid issuance counters or unexpected interference')
    claims.verify_wakes(delta)
    if not row['failures']:
        posts = row['launched']
        verify_auth(delta, posts, posts if direct else 2 * posts)
        require(delta['admission_sum'] == n and 0 < delta['admission_count'] <= n <= 64 * delta['admission_count']
                and not delta['admission_timeout'], 'Admission batches lost requests')
    if direct:
        require(not row['pending'] and not row['polls'] and delta['direct_rows'] == n
                and not delta['direct_eviction_failures'] and 0 <= delta['direct_batches'] <= n
                and n <= 64 * delta['direct_batches']
                and not any(delta[k] for k in ('fetch_records', 'delivery_sum', 'ledger_inserts', 'dispatch_created',
                                              'dispatch_decoded', 'publisher_queued', 'publisher_inline',
                                              'snapshot_verified', 'snapshot_decoded')),
                'Direct path used asynchronous delivery or missed committed wallets')
    else:
        require(delta['ledger_inserts'] >= n and delta['wallet_bound'] >= n and delta['fetch_records'] >= n
                and delta['delivery_sum'] >= n, 'Missing asynchronous ledger, Kafka or wallet evidence')
        if not row['failures']:
            issuer.verify_publisher(delta, n)
            issuer.verify_dispatch(row, True)
            issuer.verify_source(dict(row, delivered=n), 'reuse')
    statements = row['sql']
    inserts = statements.get('mall_coupon:INSERT:user_coupon', {}).get('count', 0)
    commits = statements.get('mall_coupon:COMMIT:other', {}).get('count', 0)
    require(not n or min(inserts, commits) > 0, 'Missing tracked wallet SQL')
    row.update(commits=commits, wallet_inserts=inserts,
               tracked_sql=sum(t['count'] for t in statements.values()),
               commits_per_1000=round(1000 * commits / n, 3) if n else None)


def admission_summary(row, collected):
    counts = row['delta']
    batches, requests, waits = (counts[k] for k in ('admission_count', 'admission_sum', 'admission_linger'))
    require(all(n >= 0 and n == int(n) for n in (batches, requests, waits))
            and batches <= requests <= 64 * batches and waits <= batches, 'Invalid admission batch or wait counts')
    if collected and row['kind'] == 'warmup' and not row['stop'] and not row['failures']:
        require(waits > 0, 'Collected warmup did not wait for followers')
    return dict(admission_batches=batches, admission_requests=requests, admission_waits=waits,
                admission_wait_targets=counts['linger_target'], admission_wait_deadlines=counts['linger_deadline'],
                admission_wait_interruptions=counts['linger_interrupted'],
                requests_per_admission_batch=round(requests / batches, 3) if batches else None,
                waits_per_admission_batch=round(waits / batches, 3) if batches else None)


def connection_summary(writes, index):
    require(type(writes.get('cohort')) is int and writes['cohort'] == index,
            'Unexpected wallet session cohort')
    counts = {f'idle_{phase}': writes.get(f'idle_{phase}') for phase in ('before', 'after')}
    counts.update({key: writes.get('connections', {}).get(key, {}).get('count') for key in ('fresh', 'reused')})
    require(all(type(n) is int and n >= 0 for n in counts.values())
            and counts['fresh'] + counts['reused'] == writes['observed'], 'Invalid wallet session connection evidence')
    return counts


def steady_profile(samples, driver, seconds, servers):
    start = driver['epoch']
    elapsed = seconds * 1000
    if driver['stop']:
        elapsed = max(max(item[2] for item in driver['samples']),
                      (driver['stop_at'] or {}).get('observed_ms', 0))
    end = start + elapsed
    return dict(observation_epoch=start, observation_duration_ms=elapsed,
                host_intervals=issuer.host_intervals(samples, start, end, servers),
                commit_intervals=issuer.commit_intervals(samples, start, end),
                lock_profile=issuer.lock_profile(samples, start, end))


class WalletTrial(issuer.ThreadExperiment):
    def __init__(self, stack, arm):
        arms = selected_arms()
        require(arm in arms, 'Unsupported wallet arm')
        self.steady = arm == 'ceiling'
        self.burst = burst_rate()
        self.auth = 'plain' if self.steady else arm if arm in AUTH_ARMS else None
        self.ceiling = self.steady or self.auth is not None
        if self.steady:
            require(not lab.SECOND_STACK and os.environ.get('CHECKOUT_SECOND_STACK', 'false') == 'false',
                    'Wallet ceiling requires the first isolated stack')
        elif self.auth:
            second_stack = arm == arms[1]
            require(lab.SECOND_STACK is second_stack
                    and os.environ.get('CHECKOUT_SECOND_STACK') == str(second_stack).lower(),
                    'Wallet auth requires its assigned isolated stack')
        super().__init__(stack, 128, pacing='tick', fast_batch=64)
        self.direct = arm != 'async'
        self.collected = arm == 'collected'
        self.profiling = False
        self.snapshot_mode = 'reuse'
        self.data.update(arm=arm, variant='wallet-' + ('direct' if arm == 'ceiling' else arm), await_delivery=True,
                         run_id=os.environ['GITHUB_RUN_ID'], run_attempt=os.environ['GITHUB_RUN_ATTEMPT'],
                         single_host=hashlib.sha256(Path('/proc/sys/kernel/random/boot_id').read_bytes()
                                                    + os.environ['GITHUB_RUN_ID'].encode()).hexdigest(),
                         issuer_target=self.burst or (4000 if self.ceiling else 1600), linger_ms=12, batch_wake_size=8, revocation_wait_us=1000,
                         issuer_initial_mib=384, issuer_redo_mib=512, issuer_codec='lz4', issuer_view=False,
                         issuer_span=0, issuer_producer_ms=issuer.ISSUER_PRODUCER_WAIT,
                         issue_fetch_min_bytes=issuer.ISSUER_FETCH_MIN_BYTES, snapshot_mode=self.snapshot_mode,
                         reconcile_initial_ms=3600000, receipt_clock='client_delivered')
        if self.ceiling:
            self.data['client_mode'] = 'shared'
        if self.auth:
            self.data['auth'] = self.auth

    def save(self):
        OUTPUT.mkdir(parents=True, exist_ok=True)
        (OUTPUT / (self.data['variant'] + '.json')).write_text(json.dumps(self.data, allow_nan=False), encoding='utf8')

    def service_environment(self, service):
        return super().service_environment(service) | {k: os.environ[k] for k in ('RUNNER_OS', 'RUNNER_ENVIRONMENT', 'GITHUB_ACTIONS')}

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if service == 'coupon':
            options.append('--mall.coupon.reconcile-initial-delay-ms=3600000')
            if self.direct:
                options[options.index('--spring.profiles.active=dev')] = '--spring.profiles.active=dev,direct-wallet-trial'
            if self.collected:
                options.append('--mall.coupon.issue.collect-first=true')
        return options

    def issuer_counters(self, coupon):
        counts = super().issuer_counters(coupon)
        require(lab.value(coupon, 'mall_coupon_issue_batch_limit') == self.direct_batch
                and lab.value(coupon, 'mall_coupon_issue_receipt_grace_percent') == 0,
                'Mismatch in batch or response-wait configuration')
        collect_first = lab.value(coupon, 'mall_coupon_issue_batch_collect_first')
        require(collect_first == int(self.collected), 'Unexpected first request collection policy')
        self.data['observed_collect_first'] = bool(collect_first)
        for key in ('rows', 'batches', 'eviction_failures'):
            metric = lab.value(coupon, 'mall_coupon_direct_wallet_' + key + '_total')
            if self.direct:
                require(metric is not None and metric >= 0 and metric.is_integer(), 'Missing direct wallet metric')
                counts['direct_' + key] = int(metric)
            else:
                require(metric is None, 'Direct wallet active in async control')
        return counts

    def client_environment(self):
        env = self.driver_environment() | dict(RUNNER_OS=os.environ['RUNNER_OS'],
                                               WALLET_ARM='direct' if self.direct else 'async')
        if self.ceiling:
            env['WALLET_CEILING'] = 'true'
        if self.auth:
            env.update(WALLET_AUTH=self.auth, CHECKOUT_SECOND_STACK=str(lab.SECOND_STACK).lower())
        if self.steady:
            env['WALLET_STEADY'] = 'true'
        if self.burst:
            env['WALLET_BURST_RATE'] = str(self.burst)
        return env

    def invoke(self, *args):
        lab.check_host()
        return json.loads(lab.execute(['taskset', '-c', self.client, 'node', 'perf/chain/cloud-direct-wallet.cjs',
                                       *map(str, args)], self.client_environment(), timeout=110))

    def issue_session(self, first, rate, seconds):
        require(self.ceiling, 'Wallet session requires the ceiling trial')
        if self.generator is None:
            lab.check_host()
            options = ['--expose-gc', '--max-semi-space-size=32'] if self.burst else []
            command = ['taskset', '-c', self.client, 'node', *options, 'perf/chain/cloud-direct-wallet.cjs', '--session']
            self.generator = self.stack.enter_context(subprocess.Popen(
                command, env=self.client_environment(), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0))
            self.stack.callback(issuer.stop_client, self.generator)
        result = super().issue_session(first, rate, seconds)
        require(self.generator.poll() is None, 'Wallet session exited after its cohort')
        return result

    def verify_template(self, raw_id, total, expected, first, launched, drained=False):
        template = identity(raw_id)
        if not self.direct and not drained:
            self.drain(template, len(expected))
        rows, inventory, buckets, redis = self.template_evidence(template)
        if self.direct:
            require(not rows, 'Issue ledger unexpectedly joined direct wallets')
            require(self.sql(f'SELECT direct_wallet FROM mall_coupon.coupon_template WHERE id={template}') == '1',
                    'Trial template was not eligible for direct issuance')
            sql = f"""SELECT user_id,id FROM mall_coupon.user_coupon WHERE template_id={template}
                      AND request_key=CONCAT('issue-',user_id) AND status=0 AND order_id IS NULL
                      AND expire_time>NOW() AND discount_value=0.10 AND type=1 AND target=0"""
            rows = [list(map(int, row.split())) for row in self.sql(sql).splitlines()]
        actual = {r[0]: r[1] for r in rows}
        require(len(actual) == len(rows) and all(first <= buyer < first + launched for buyer in actual),
                'Duplicate wallet or unexpected buyer')
        verify_accounts(self.direct, total, expected, actual, inventory, buckets, redis)
        return dict(wallet_rows=len(actual), inventory=inventory, redis=redis, buckets=buckets,
                    durable_without_response=len(actual) - len(expected))

    def probe(self):
        self.phase('replay, limit, ownership and token revocation')
        before = issuer.auth_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'), 1000)
        result = self.invoke('--probe')
        require(result['buyer'] == SAMPLE and all(result[k] is True for k in ('same_key', 'limit', 'replay', 'isolated')),
                'Invalid receipt probe')
        replay = self.verify_template(result['template'], 2, {SAMPLE: identity(result['claimId'])}, SAMPLE, 1)
        revoked = result['revocation']
        require(result['template'] != revoked['template'] and len(revoked['claims']) == 16,
                'Invalid revocation cohort')
        expected = {issuer.REVOCATION_FIRST + j: identity(token) for j, token in enumerate(revoked['claims'])
                    if token is not None}
        require(set(expected) == {issuer.REVOCATION_FIRST + j for j in range(16) if j % 4 in (0, 3)},
                'Revoked token was accepted or active buyer was rejected')
        tokens = self.verify_template(revoked['template'], 16, expected, issuer.REVOCATION_FIRST, 16)
        after = issuer.auth_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'), 1000)
        delta = {k: v - before[k] for k, v in after.items()}
        verify_probe_auth(delta, self.direct)
        require(tokens['wallet_rows'] == 8 and replay['wallet_rows'] == 1, 'Rejected buyers acquired vouchers')
        self.data['probe'] = dict(replay=replay, revocation=tokens, checks=delta['jwt_checks'], denied=8, denied_replays=8)
        if self.auth:
            self.data['probe']['auth_delta'] = delta

    def measure(self, index, kind, rate, seconds):
        first = 800000000 + claims.SLOT_STRIDE * index
        self.phase(f'{kind} {rate}/s for {seconds}s')
        row = dict(kind=kind, rate=rate, seconds=seconds, planned=rate * seconds, audited=False, qualified=False)
        self.data['stages'].append(row)
        self.save()
        before, timers, queries, _, _ = self.metrics()
        row['admission_before'] = self.admission
        cpu, processes = lab.cpu_ticks(), profile.cpu_snapshot(self.pids)
        if self.steady:
            driver = json.loads(self.issue_traffic(row, first, rate, seconds))
        elif self.ceiling:
            driver = json.loads(self.issue_session(first, rate, seconds))
        else:
            driver = self.invoke(first, rate, seconds)
        row.update(cpu_detail=profile.cpu_breakdown(cpu, lab.cpu_ticks()),
                   cores=profile.core_delta(processes, profile.cpu_snapshot(self.pids)))
        recipients = summarize(row, driver, first)
        if self.ceiling:
            row['client_connections'] = connection_summary(row['writes'], index)
        if self.steady:
            issuer.verify_client_diagnostics(row, 'buffer' if self.burst else 'array')
            row.update(steady_profile(self.process_samples, driver, seconds, self.servers.split(',')))
        self.save()
        if row['stop'] or row['failures']:
            time.sleep(3)
        if not self.direct:
            self.drain(identity(driver['template']), len(recipients))
        after, finish, final, _, _ = self.metrics()
        row.update(self.verify_template(driver['template'], row['planned'], recipients, first, row['launched'], drained=True))
        row['admission_after'] = self.admission
        row['timers'] = profile.timer_delta(timers, finish)
        row['sql'] = profile.statement_delta(queries, final)
        row['delta'] = {k: round(after[k] - v, 3) for k, v in before.items() if v is not None and after[k] is not None}
        verify_measurements(row, self.direct)
        if self.auth:
            row['auth'] = self.auth
        row.update(admission_summary(row, self.collected))
        row['audited'] = True
        row['qualified'] = qualified(row)
        self.save()
        print(json.dumps(summary(row)), flush=True)
        return row['qualified']

    def run(self):
        self.phase('wallet listeners')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        if self.direct:
            self.sql((lab.ROOT / 'perf/chain/direct-wallet.sql').read_text(encoding='utf8'))
            require(self.sql("SELECT id,direct_wallet FROM mall_coupon.coupon_template ORDER BY id") == '1001\t0\n1002\t0'
                    and self.sql("SELECT COLUMN_DEFAULT FROM information_schema.columns WHERE table_schema='mall_coupon' "
                                 "AND table_name='coupon_template' AND column_name='direct_wallet'") == '1',
                    'Existing templates or direct trial default changed')
        self.launch()
        self.probe()
        plan = wallet_plan(self.steady, self.ceiling)
        for index, step in enumerate(plan):
            passed = self.measure(index, *step)
            row = self.data['stages'][-1]
            if not passed and (index or not may_continue(row)):
                break
        self.phase('verify issuer logs')
        if self.direct:
            for node in (1, 2, 3):
                require(not lab.execute(['docker', 'exec', self.name + '-' + str(node), 'sh', '-ec', issuer.ISSUER_LOG_STATS]),
                        'Direct grant sent Kafka issuance records')
        else:
            self.data['issuer_logs'] = issuer.observe_segments(self.name, 'lz4')
        self.data['verified_issuance_logs'] = True
        rows = self.data['stages']
        self.data['passed'] = len(rows) == len(plan) and all(x['qualified'] for x in rows[1:])
        self.phase('finished')


def summary(row):
    subset = ('kind', 'rate', 'seconds', 'planned', 'launched', 'observed_delivered', 'wallet_rows',
              'http_qps', 'delivered_tps', 'including_tail_tps', 'delivered_ms', 'scheduled_ms', 'within_500ms',
              'scheduled_within_500ms', 'drain_ms', 'net_backlog', 'pending', 'polls', 'stop', 'failures',
              'wallet_inserts', 'commits_per_1000', 'tracked_sql', 'qualified')
    result = {k: row[k] for k in subset}
    result.update(admission_summary(row, False))
    if 'client_connections' in row:
        result['client_connections'] = row['client_connections']
    if 'auth' in row:
        result.update(posts=row['launched'], http_calls=row['http_calls'],
                      **{k: row['delta'][k] for k in ('auth_checks', 'jwt_checks', 'auth_keys', 'auth_calls')})
    result['row_lock_ms'] = row['delta']['Innodb_row_lock_time']
    return result


def verify_arm(data, arm):
    steady = arm == 'ceiling'
    auth = 'plain' if steady else arm if arm in AUTH_ARMS else None
    ceiling = steady or auth is not None
    if steady:
        require(data['second_stack'] is False and data['client_mode'] == 'shared' and data['auth'] == auth,
                'Wrong stack or client mode for wallet ceiling')
    elif auth:
        require(data['auth'] == auth and data['client_mode'] == 'shared'
                and data['second_stack'] is (auth == selected_arms()[1]), 'Wrong stack or client mode for wallet auth')
    require(data['arm'] == arm and data['phase'] == 'finished' and data['verified_issuance_logs']
            and data['observed_collect_first'] is (arm == 'collected')
            and data['cpu_set'] == dict(client='3', services='0,1,2') and data['cpus'] == 4
            and data['assignment'] == [4, 4] and data['buckets'] == 1 and data['await_delivery']
            and data['guards'] == dict(enforced=None, concurrency=claims.UNREACHABLE_LIMIT)
            and data['receipt_clock'] == 'client_delivered' and data['limit_arm'] == 'direct'
            and (data['direct_batch'], data['servlet_limit'], data['linger_ms'], data['batch_wake_size'],
                 data['fetch_ms'], data['inflight_limit']) == (64, 128, 12, 8, 75, claims.WIDE_CLIENT),
            'Incorrect wallet comparison profile')
    require(data['probe']['replay']['wallet_rows'] == 1 and data['probe']['revocation']['wallet_rows'] == 8
            and data['probe']['denied'] == data['probe']['denied_replays'] == 8, 'Missing correctness probes')
    if auth:
        verify_probe_auth(data['probe']['auth_delta'], True)
        require(data['probe']['checks'] == data['probe']['auth_delta']['jwt_checks'], 'Stored probe checks differ')
    durability = data['durability']
    require(durability['mysql'] in (['1', '1', '1', 'ON'], ['1'] * 4) and durability['redis'] == 'AOF everysec'
            and durability['acks'] == 'all' and durability['replicas'] == 3 and durability['min_isr'] == 2,
            'Missing durable stack')
    rows = data['stages']
    plan = wallet_plan(steady, ceiling)
    if burst_rate():
        require(data['issuer_target'] == burst_rate(), 'Unexpected fixed wallet rate')
    require(0 < len(rows) <= len(plan), 'Invalid number of cohorts')
    if ceiling and len(rows) < len(plan):
        require(not rows[-1]['qualified'], 'Wallet ceiling stopped before an unqualified cohort')
    for index, row in enumerate(rows):
        require((row['kind'], row['rate'], row['seconds']) == plan[index] and row['audited']
                and row['planned'] == row['rate'] * row['seconds'] and row['qualified'] == qualified(row)
                and (index + 1 == len(rows) or may_continue(row)),
                'Unverified, malformed or extra measurement after pressure')
        verify_measurements(row, arm != 'async')
        if auth:
            require(row['auth'] == auth and row['http_calls'] == row['launched'], 'Incorrect wallet auth workload')
        if ceiling:
            require(row['client_connections'] == connection_summary(row['writes'], index),
                    'Stored wallet session connection counts differ')
        if burst_rate():
            check_socket_counts(row)
        if steady:
            issuer.verify_client_diagnostics(row, 'buffer' if burst_rate() else 'array')
        require(all(row.get(k) == v for k, v in admission_summary(row, arm == 'collected').items()),
                'Stored admission batch or wait counts differ')
    require(data['passed'] == (len(rows) == len(plan) and all(r['qualified'] for r in rows[1:])),
            'Wrong experiment verdict')


def compare(arms):
    require(selected_arms() != ('ceiling',), 'Wallet ceiling is a single-stack trial')
    for arm, data in zip(selected_arms(), arms, strict=True):
        verify_arm(data, arm)
        require(data['revision'] == os.environ['GITHUB_SHA'] and data['run_id'] == os.environ['GITHUB_RUN_ID']
                and data['run_attempt'] == os.environ['GITHUB_RUN_ATTEMPT'], 'Stale wallet evidence')
    first, second = arms
    require({first['second_stack'], second['second_stack']} == {False, True}, 'Both arms used the same stack')
    order = [a['arm'] for a in sorted(arms, key=lambda a: a['second_stack'])]
    suite = os.environ.get('SUITE')
    if suite in FILL_SUITES:
        expected = FILL_ARMS if suite == FILL_SUITES[0] else FILL_ARMS[::-1]
        require(tuple(order) == expected, 'Unexpected execution order for wallet fill comparison')
    if suite in AUTH_SUITES:
        require(tuple(order) == selected_arms(), 'Unexpected execution order for wallet auth comparison')
    for field in ('single_host', 'machine', 'cpu_set', 'processors_per_service', 'java', 'application_compilation_flags',
                  'durability', 'issuer_heap', 'issuer_redo_bytes', 'issuer_codec', 'issue_fetch_min_bytes',
                  'issuer_bound_producer_ms', 'revocation_wait_us', 'reconcile_initial_ms', 'partitions',
                  'issue_workers', 'coupon_pool', 'snapshot_mode', 'wallet_arm', 'ledger_arm', 'preflight_mode'):
        require(first[field] == second[field], 'Mismatched comparison field ' + field)
    return dict(revision=first['revision'], passed=all(a['passed'] for a in arms),
                order=order,
                arms={a['arm']: [summary(r) for r in a['stages']] for a in arms})


def main(action):
    lab.check_host()
    if action == 'compare':
        require(selected_arms() != ('ceiling',), 'Wallet ceiling is a single-stack trial')
        report = compare([json.loads((OUTPUT / f'wallet-{arm}.json').read_text(encoding='utf8')) for arm in selected_arms()])
        (OUTPUT / 'wallet-comparison.json').write_text(json.dumps(report, allow_nan=False), encoding='utf8')
        print(json.dumps(report), flush=True)
        require(report['passed'], 'Both stacks must sustain the complete target before claiming a comparison')
        return
    with ExitStack() as stack:
        runner = WalletTrial(stack, action)
        try:
            runner.run()
            verify_arm(runner.data, action)
            if runner.burst:
                burst_report(runner.data)
            if action == 'ceiling':
                require(runner.data['passed'], 'Wallet ceiling stopped at an unqualified cohort')
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Wallet trial failed during', runner.data['phase'], type(error).__name__,
                  str(error)[:150] if isinstance(error, RuntimeError) else '')
            raise SystemExit(1) from None


if __name__ == '__main__':
    main(sys.argv[1])
