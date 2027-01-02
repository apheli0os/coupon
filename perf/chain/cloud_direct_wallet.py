import hashlib
import json
import math
import os
import re
import subprocess
import sys
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from statistics import median

import cloud_checkout as lab
import cloud_claims as claims
import cloud_issuer_threads as issuer
import cloud_profile as profile
import cloud_wallet_clock as commit_clock
import cloud_wallet_http as wallet_http
from cloud_checkout import require


PLAN = (('warmup', 10, 30), ('probe', 200, 30), ('probe', 600, 30), ('probe', 1000, 30),
        ('probe', 1600, 30), ('repeat', 1600, 60))
CEILING_PLAN = (*PLAN, ('probe', 2000, 30), ('probe', 3000, 30), ('repeat', 3000, 60),
                ('probe', 4000, 30), ('repeat', 4000, 60))
STEADY_PLAN = (*CEILING_PLAN[:7], ('repeat', 2000, 60), *CEILING_PLAN[7:])
ARMS = ('async', 'direct')
FILL_ARMS = ('direct', 'collected')
FILL_SUITES = ('component-wallet-fill', 'component-wallet-fill-reverse')
REDIS_PAIR_SUITES = ('component-redis-wallet', 'component-redis-wallet-reverse')
REDIS_PAIR_PLAN = (('warmup', 10, 15), ('probe', 50, 30), ('probe', 100, 30))
SCHEDULE_ARMS = {
    'component-redis-explore': ('redis24', 'explore24'),
    'component-redis-explore-reverse': ('explore24', 'redis24'),
}
SCHEDULE_PLAN = (('warmup', 100, 15), ('probe', 4000, 30))
KAFKA_ARMS = {
    'component-wallet-kafka': ('redis24', 'kafka24'),
    'component-wallet-kafka-reverse': ('kafka24', 'redis24'),
    'component-wallet-fanout': ('kafka24', 'kafka2p'),
    'component-wallet-fanout-reverse': ('kafka2p', 'kafka24'),
    'component-wallet-intake': ('intake2p', 'kafka2p'),
    'component-wallet-intake-reverse': ('kafka2p', 'intake2p'),
    'component-wallet-target': ('intake2p', 'kafka2p'),
    'component-wallet-target-reverse': ('kafka2p', 'intake2p'),
    'component-wallet-pool': ('intake2p', 'pool2p'),
    'component-wallet-pool-reverse': ('pool2p', 'intake2p'),
    'component-wallet-prime': ('intake2p', 'prime2p'),
    'component-wallet-prime-reverse': ('prime2p', 'intake2p'),
    'component-wallet-catchup': ('prime2p', 'catchup2p'),
    'component-wallet-catchup-reverse': ('catchup2p', 'prime2p'),
    'component-wallet-servlet': ('catchup2p', 'wide2p'),
    'component-wallet-servlet-reverse': ('wide2p', 'catchup2p'),
    'component-wallet-lanes': ('catchup2p', 'lanes2p'),
    'component-wallet-lanes-reverse': ('lanes2p', 'catchup2p'),
    'component-wallet-reuse': ('catchup2p', 'reuse2p'),
    'component-wallet-reuse-reverse': ('reuse2p', 'catchup2p'),
    **dict.fromkeys(commit_clock.LADDERS, ('catchup2p',)),
    'component-wallet-grace': ('kafka2p', 'grace2p'),
    'component-wallet-grace-reverse': ('grace2p', 'kafka2p'),
    'component-wallet-refresh': ('kafka2p', 'refresh2p'),
    'component-wallet-refresh-reverse': ('refresh2p', 'kafka2p'),
    'component-wallet-listen': ('kafka2p', 'listen2p'),
    'component-wallet-listen-reverse': ('listen2p', 'kafka2p'),
    'component-wallet-restart': ('kafka2p',),
}
BOUNDED_ARMS = ('catchup2p', 'wide2p', 'lanes2p', 'reuse2p')
KEEP_ALIVE_LIMITS = {'catchup2p': 100, 'reuse2p': 10000}
PRIME_ARMS = ('prime2p', *BOUNDED_ARMS)
INTAKE_ARMS = ('intake2p', 'pool2p', *PRIME_ARMS)
WAIT_ARMS = ('kafka2p', 'listen2p', 'grace2p', 'refresh2p')
QUEUE_PARTITIONS = {'kafka24': 8, **dict.fromkeys((*INTAKE_ARMS, *WAIT_ARMS), 2)}
LISTEN_LIMITS = {'kafka2p': 100, 'listen2p': claims.WIDE_CLIENT}
WAKE_24 = ('redis24', 'explore24', *QUEUE_PARTITIONS)
REDIS_ARMS = ('redis', *WAKE_24)
QUEUE_METRICS = ('kafka_sent', 'kafka_fetched', 'kafka_deferred', 'kafka_invalid', 'kafka_redrive',
                 'kafka_replayed_or_stale', 'kafka_unresolved')
WAIT_OUTCOMES = ('direct', 'notified', 'timeout')
GRACE_COUNTERS = ('selected', 'extended', 'delivered')
REDIS_SCALE_ARMS = {
    **SCHEDULE_ARMS,
    **KAFKA_ARMS,
    'component-redis-scale': ('redis', 'direct'),
    'component-redis-scale-reverse': ('direct', 'redis'),
    'component-redis-width': ('redis24', 'redis'),
    'component-redis-width-reverse': ('redis', 'redis24'),
}
REDIS_SCALE_PLAN = (('warmup', 100, 15), ('probe', 600, 30), ('probe', 1000, 30), ('probe', 2000, 30),
                    ('probe', 3000, 30), ('probe', 4000, 30), ('probe', 6000, 30), ('probe', 8000, 30),
                    ('probe', 10000, 15))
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


def trace_http():
    suite = os.environ.get('SUITE')
    return (suite in commit_clock.PRIME or suite in commit_clock.PRIMED or suite in commit_clock.REFRESH
            or (suite in commit_clock.INTAKE and os.getenv('WALLET_TOMCAT_TRACE') == 'true'))


def wallet_plan(steady, ceiling, arm=None):
    suite = os.environ.get('SUITE')
    if suite in SCHEDULE_ARMS:
        require(not steady and not ceiling and selected_arms() == SCHEDULE_ARMS[suite], 'Unexpected schedule comparison')
        return SCHEDULE_PLAN
    if suite in KAFKA_ARMS:
        require(not steady and not ceiling and selected_arms() == KAFKA_ARMS[suite], 'Unexpected Kafka comparison')
        if suite in commit_clock.SUITES:
            startup = (('warmup', 10, 30), ('ready', 100, 15))
            target = (('probe', 4000, 30), ('steady', 4000, 60))
            if suite not in commit_clock.TARGET or suite in commit_clock.REUSE or commit_clock.LADDERS.get(suite) == 'ramp':
                return (*startup, *REDIS_SCALE_PLAN[1:5], *target, *REDIS_SCALE_PLAN[6:])
            if suite in commit_clock.PRIMED or (suite in commit_clock.PRIME and arm == 'prime2p'):
                extension = REDIS_SCALE_PLAN[6:] if suite in commit_clock.LADDERS else ()
                return (*startup, ('primer', 1000, 30), *target, *extension)
            return (*startup, *target)
        return REDIS_SCALE_PLAN
    if suite in REDIS_PAIR_SUITES or suite in REDIS_SCALE_ARMS:
        require(not steady and not ceiling and 'redis' in selected_arms(), 'Redis pair requires the bounded plan')
        return REDIS_SCALE_PLAN if suite in REDIS_SCALE_ARMS else REDIS_PAIR_PLAN
    rate = burst_rate()
    if rate is not None:
        require(steady and ceiling, 'Fixed rate requires the isolated direct listener')
        return (('warmup', 600, 15), ('ready', 600, 15), ('probe', rate, 30 if rate <= 8000 else 15))
    return STEADY_PLAN if steady else CEILING_PLAN if ceiling else PLAN


def may_continue(row):
    if row['qualified']:
        return True
    if row.get('commit_backlog', {}).get('growing'):
        return False
    if 'wallet_clock' in row and (row['wallet_clock']['clock_skew_ms'] > 5 or row['wallet_clock']['drain_ms'] is None
                                  or row['wallet_clock']['drain_ms'] > 1000):
        return False
    if row.get('intake_only'):
        return False
    return (row['kind'] == 'warmup' and row['audited'] and not row['stop'] and not row['failures']
            and row['wallet_rows'] == row['observed_delivered'] == row['launched'] == row['planned']
            and not row['sustained_growth'] and row['drain_ms'] <= 1000 and row['delay_ms'] <= 100
            and row['writes']['observed'] == row['planned'] and not row['writes']['past_end']
            and not row.get('pending_grants', 0))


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


def commit_backlog(row):
    clock = row['wallet_clock']
    pending = 0
    timeline = []
    for arrival, committed in zip(row['timeline'][:row['seconds']], clock['window_commits'], strict=True):
        pending += arrival['sent'] - committed
        require(pending >= 0, 'More wallet commits than sent requests')
        timeline.append(dict(sent=arrival['sent'], delivered=committed, failures=0, outstanding=pending))
    require(pending == clock['tail_count'] + row['launched'] - clock['count'], 'Wallet tail does not reconcile')
    return backlog_profile(timeline[5:-1]) if clock['drain_ms'] is not None else {}


def check_socket_counts(row, steady=False):
    writes = row['writes']
    pool = writes.get('pool')
    if row['kind'] != 'probe' and not (steady and row['kind'] == 'steady'):
        require(pool is None, 'Unexpected pool during startup')
        return
    require(pool and pool['requested'] == claims.WIDE_CLIENT and type(pool['setup_ms']) in (int, float)
            and math.isfinite(pool['setup_ms'])
            and pool['setup_ms'] >= 0 and all(type(pool[k]) is int and pool[k] >= 0
            for k in ('used', 'unused', 'expired', 'cold', 'reused', 'free'))
            and pool['free'] <= 1024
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
    if suite in REDIS_SCALE_ARMS:
        require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Redis ceiling requires a manual workflow')
        return REDIS_SCALE_ARMS[suite]
    if suite in REDIS_PAIR_SUITES:
        require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch', 'Redis pair requires a manual workflow')
        return ('redis', 'direct') if suite == REDIS_PAIR_SUITES[0] else ('direct', 'redis')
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


def summarize(row, driver, first, intake=False):
    require(driver.get('receipt_clock') == ('pending_only' if intake else None), 'Unexpected measurement clock')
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
    if 'initial_in_window' in driver:
        initial = driver['initial_in_window']
        require(type(initial) is int and 0 <= initial <= sent, 'Unexpected initial receipt count')
        row.update(initial_in_window=initial, initial_tps=round(initial / seconds, 3) if complete else None,
                   window_tps=round(sum(t['delivered'] for t in timeline[:seconds]) / seconds, 3) if complete else None)
    if intake:
        require(driver['pending'] == len(actual) and not driver['polls']
                and driver['initial_in_window'] == sum(t['delivered'] for t in timeline[:seconds]),
                'Allocation clock requires one pending receipt per accepted buyer without polling')
        for item in timeline:
            item['accepted'] = item.pop('delivered')
        row.update(intake_only=True, accepted=len(actual), accepted_ms=row['delivered_ms'],
                   accepted_scheduled_ms=row['scheduled_ms'], accepted_within_500ms=row['within_500ms'],
                   accepted_scheduled_within_500ms=row['scheduled_within_500ms'], accepted_tail_ms=row['drain_ms'])
        for field in ('observed_delivered', 'delivered_ms', 'scheduled_ms', 'within_500ms', 'scheduled_within_500ms',
                      'delivered_tps', 'including_tail_tps', 'delivered_before_stop', 'window_tps', 'drain_ms'):
            row[field] = None
    return recipients


def schedule_observation(row, arm):
    writes = row['writes']
    explore = arm == 'explore24'
    require(arm in SCHEDULE_ARMS['component-redis-explore'] and explore == ('exploration' in writes),
            'Scheduling policy did not match the client')
    window = row['seconds']
    planned, sent, received = row['planned'], row['launched'], row['observed_delivered']
    timeline = row['timeline']
    require(len(timeline) >= window and 0 < sent <= planned and sum(t['sent'] for t in timeline) == sent
            and sum(t['delivered'] for t in timeline) == received
            and sum(t['http'] for t in timeline) == row['http_calls']
            and writes['past_end'] <= writes['observed'] <= sent and not writes['early'],
            'Scheduling counts differ')
    reason = (row['stop_at'] or {}).get('reason')
    complete = not row['stop'] and sent == planned
    if row['stop'] == 'scheduler':
        if reason == 'window_end':
            complete = row['stop_at']['observed_ms'] >= window * 1000 and row['stop_at']['remaining'] == planned - sent
        elif reason == 'late_write':
            complete = sent == planned and writes['past_end'] > 0
    stats = writes.get('exploration', {})
    if explore:
        require(all(type(stats.get(k)) is int and 0 <= stats[k] <= sent + 1 for k in ('capacity_waits', 'late_resets'))
                and all(math.isfinite(stats[k]) and stats[k] >= 0 for k in ('capacity_wait_ms', 'offset_ms'))
                and stats['offset_ms'] <= row['delay_ms'] + .001, 'Invalid client pacing counters')
    result = dict(mode='explore' if explore else 'strict', full_window=complete,
                  unsent=planned - sent, socket_writes=writes['observed'] - writes['past_end'],
                  late_writes=writes['past_end'], pacing=stats)
    if complete:
        middle = timeline[5:window - 1]
        result.update(socket_qps=round(result['socket_writes'] / window, 3),
                      http_qps=round(sum(t['http'] for t in timeline[:window]) / window, 3),
                      window_tps=round(sum(t['delivered'] for t in timeline[:window]) / window, 3),
                      middle_tps=round(sum(t['delivered'] for t in middle) / len(middle), 3),
                      including_tail_tps=round(1000 * received / max(window * 1000, row['elapsed_ms']), 3),
                      drain_ms=round(max(0, row['elapsed_ms'] - window * 1000), 3),
                      backlog=backlog_profile(middle))
    return result


def verify_accounts(direct, total, expected, actual, inventory, buckets, redis):
    n = len(actual)
    require(len(dict(actual)) == len(set(actual.values())) == n and n <= total
            and all(actual.get(buyer) == claim for buyer, claim in expected.items()), 'Wrong wallet owner or receipt ID')
    require(not buckets and inventory == [total, n, 0 if direct else n, n], 'Unbalanced template or issuance rows')
    require(redis == ([str(total), '0', '0'] if direct else [str(total - n), str(n), '0']),
            'Unbalanced reservations or stale holds')


def verify_redis_accounts(fields, pending_members, epoch, total, receipts, wallets, inventory, buckets, legacy, first, launched,
                          *, checkout_template=None):
    prefix = 'issue-' if checkout_template is None else f'checkout-{checkout_template}-'
    expected_state = 'open' if checkout_template is None else 'closed'
    require(fields.get('epoch') == epoch and fields.get('total') == str(total)
            and fields.get('limit') == '1' and fields.get('state') == expected_state, 'Redis activity identity differs')
    require(legacy == ['missing', '0', '0'] and not buckets
            and inventory == [total, 0, 0, len(wallets)], 'Redis activity wrote legacy inventory or issue rows')
    owners, allocations = Counter(), {}
    for field, value in fields.items():
        if field.startswith('g:'):
            _, raw_buyer, key = field.split(':')
            buyer = identity(raw_buyer)
            claim, timestamp = value.split(':')
            require(first <= buyer < first + launched and key == prefix + str(buyer) and timestamp.isdecimal(),
                    'Unexpected Redis grant identity')
            allocations[buyer] = (identity(claim), int(timestamp))
            owners[buyer] += 1
    pending = set()
    for member in pending_members:
        raw_buyer, key = member.split(':')
        buyer = identity(raw_buyer)
        require(buyer in allocations and key == prefix + str(buyer), 'Pending index has no matching Redis grant')
        pending.add(buyer)
    remaining = int(fields['remaining'])
    require(0 <= remaining <= total and remaining + len(allocations) == total
            and len({item[0] for item in allocations.values()}) == len(allocations)
            and {field[2:]: value for field, value in fields.items() if field.startswith('u:')}
                == {str(buyer): str(count) for buyer, count in owners.items()}
            and all(count == 1 for count in owners.values()), 'Redis stock or personal quota does not balance')
    require(all(allocations.get(buyer) == value for buyer, value in wallets.items())
            and set(allocations).difference(wallets).issubset(pending)
            and all(buyer in wallets and wallets[buyer][0] == coupon for buyer, coupon in receipts.items()),
            'Redis grants, pending delivery, wallet and client receipt disagree')
    return dict(redis_remaining=remaining, redis_grants=len(allocations), pending_grants=len(pending))


def redis_wallet_evidence(runner, evidence, template, total, expected, first, launched, *, checkout=False, include_unused=False):
    key = 'coupon:redis-wallet:{' + str(template) + '}'
    cli = ['docker', 'exec', runner.redis, 'redis-cli', '--raw']
    _, inventory, buckets, legacy = evidence
    request = f"CONCAT('checkout-',{template},'-',w.user_id)" if checkout else "CONCAT('issue-',w.user_id)"
    disposition = "w.status=1 AND w.order_id IS NOT NULL" if checkout else "w.status=0 AND w.order_id IS NULL"
    if include_unused:
        require(checkout, 'Unused checkout rows require the checkout key')
        disposition = "((w.status IN (1,3) AND w.order_id IS NOT NULL) OR (w.status=0 AND w.order_id IS NULL))"
    sql = f"""SELECT w.user_id,w.id,CAST(UNIX_TIMESTAMP(w.create_time) AS UNSIGNED)
              FROM mall_coupon.user_coupon w JOIN mall_coupon.coupon_template t ON t.id=w.template_id
              WHERE w.template_id={template} AND w.request_key={request}
                AND w.merchant_id <=> t.merchant_id AND {disposition} AND w.expire_time>NOW()
              AND w.expire_time=LEAST(t.end_time,DATE_ADD(w.create_time, INTERVAL t.valid_days DAY))
              AND w.discount_value=0.10 AND w.type=1 AND w.target=0"""
    rows = [tuple(map(int, line.split())) for line in runner.sql(sql).splitlines()]
    wallets = {buyer: (coupon, allocated_at) for buyer, coupon, allocated_at in rows}
    require(len(rows) == len(wallets), 'Redis activity duplicated a buyer wallet')
    epoch = runner.sql(f'SELECT redis_issue_epoch FROM mall_coupon.coupon_template WHERE id={template}')
    require(re.fullmatch('[0-9a-f]{40}:[0-9a-f]{40}', epoch)
            and runner.sql(f'SELECT COUNT(*) FROM mall_coupon.coupon_stock_operation WHERE template_id={template}') == '0',
            'Unexpected Redis epoch or SQL stock operation')
    raw = lab.execute([*cli, 'EVAL',
                       "return {redis.call('HGETALL',KEYS[1]),'pending',redis.call('ZRANGE',KEYS[2],0,-1)}",
                       '2', key, key + ':pending']).splitlines()
    marker = raw.index('pending')
    fields = dict(zip(raw[:marker:2], raw[1:marker:2], strict=True))
    accounts = verify_redis_accounts(fields, raw[marker + 1:], epoch, total, expected, wallets,
                                     inventory, buckets, legacy, first, launched,
                                     checkout_template=template if checkout else None)
    return wallets, dict(wallet_rows=len(wallets), inventory=inventory, redis=legacy, buckets=buckets,
                         durable_without_response=len(wallets) - len(expected), **accounts)


def qualified(row):
    if 'wallet_clock' in row:
        require(row['commit_backlog'] == commit_backlog(row), 'Changed wallet backlog evidence')
        if not commit_clock.verify(row) or row['commit_backlog']['growing']:
            return False
    if row.get('intake_only'):
        return (row['audited'] and row['planned'] == row['launched'] == row['accepted'] == row['wallet_rows']
                and row['accepted'] == row['pending'] and not row['polls'] and not row['stop'] and not row['failures']
                and not row['pending_grants'] and row['delay_ms'] <= 100 and not row['sustained_growth']
                and row['writes']['observed'] == row['planned'] and not row['writes']['past_end']
                and 'exploration' not in row['writes'] and row['wallet_drain_upper_ms'] <= 1000
                and row['accepted_tail_ms'] <= 1000
                and min(row['accepted_within_500ms'], row['accepted_scheduled_within_500ms']) * 100 >= row['planned'] * 99)
    return ('exploration' not in row['writes'] and row['audited']
            and row['planned'] == row['launched'] == row['observed_delivered'] == row['wallet_rows']
            and not row['stop'] and not row['failures'] and not row.get('pending_grants', 0) and row['delay_ms'] <= 100
            and row['writes']['observed'] == row['planned'] and not row['writes']['past_end']
            and min(row['within_500ms'], row['scheduled_within_500ms']) * 100 >= row['planned'] * 99
            and row['drain_ms'] <= 1000 and not row['sustained_growth'])


def verify_auth(delta, lo, hi):
    checks = delta['auth_checks']
    require(lo <= checks == delta['jwt_checks'] == delta['auth_keys'] <= hi
            and 0 < delta['auth_calls'] <= checks <= delta['auth_calls'] * 16,
            f"Missing authentication or revocation checks: expected {lo}..{hi}, observed "
            f"checks={checks}, jwt={delta['jwt_checks']}, keys={delta['auth_keys']}, calls={delta['auth_calls']}")


def redispatches(coupon):
    count = lab.value(coupon, 'mall_auth_claim_async_redispatch_total')
    require(count is not None and count >= 0 and count.is_integer(), 'Missing claim async dispatch evidence')
    return int(count)


def observes_waits(arm):
    return (arm in WAIT_ARMS and os.environ.get('SUITE') in commit_clock.SUITES
            and os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch')


def check_listener(raw, arm):
    lines = raw.splitlines()
    fields = lines[0].split() if len(lines) == 1 else []
    require(len(fields) >= 4 and fields[0] == 'LISTEN' and fields[2] == str(LISTEN_LIMITS[arm]),
            'Missing or unexpected effective coupon listen backlog')
    return int(fields[2])


def receipt_wait_counters(coupon):
    counts = lab.receipt_signal_counters(coupon)
    for outcome in WAIT_OUTCOMES:
        count = lab.value(coupon, 'mall_coupon_issue_receipt_total', f'outcome="{outcome}"')
        require(count is not None and count >= 0 and count.is_integer(), 'Invalid coupon receipt outcome counter')
        counts['delivery_' + outcome] = int(count)
    return counts


def grace_counters(coupon):
    prefix = 'mall_coupon_issue_receipt_grace_'
    require(lab.value(coupon, prefix + 'deadline_ms') == 250, 'Wrong wallet notification deadline')
    counts = {}
    for name in GRACE_COUNTERS:
        value = lab.value(coupon, prefix + name + '_total')
        require(value is not None and value >= 0 and value.is_integer(), 'Invalid wallet grace counter')
        counts['grace_' + name] = int(value)
    return counts


def verify_grace(row, arm):
    selected, extended, delivered = (row['delta']['grace_' + k] for k in GRACE_COUNTERS)
    maximum = row['launched'] if arm == 'grace2p' else 0
    require(all(type(n) is int for n in (selected, extended, delivered))
            and 0 <= delivered <= extended <= selected <= maximum,
            'Invalid wallet grace outcomes')
    if not row['stop'] and not row['failures']:
        require(selected == maximum and delivered <= row['delta']['delivery_notified']
                and extended - delivered <= row['delta']['delivery_timeout'],
                'Wallet grace assignments do not reconcile')


def refresh_counters(coupon, enabled):
    counts = {}
    for name in ('checked', 'delivered'):
        value = lab.value(coupon, 'mall_coupon_issue_receipt_refresh_' + name + '_total')
        if enabled:
            require(value is not None and value >= 0 and value.is_integer(), 'Missing wallet refresh counter')
            counts['refresh_' + name] = int(value)
        else:
            require(value is None, 'Unexpected receipt refresh in the control')
    return counts


def wait_evidence(row):
    delta = row['delta']
    return dict(default_wait_slots=256, default_timeout_ms=100, spring_async_redispatches=delta['redispatches'],
                kafka_redrives=delta['redis_kafka_redrive'], outcomes={k: delta['delivery_' + k] for k in WAIT_OUTCOMES},
                signals={k: delta['signal_' + k] for k in lab.SIGNAL_REASONS}, receipt_gets=row['polls'],
                wallet_selects=row['sql'].get('mall_coupon:SELECT:user_coupon', {}).get('count', 0))


def verify_wait_evidence(row, arm):
    enabled = observes_waits(arm)
    require(('wait_evidence' in row) == enabled, 'Missing or unexpected wallet wait evidence')
    if not enabled:
        return
    evidence = wait_evidence(row)
    require(row['wait_evidence'] == evidence, 'Changed wallet wait evidence')
    delta = row['delta']
    refreshed = delta.get('refresh_delivered', 0)
    checked = delta.get('refresh_checked', 0)
    require(type(checked) is int and type(refreshed) is int and 0 <= refreshed <= checked <= row['launched']
            and all((k in delta) == (arm == 'refresh2p') for k in ('refresh_checked', 'refresh_delivered')),
            'Invalid wallet refresh counts')
    if row['stop'] or row['failures'] or row['launched'] != row['planned']:
        return
    outcomes, signals = evidence['outcomes'], evidence['signals']
    fallback = signals['saturated'] + signals['duplicate']
    clock = row['wallet_clock']
    require(all(type(n) is int and n >= 0 for n in (*outcomes.values(), *signals.values()))
            and not row.get('intake_only') and not signals['cancelled']
            and sum(outcomes.values()) == row['launched'] == row['observed_delivered']
            and signals['early'] <= outcomes['notified'] <= clock['direct_receipts'] - refreshed
            and fallback <= outcomes['direct']
            and signals['late_near'] + signals['late_far'] <= outcomes['timeout']
            and outcomes['timeout'] + fallback <= row['pending'] + refreshed
            and (arm != 'refresh2p' or checked == row['pending'] + refreshed)
            and row['pending'] == clock['polled_receipts'] <= row['polls']
            and clock['direct_receipts'] + clock['polled_receipts'] == row['launched'],
            'Wallet wait outcomes do not reconcile with complete receipts')


def verify_post_auth(delta, posts, maximum):
    extra = delta['redispatches']
    require(type(extra) is int and 0 <= extra <= maximum, 'Invalid async dispatch count')
    verify_auth(delta, posts + extra, posts + extra)


def verify_probe_auth(delta, direct):
    if 'redispatches' in delta:
        verify_post_auth(delta, 28, 4)
    else:
        verify_auth(delta, 28, 28 if direct else 32)


def verify_queue(row, enabled):
    counters = {key: row['delta']['redis_' + key] for key in QUEUE_METRICS}
    require(all(v >= 0 and float(v).is_integer() for v in counters.values()), 'Invalid Kafka counters')
    if not enabled:
        require(not any(counters.values()), 'Synchronous control dispatched Kafka tasks')
        return
    require(not counters['kafka_invalid'] and counters['kafka_sent'] == counters['kafka_fetched']
            and counters['kafka_fetched'] >= row['wallet_rows']
            and counters['kafka_sent'] + counters['kafka_deferred'] == row['redis_grants'] + counters['kafka_redrive'],
            'Unreconciled Kafka dispatch, replay or recovery')


def verify_measurements(row, direct, redis_wallet=False):
    delta = row['delta']
    n = row['wallet_rows']
    credited = 0 if redis_wallet else n
    require(delta['accepted'] == delta['delivered'] == credited
            and not any(delta[k] for k in ('conflict', 'dispatch_failed', 'cleanup_failed', 'shard_failed',
                                          'reconcile_pages', 'sentinel_rejected', 'admission_overflow')),
            'Invalid issuance counters or unexpected interference')
    claims.verify_wakes(delta)
    if not row['failures']:
        posts = row['launched']
        if 'redispatches' in delta:
            verify_post_auth(delta, posts, posts)
        else:
            verify_auth(delta, posts, posts + row['polls'] if redis_wallet else posts if direct else 2 * posts)
        require(delta['admission_sum'] == n and 0 < delta['admission_count'] <= n <= 64 * delta['admission_count']
                and not delta['admission_timeout'], 'Admission batches lost requests')
    if redis_wallet:
        require(not any(delta[k] for k in ('fetch_records', 'delivery_sum', 'ledger_inserts', 'dispatch_created',
                                          'dispatch_decoded', 'publisher_queued', 'publisher_inline'))
                and delta['redis_wallet_inserted_rows'] == n
                and (not n or 0 < delta['redis_wallet_commits'] <= n),
                'Redis stage used legacy delivery or wallet insert counts differ from audited rows')
    elif direct:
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
               wallet_selects=statements.get('mall_coupon:SELECT:user_coupon', {}).get('count', 0),
               template_selects=statements.get('mall_coupon:SELECT:coupon_template', {}).get('count', 0),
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


def servlet_budget(arm):
    return 256 if arm == 'wide2p' else 128


def verify_servlet_budget(row, arm):
    for boundary in ('admission_before', 'admission_after'):
        counters = row.get(boundary) or {}
        require(counters.get('threads') == servlet_budget(arm) and counters.get('pool') == 16,
                'Servlet concurrency or JDBC pool changed')


def verify_wallet_lanes(row, arm):
    verify_servlet_budget(row, arm)
    expected = 2 if arm == 'lanes2p' else 1
    observed = row['delta']['secondary_entries']
    require(row['admission_lanes'] == expected and type(observed) is int
            and 0 <= observed <= row['launched'] // 2, 'Invalid secondary admission count')
    if expected == 1:
        require(observed == 0, 'Baseline used a second lane')
    elif row['launched'] >= 300 and not row['failures']:
        require(observed > 0, 'Second admission lane unused')


def verify_keep_alive(data, arm):
    expected = KEEP_ALIVE_LIMITS[arm]
    port = 24181 if data['second_stack'] else 23181
    require(data['issuer_keep_alive_requests'] == expected
            and data['keep_alive_probe'] == dict(available=True, requests=expected, port=port),
            'Unverified Tomcat connection reuse limit')


def verify_final_write(row, flush):
    require(isinstance(flush, dict)
            and all(type(flush.get(k)) is int for k in ('missing', 'outstanding', 'before_us', 'after_us'))
            and 0 <= flush['outstanding'] <= flush['missing'] <= 1536 and flush['missing'] > 0
            and flush['before_us'] >= flush['after_us']
            and type(row.get('planned')) is int and row.get('launched') == row['planned']
            and flush['missing'] <= row['launched'], 'Invalid final write turn')


def verify_catchup(row, arm):
    writes = row['writes']
    observed = writes.get('catchup')
    boundary = writes.get('boundary')
    if isinstance(boundary, dict) and 'final_flush' in boundary:
        require(((os.getenv('SUITE') == 'component-wallet-ramp' and arm == 'catchup2p')
                 or (os.getenv('SUITE') in commit_clock.REUSE and arm in KEEP_ALIVE_LIMITS))
                and row['rate'] in (2000, 3000) and row['seconds'] == 30 and 'exploration' not in writes,
                'Unexpected ramp write turn')
        verify_final_write(row, boundary['final_flush'])
    extension = (os.environ.get('SUITE') in (*commit_clock.LADDERS, *commit_clock.REUSE)
                 and row['rate'] in (6000, 8000, 10000))
    if row['rate'] != 4000 and not extension:
        require(observed is None, 'Unexpected client catchup pacing')
        return
    bounded = arm in BOUNDED_ARMS
    require(isinstance(observed, dict) and 'exploration' not in writes
            and observed.get('policy') == ('bounded' if bounded else 'legacy')
            and type(observed.get('max_batch')) is int
            and observed['max_batch'] == (math.ceil(row['rate'] / 32) if bounded else 16)
            and type(observed.get('max_run_ms')) is int and observed['max_run_ms'] == (4 if bounded else 0)
            and type(observed.get('max_turn_ms')) in (int, float)
            and math.isfinite(observed['max_turn_ms']) and observed['max_turn_ms'] >= 0
            and type(observed.get('yields')) is int and observed['yields'] >= 0
            and isinstance(boundary, dict) and type(boundary.get('responseTurns')) is int
            and observed['yields'] == boundary['responseTurns'],
            'Missing or inconsistent client catchup evidence')
    if 'final_flush' in observed:
        require(bounded, 'Invalid final write turn')
        verify_final_write(row, observed['final_flush'])


def verify_startup(row):
    writes = row['writes']
    observed = writes.get('startup')
    if row['rate'] < 4000:
        require(observed is None, 'Unexpected client startup pacing')
        return
    slots = row['rate'] // 10
    require(observed and observed['mode'] == 'observe' and observed['slots'] == slots
            and all(type(observed[k]) is int and observed[k] >= 0 for k in
                    ('launched', 'observed', 'fresh', 'max_launch_lag_us', 'max_write_lag_us', 'turns'))
            and observed['launched'] == min(row['launched'], slots)
            and observed['fresh'] <= observed['observed'] <= observed['launched']
            and observed['observed'] <= writes['observed']
            and observed['max_write_lag_us'] <= writes['max_delay_us']
            and (row['stop'] or row['failures'] or observed['observed'] == slots),
            'Missing or inconsistent client startup evidence')


def verify_client_timing(row):
    evidence = row['writes']['timing']
    require(evidence['serial_v8'] is False, 'Unexpected client V8 scheduling profile')
    require(evidence['preparation_gc'] == 'auto' and evidence['reuse_flush'] is True
            and 0 <= evidence['reused_turns'] <= row['writes']['boundary']['flushed']
            and evidence['last_write_before_end_us'] == row['writes']['end_margin_us'],
            'Wrong preparation or final write timing')
    for span in (evidence['opening'], evidence.get('tail')):
        if span is not None:
            require(type(span['main_slices']) is int and span['main_slices'] >= 0
                    and all(type(span[k]) in (float, int) and math.isfinite(span[k]) and span[k] >= 0
                        for k in ('elapsed_ms', 'main_runtime_ms', 'main_runnable_ms', 'user_us', 'system_us')),
                    'Missing client scheduling evidence')
    wait = evidence['last_wait']
    if wait is not None:
        require(wait['kind'] in ('timer', 'spin', 'poll', 'park')
                and (not wait['reused_flush'] or (wait['kind'] in ('spin', 'park') and evidence['reused_turns'] > 0))
                and 0 <= wait['due_before_end_us'] <= wait['entered_before_end_us'] <= 25000
                and wait['elapsed_us'] >= 0 and wait['park_requested_us'] >= 0
                and abs(wait['elapsed_us'] - wait['entered_before_end_us']
                        + wait['due_before_end_us'] - wait['overshoot_us']) <= 2,
                'Inconsistent final client wait')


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
        if self.steady or os.environ.get('SUITE') in commit_clock.LADDERS:
            require(not lab.SECOND_STACK and os.environ.get('CHECKOUT_SECOND_STACK', 'false') == 'false',
                    'Wallet ceiling requires the first isolated stack')
        elif self.auth:
            second_stack = arm == arms[1]
            require(lab.SECOND_STACK is second_stack
                    and os.environ.get('CHECKOUT_SECOND_STACK') == str(second_stack).lower(),
                    'Wallet auth requires its assigned isolated stack')
        super().__init__(stack, servlet_budget(arm), pacing='tick', fast_batch=64)
        self.direct = arm != 'async'
        self.redis_wallet = arm in REDIS_ARMS
        self.clock = None
        self.http_trace = wallet_http.WalletHttpTrace(self.directory) if trace_http() else None
        self.redis_pair = any(name in REDIS_ARMS for name in arms)
        self.redis_scale = os.environ.get('SUITE') in REDIS_SCALE_ARMS
        self.collected = arm == 'collected'
        self.profiling = False
        self.snapshot_mode = 'reuse'
        target = wallet_plan(False, False, arm)[-1][1] if self.redis_pair else self.burst or (4000 if self.ceiling else 1600)
        self.data.update(arm=arm, variant='wallet-' + ('direct' if arm == 'ceiling' else arm), await_delivery=True,
                         run_id=os.environ['GITHUB_RUN_ID'], run_attempt=os.environ['GITHUB_RUN_ATTEMPT'],
                         single_host=hashlib.sha256(Path('/proc/sys/kernel/random/boot_id').read_bytes()
                                                    + os.environ['GITHUB_RUN_ID'].encode()).hexdigest(),
                         issuer_target=target, linger_ms=12, batch_wake_size=24 if arm in WAKE_24 else 8, revocation_wait_us=1000,
                         issuer_initial_mib=384, issuer_redo_mib=512, issuer_codec='lz4', issuer_view=False,
                         issuer_span=0, issuer_producer_ms=issuer.ISSUER_PRODUCER_WAIT,
                         issue_fetch_min_bytes=issuer.ISSUER_FETCH_MIN_BYTES, snapshot_mode=self.snapshot_mode,
                         reconcile_initial_ms=3600000, receipt_clock='pending_only' if arm in INTAKE_ARMS else 'client_delivered')
        if os.environ.get('SUITE') in commit_clock.REUSE:
            self.data['issuer_keep_alive_requests'] = KEEP_ALIVE_LIMITS[arm]
        if self.ceiling or self.redis_scale:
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
            if self.http_trace:
                options.extend(self.http_trace.options())
            if self.direct:
                trial = 'redis-wallet-trial' if self.redis_wallet else 'direct-wallet-trial'
                options[options.index('--spring.profiles.active=dev')] = '--spring.profiles.active=dev,' + trial
                if self.data['arm'] in QUEUE_PARTITIONS:
                    options.append('--mall.coupon.redis-wallet.kafka=true')
                    options.append('--mall.coupon.redis-wallet.partitions=' + str(QUEUE_PARTITIONS[self.data['arm']]))
                    if self.data['arm'] == 'lanes2p':
                        options.append('--mall.coupon.redis-wallet.admission-lanes=2')
                    if os.environ.get('SUITE') in commit_clock.LISTEN:
                        options.append('--server.tomcat.accept-count=' + str(LISTEN_LIMITS[self.data['arm']]))
                    if self.data['arm'] == 'grace2p':
                        options.append('--mall.coupon.issue.delivery-grace-percent=100')
                    if self.data['arm'] == 'refresh2p':
                        options.append('--mall.coupon.issue.refresh-pending-response=true')
            if self.collected:
                options.append('--mall.coupon.issue.collect-first=true')
        return options

    def issuer_counters(self, coupon):
        counts = super().issuer_counters(coupon)
        require(lab.value(coupon, 'mall_coupon_issue_batch_limit') == self.direct_batch
                and lab.value(coupon, 'mall_coupon_issue_receipt_grace_percent') == (100 if self.data['arm'] == 'grace2p' else 0),
                'Mismatch in batch or response-wait configuration')
        collect_first = lab.value(coupon, 'mall_coupon_issue_batch_collect_first')
        require(collect_first == int(self.collected), 'Unexpected first request collection policy')
        self.data['observed_collect_first'] = bool(collect_first)
        if os.environ.get('SUITE') in commit_clock.LANES:
            lanes = lab.value(coupon, 'mall_coupon_redis_wallet_admission_lanes')
            count = lab.value(coupon, 'mall_coupon_redis_wallet_admission_secondary_total')
            require(lanes == (2 if self.data['arm'] == 'lanes2p' else 1)
                    and count is not None and count >= 0 and count.is_integer(), 'Unverified wallet admission lanes')
            self.data['admission_lanes'] = int(lanes)
            counts['secondary_entries'] = int(count)
        for key in ('rows', 'batches', 'eviction_failures'):
            metric = lab.value(coupon, 'mall_coupon_direct_wallet_' + key + '_total')
            if self.direct and not self.redis_wallet:
                require(metric is not None and metric >= 0 and metric.is_integer(), 'Missing direct wallet metric')
                counts['direct_' + key] = int(metric)
            else:
                require(metric is None, 'Direct wallet active in async control')
        if self.redis_wallet:
            for key in ('wallet_inserted_rows', 'wallet_commits', 'commit_unconfirmed', 'allocation_unknown', 'lookup_unconfirmed'):
                counts['redis_' + key] = lab.value(coupon, 'mall_coupon_redis_wallet_total', f'operation="{key}"') or 0
            if os.environ.get('SUITE') in KAFKA_ARMS:
                counts['redispatches'] = redispatches(coupon)
                for key in QUEUE_METRICS:
                    counts['redis_' + key] = lab.value(coupon, 'mall_coupon_redis_wallet_total', f'operation="{key}"') or 0
            if observes_waits(self.data['arm']):
                counts.update(receipt_wait_counters(coupon))
                if os.environ['SUITE'] in commit_clock.REFRESH:
                    counts.update(refresh_counters(coupon, self.data['arm'] == 'refresh2p'))
                if os.environ['SUITE'] in commit_clock.GRACE:
                    counts.update(grace_counters(coupon))
        return counts

    def client_environment(self):
        env = self.driver_environment() | dict(RUNNER_OS=os.environ['RUNNER_OS'],
                                               WALLET_ARM='redis' if self.redis_wallet else 'direct' if self.direct else 'async')
        if self.redis_pair:
            env['WALLET_REDIS_PAIR'] = 'true'
        if os.environ.get('SUITE') in KAFKA_ARMS:
            env['WALLET_KAFKA_PAIR'] = 'true'
            if os.environ['SUITE'] in commit_clock.SUITES:
                env['WALLET_COMMIT_CLOCK'] = 'true'
            if os.environ['SUITE'] in commit_clock.TARGET:
                env['WALLET_FIXED_TARGET'] = '4000'
            if self.data['arm'] in INTAKE_ARMS:
                env['WALLET_INTAKE_ONLY'] = 'true'
            if self.data['arm'] == 'pool2p':
                env['WALLET_PRECONNECT'] = str(claims.WIDE_CLIENT)
            if self.http_trace:
                env['WALLET_HTTP_TRACE'] = 'true'
                if self.data['arm'] in PRIME_ARMS:
                    env['WALLET_PRIME'] = '1000'
            if self.data['arm'] in BOUNDED_ARMS:
                env['WALLET_CATCHUP'] = 'bounded'
            if os.environ['SUITE'] in commit_clock.LADDERS:
                env['WALLET_LADDER'] = commit_clock.LADDERS[os.environ['SUITE']]
            if os.environ['SUITE'] in commit_clock.REUSE:
                env.update(WALLET_LADDER='paired-ramp', SUITE=os.environ['SUITE'])
        if self.redis_scale:
            env.update(WALLET_REDIS_SCALE='true', GITHUB_EVENT_NAME=os.environ['GITHUB_EVENT_NAME'])
            if os.environ['SUITE'] in SCHEDULE_ARMS:
                env['WALLET_SCHEDULE'] = 'explore' if self.data['arm'] == 'explore24' else 'strict'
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
        require(self.ceiling or self.redis_scale, 'Wallet session requires the ceiling trial')
        if self.generator is None:
            lab.check_host()
            options = ['--expose-gc', '--max-semi-space-size=32'] if self.burst or self.redis_scale else []
            session = '--redis-scale-session' if self.redis_scale else '--session'
            command = ['taskset', '-c', self.client, 'node', *options, 'perf/chain/cloud-direct-wallet.cjs', session]
            self.generator = self.stack.enter_context(subprocess.Popen(
                command, env=self.client_environment(), stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0))
            self.stack.callback(issuer.stop_client, self.generator)
        result = super().issue_session(first, rate, seconds)
        require(self.generator.poll() is None, 'Wallet session exited after its cohort')
        return result

    def verify_template(self, raw_id, total, expected, first, launched, drained=False):
        template = identity(raw_id)
        if self.redis_wallet:
            return self.verify_redis_template(template, total, expected, first, launched)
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

    def drain_redis_wallet(self, template):
        key = 'coupon:redis-wallet:{' + str(template) + '}'
        cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw']
        started = time.monotonic()
        while int(lab.execute([*cli, 'ZCARD', key + ':pending'])) and time.monotonic() - started < 3:
            time.sleep(0.1)
        return round(1000 * (time.monotonic() - started), 3)

    def measure_pending_drain(self, row, driver):
        template = identity(driver['template'])
        if driver['stop'] or driver['failures']:
            time.sleep(3)
        row['recovery_drain_ms'] = self.drain_redis_wallet(template)
        if self.data['arm'] in INTAKE_ARMS:
            elapsed = time.time_ns() / 1000000 - driver['epoch']
            require(elapsed >= driver['wall_span_ms'] - 2, 'Allocation and observation clocks disagree')
            row['wallet_drain_upper_ms'] = round(max(0, elapsed - row['seconds'] * 1000), 3)
            row['post_client_observation_ms'] = round(max(0, elapsed - driver['wall_span_ms']), 3)

    def verify_redis_template(self, template, total, expected, first, launched):
        wallets, counts = redis_wallet_evidence(self, self.template_evidence(template), template, total, expected, first, launched)
        if self.clock is not None:
            self.clock_wallets = (template, {buyer: pair[0] for buyer, pair in wallets.items()})
        return counts

    def probe_counters(self):
        payload = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        counters = issuer.auth_counters(payload, 1000)
        if os.environ.get('SUITE') in KAFKA_ARMS:
            counters['redispatches'] = redispatches(payload)
        return counters

    def probe(self):
        self.phase('replay, limit, ownership and token revocation')
        before = self.probe_counters()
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
        if self.data['arm'] in QUEUE_PARTITIONS:
            self.drain_redis_wallet(identity(revoked['template']))
            self.data['queue_assignment'] = lab.assignments(lab.fetch(lab.PORTS['coupon'], 'prometheus'),
                                                            'coupon-wallet-grant-v1-group')
        tokens = self.verify_template(revoked['template'], 16, expected, issuer.REVOCATION_FIRST, 16)
        after = self.probe_counters()
        delta = {k: v - before[k] for k, v in after.items()}
        verify_probe_auth(delta, self.direct)
        require(tokens['wallet_rows'] == 8 and replay['wallet_rows'] == 1, 'Rejected buyers acquired vouchers')
        self.data['probe'] = dict(replay=replay, revocation=tokens, checks=delta['jwt_checks'], denied=8, denied_replays=8)
        if self.auth or 'redispatches' in delta:
            self.data['probe']['auth_delta'] = delta

    def measure(self, index, kind, rate, seconds):
        first = 800000000 + claims.SLOT_STRIDE * index
        self.phase(f'{kind} {rate}/s for {seconds}s')
        row = dict(kind=kind, rate=rate, seconds=seconds, planned=rate * seconds, audited=False, qualified=False)
        self.data['stages'].append(row)
        self.save()
        before, timers, queries, _, _ = self.metrics()
        row['admission_before'] = self.admission
        threads = {name: profile.scheduler(self.pids[name]) for name in ('coupon', '1', '2', '3')
                   if name in self.pids and os.environ.get('SUITE') in KAFKA_ARMS}
        cpu, processes = lab.cpu_ticks(), profile.cpu_snapshot(self.pids)
        tcp = issuer.observe_tcp() if self.clock is not None else None
        if self.steady:
            driver = json.loads(self.issue_traffic(row, first, rate, seconds))
        elif self.ceiling or self.redis_scale:
            driver = json.loads(self.issue_session(first, rate, seconds))
        else:
            driver = self.invoke(first, rate, seconds)
        row.update(cpu_detail=profile.cpu_breakdown(cpu, lab.cpu_ticks()),
                   cores=profile.core_delta(processes, profile.cpu_snapshot(self.pids)))
        if tcp is not None:
            row['host_tcp_delta'] = issuer.tcp_delta(tcp, issuer.observe_tcp())
        if threads:
            row['thread_time'] = {name: profile.schedule_delta(start, profile.scheduler(self.pids[name]))
                                  for name, start in threads.items()}
        intake = self.data['arm'] in INTAKE_ARMS
        if self.redis_wallet:
            self.measure_pending_drain(row, driver)
        recipients = summarize(row, driver, first, intake)
        if intake:
            require(row['wallet_drain_upper_ms'] + 2 >= row['elapsed_ms'] - seconds * 1000,
                    'Pending drain was observed before the last client response')
        if self.ceiling or self.redis_scale:
            row['client_connections'] = connection_summary(row['writes'], index)
        if self.redis_scale:
            issuer.verify_client_diagnostics(row, 'buffer')
        if self.steady:
            issuer.verify_client_diagnostics(row, 'buffer' if self.burst else 'array')
            row.update(steady_profile(self.process_samples, driver, seconds, self.servers.split(',')))
        self.save()
        if not self.redis_wallet:
            if row['stop'] or row['failures']:
                time.sleep(3)
            if not self.direct:
                self.drain(identity(driver['template']), len(recipients))
        after, finish, final, _, _ = self.metrics()
        row['admission_after'] = self.admission
        row['timers'] = profile.timer_delta(timers, finish)
        row['sql'] = profile.statement_delta(queries, final)
        row['delta'] = {k: round(after[k] - v, 3) for k, v in before.items() if v is not None and after[k] is not None}
        if observes_waits(self.data['arm']):
            row['wait_evidence'] = wait_evidence(row)
            self.save()
        row.update(self.verify_template(driver['template'], row['planned'], recipients, first, row['launched'], drained=True))
        if self.clock is not None:
            clock_id, wallets = self.clock_wallets
            self.clock_wallets = None
            require(clock_id == identity(driver['template']), 'Commit template mismatch')
            marks = self.clock.read(clock_id, row, driver['epoch'])
            row['wallet_clock'] = commit_clock.summarize_commits(row, driver, wallets, marks)
            row['commit_backlog'] = commit_backlog(row)
            if self.http_trace and not row['failures']:
                timings = self.http_trace.read(index * claims.SLOT_STRIDE, row['launched'])
                row['http_timing'] = wallet_http.summarize(row, driver, timings, wallets, marks)
                wallet_http.verify(row)
        verify_measurements(row, self.direct, self.redis_wallet)
        if os.environ.get('SUITE') in KAFKA_ARMS:
            verify_queue(row, self.data['arm'] in QUEUE_PARTITIONS)
        verify_wait_evidence(row, self.data['arm'])
        if os.environ.get('SUITE') in commit_clock.SERVLET:
            verify_servlet_budget(row, self.data['arm'])
        if os.environ.get('SUITE') in commit_clock.LANES:
            row['admission_lanes'] = self.data['admission_lanes']
            verify_wallet_lanes(row, self.data['arm'])
        if os.environ.get('SUITE') in commit_clock.PRIMED:
            verify_catchup(row, self.data['arm'])
        if self.auth:
            row['auth'] = self.auth
        row.update(admission_summary(row, self.collected))
        row['audited'] = True
        if os.environ.get('SUITE') in SCHEDULE_ARMS and kind == 'probe':
            row['observation'] = schedule_observation(row, self.data['arm'])
        row['qualified'] = qualified(row)
        self.save()
        print(json.dumps(summary(row)), flush=True)
        return row['qualified']

    def prepare_wallet(self):
        self.phase('wallet listeners')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.dependencies()
        if self.redis_pair:
            cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw']
            require(lab.execute([*cli, 'CONFIG', 'SET', 'appendfsync', 'always']) == 'OK'
                    and lab.execute([*cli, 'CONFIG', 'GET', 'appendfsync']).splitlines() == ['appendfsync', 'always'],
                    'Redis pair requires AOF fsync on both stacks')
            self.data['durability']['redis'] = 'AOF always'
        if self.redis_wallet:
            self.sql((lab.ROOT / 'perf/chain/redis-wallet.sql').read_text(encoding='utf8'))
        elif self.direct:
            self.sql((lab.ROOT / 'perf/chain/direct-wallet.sql').read_text(encoding='utf8'))
            require(self.sql("SELECT id,direct_wallet FROM mall_coupon.coupon_template ORDER BY id") == '1001\t0\n1002\t0'
                    and self.sql("SELECT COLUMN_DEFAULT FROM information_schema.columns WHERE table_schema='mall_coupon' "
                                 "AND table_name='coupon_template' AND column_name='direct_wallet'") == '1',
                    'Existing templates or direct trial default changed')
        self.launch()
        if os.environ.get('SUITE') in commit_clock.REUSE:
            self.data['keep_alive_probe'] = issuer.observe_keep_alive(self.apps['coupon'])
            verify_keep_alive(self.data, self.data['arm'])
        if os.environ.get('SUITE') in commit_clock.LISTEN:
            raw = lab.execute(['ss', '-H', '-lnt', 'sport = :' + str(lab.PORTS['coupon'])])
            self.data['listen_backlog'] = check_listener(raw, self.data['arm'])
        if os.environ.get('SUITE') in commit_clock.SUITES:
            self.clock = commit_clock.CommitClock(self)
        self.probe()

    def run(self):
        self.prepare_wallet()
        plan = wallet_plan(self.steady, self.ceiling, self.data['arm'])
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
              'wallet_inserts', 'wallet_selects', 'template_selects', 'commits_per_1000', 'tracked_sql', 'qualified')
    result = {k: row[k] for k in subset}
    result.update(peak=row['peak'], delay_ms=row['delay_ms'], stop_at=row['stop_at'], client_cpu_cores=row['client_cpu_cores'],
                  durable_without_response=row['durable_without_response'], elapsed_ms=row['elapsed_ms'],
                  delivered_before_stop=row['delivered_before_stop'],
                  cores=row['cores'], sustained_growth=row['sustained_growth'], writes_past_end=row['writes']['past_end'],
                  db_commit_ms=row['sql'].get('mall_coupon:COMMIT:other', {}).get('mean_ms'))
    result.update(admission_summary(row, False))
    if 'observation' in row:
        result['observation'] = row['observation']
    if 'wallet_clock' in row:
        result['wallet_clock'] = row['wallet_clock']
        result['host_tcp_delta'] = row['host_tcp_delta']
        result['commit_backlog'] = row['commit_backlog']
        result['startup'] = row['writes'].get('startup')
        result['client_timing'] = row['writes']['timing']
        if 'pool' in row['writes']:
            result['preconnected_pool'] = row['writes']['pool']
        if 'catchup' in row['writes']:
            result['catchup'] = row['writes']['catchup']
    if 'wait_evidence' in row:
        result['wait_evidence'] = row['wait_evidence']
        if 'refresh_checked' in row['delta']:
            result['refresh'] = {k: row['delta']['refresh_' + k] for k in ('checked', 'delivered')}
        if 'grace_selected' in row['delta']:
            result['grace'] = {k: row['delta']['grace_' + k] for k in GRACE_COUNTERS}
    if 'initial_in_window' in row:
        if row.get('intake_only'):
            result.update({k: row[k] for k in ('intake_only', 'accepted', 'accepted_ms', 'accepted_scheduled_ms',
                                               'accepted_within_500ms', 'accepted_scheduled_within_500ms',
                                               'accepted_tail_ms', 'wallet_drain_upper_ms', 'post_client_observation_ms')})
        result['redispatches'] = row['delta']['redispatches']
        result.update(initial_in_window=row['initial_in_window'], initial_tps=row['initial_tps'],
                      window_tps=row['window_tps'], queue={k: row['delta']['redis_' + k] for k in QUEUE_METRICS})
    if 'client_connections' in row:
        result['client_connections'] = row['client_connections']
    if 'client_diagnostics' in row['writes']:
        diag = row['writes']['client_diagnostics']
        result.update(worst_delay=diag['worst_delay'], client_gc=diag['window']['gc'],
                      event_loop=diag['event_loop'], client_runnable_ms=diag['window']['main_runnable_ms'])
    if 'auth' in row:
        result.update(posts=row['launched'], http_calls=row['http_calls'],
                      **{k: row['delta'][k] for k in ('auth_checks', 'jwt_checks', 'auth_keys', 'auth_calls')})
    result['row_lock_ms'] = row['delta']['Innodb_row_lock_time']
    if 'redis_grants' in row:
        for key in ('redis_remaining', 'redis_grants', 'pending_grants', 'recovery_drain_ms'):
            result[key] = row[key]
        for key in ('redis_allocation_unknown', 'redis_commit_unconfirmed', 'redis_lookup_unconfirmed',
                    'redis_wallet_inserted_rows', 'redis_wallet_commits'):
            result[key] = row['delta'][key]
    return result


def verify_arm(data, arm):
    if os.environ.get('SUITE') in commit_clock.REUSE:
        verify_keep_alive(data, arm)
    if os.environ.get('SUITE') in commit_clock.LISTEN:
        require(data['listen_backlog'] == LISTEN_LIMITS[arm], 'Listener observation does not match the arm')
    steady = arm == 'ceiling'
    auth = 'plain' if steady else arm if arm in AUTH_ARMS else None
    ceiling = steady or auth is not None
    scale = os.environ.get('SUITE') in REDIS_SCALE_ARMS
    if scale:
        require(arm in selected_arms() and data['client_mode'] == 'shared'
                and data['second_stack'] is (arm != selected_arms()[0]),
                'Wrong Redis scale client or stack order')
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
            and data['receipt_clock'] == ('pending_only' if arm in INTAKE_ARMS else 'client_delivered')
            and data['limit_arm'] == 'direct'
            and (data['direct_batch'], data['servlet_limit'], data['linger_ms'], data['batch_wake_size'],
                 data['fetch_ms'], data['inflight_limit']) == (64, servlet_budget(arm), 12, 24 if arm in WAKE_24 else 8,
                                                            75, claims.WIDE_CLIENT),
            'Incorrect wallet comparison profile')
    require(data['probe']['replay']['wallet_rows'] == 1 and data['probe']['revocation']['wallet_rows'] == 8
            and data['probe']['denied'] == data['probe']['denied_replays'] == 8, 'Missing correctness probes')
    if os.environ.get('SUITE') in KAFKA_ARMS:
        require('redispatches' in data['probe']['auth_delta'], 'Missing probe async dispatch evidence')
    if auth or os.environ.get('SUITE') in KAFKA_ARMS:
        verify_probe_auth(data['probe']['auth_delta'], True)
        require(data['probe']['checks'] == data['probe']['auth_delta']['jwt_checks'], 'Stored probe checks differ')
    durability = data['durability']
    redis_pair = any(name in REDIS_ARMS for name in selected_arms())
    if redis_pair:
        require(data['issuer_target'] == wallet_plan(False, False, arm)[-1][1], 'Unexpected Redis comparison target')
    require(durability['mysql'] in (['1', '1', '1', 'ON'], ['1'] * 4)
            and durability['redis'] == ('AOF always' if redis_pair else 'AOF everysec')
            and durability['acks'] == 'all' and durability['replicas'] == 3 and durability['min_isr'] == 2,
            'Missing durable stack')
    rows = data['stages']
    plan = wallet_plan(steady, ceiling, arm)
    if burst_rate():
        require(data['issuer_target'] == burst_rate(), 'Unexpected fixed wallet rate')
    require(0 < len(rows) <= len(plan), 'Invalid number of cohorts')
    if ceiling and len(rows) < len(plan):
        require(not rows[-1]['qualified'], 'Wallet ceiling stopped before an unqualified cohort')
    if os.environ.get('SUITE') in REDIS_SCALE_ARMS and len(rows) < len(plan):
        require(not may_continue(rows[-1]), 'Incomplete wallet ceiling after eligible warmup')
    for index, row in enumerate(rows):
        commit_clock.verify_execution(row)
        require(('http_timing' in row) == (trace_http() and not row['failures']), 'Missing or unexpected HTTP timing')
        if 'http_timing' in row:
            wallet_http.verify(row)
        require(('wallet_clock' in row) == (os.environ.get('SUITE') in commit_clock.SUITES),
                'Missing or unexpected post-commit measurement')
        if 'wallet_clock' in row:
            verify_startup(row)
            verify_client_timing(row)
            require(set(row['host_tcp_delta']) == {'ListenOverflows', 'ListenDrops', 'TCPSynRetrans', 'TCPTimeouts'}
                    and all(type(n) is int and n >= 0 for n in row['host_tcp_delta'].values()),
                    'Missing host TCP deltas')
        require((row['kind'], row['rate'], row['seconds']) == plan[index] and row['audited']
                and row['planned'] == row['rate'] * row['seconds'] and row['qualified'] == qualified(row)
                and (index + 1 == len(rows) or may_continue(row)),
                'Unverified, malformed or extra measurement after pressure')
        verify_measurements(row, arm != 'async', arm in REDIS_ARMS)
        if os.environ.get('SUITE') in KAFKA_ARMS:
            require('redispatches' in row['delta'], 'Missing cohort async dispatch evidence')
            if arm in QUEUE_PARTITIONS:
                require(data['queue_assignment'] == [QUEUE_PARTITIONS[arm] // 2] * 2, 'Unexpected delivery partition assignment')
            verify_queue(row, arm in QUEUE_PARTITIONS)
            complete = row['planned'] == row['launched'] and not row['stop'] and not row['failures']
            intake = arm in INTAKE_ARMS
            require(row.get('intake_only', False) is intake, 'Unexpected receipt measurement')
            observed = sum(t['accepted' if intake else 'delivered'] for t in row['timeline'][:row['seconds']])
            if intake:
                require(row['initial_in_window'] == observed and row['observed_delivered'] is None
                        and row['accepted'] == row['pending'] == sum(t['accepted'] for t in row['timeline'])
                        and not row['polls'] and not row['delta']['redispatches']
                        and row['wallet_drain_upper_ms'] >= 0, 'Invalid intake reconciliation')
            require(0 <= row['initial_in_window'] <= row['launched']
                    and row['initial_tps'] == (round(row['initial_in_window'] / row['seconds'], 3) if complete else None)
                    and row['window_tps'] == (round(observed / row['seconds'], 3) if complete and not intake else None),
                    'Invalid window rates')
        verify_wait_evidence(row, arm)
        if os.environ.get('SUITE') in commit_clock.GRACE:
            verify_grace(row, arm)
        if os.environ.get('SUITE') in commit_clock.SERVLET:
            verify_servlet_budget(row, arm)
        if os.environ.get('SUITE') in commit_clock.REUSE:
            verify_servlet_budget(row, arm)
        if os.environ.get('SUITE') in commit_clock.LANES:
            verify_wallet_lanes(row, arm)
        if os.environ.get('SUITE') in commit_clock.PRIMED:
            verify_catchup(row, arm)
        if os.environ.get('SUITE') in SCHEDULE_ARMS and row['kind'] == 'probe':
            require(row['observation'] == schedule_observation(row, arm), 'Changed scheduling evidence')
        else:
            require('exploration' not in row['writes'] and 'observation' not in row, 'Unexpected exploration')
        if auth:
            require(row['auth'] == auth and row['http_calls'] == row['launched'], 'Incorrect wallet auth workload')
        if ceiling or scale:
            require(row['client_connections'] == connection_summary(row['writes'], index),
                    'Stored wallet session connection counts differ')
        if scale:
            issuer.verify_client_diagnostics(row, 'buffer')
        if arm == 'pool2p':
            check_socket_counts(row, steady=True)
            if 'pool' in row['writes']:
                require(row['client_connections']['idle_before'] == 0
                        and row['client_connections']['idle_after'] == row['writes']['pool']['free'],
                        'Wrong preconnected pool idle counts')
        elif 'wallet_clock' in row:
            require('pool' not in row['writes'], 'Unrequested wallet preconnection')
        if burst_rate():
            check_socket_counts(row)
        if steady:
            issuer.verify_client_diagnostics(row, 'buffer' if burst_rate() else 'array')
        require(all(row.get(k) == v for k, v in admission_summary(row, arm == 'collected').items()),
                'Stored admission batch or wait counts differ')
    require(data['passed'] == (len(rows) == len(plan) and all(r['qualified'] for r in rows[1:])),
            'Wrong experiment verdict')


def compare(arms):
    require(len(selected_arms()) == 2, 'Wallet comparison requires two arms, got a single-stack trial')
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
    if suite in REDIS_PAIR_SUITES or suite in REDIS_SCALE_ARMS:
        require(tuple(order) == selected_arms(), 'Unexpected execution order for Redis issuance comparison')
    for field in ('single_host', 'machine', 'cpu_set', 'processors_per_service', 'java', 'application_compilation_flags',
                  'durability', 'issuer_heap', 'issuer_redo_bytes', 'issuer_codec', 'issue_fetch_min_bytes',
                  'issuer_bound_producer_ms', 'revocation_wait_us', 'reconcile_initial_ms', 'partitions',
                  'issue_workers', 'coupon_pool', 'snapshot_mode', 'wallet_arm', 'ledger_arm', 'preflight_mode'):
        require(first[field] == second[field], 'Mismatched comparison field ' + field)
    report = dict(revision=first['revision'], passed=all(a['passed'] for a in arms),
                  order=order, arms={a['arm']: [summary(r) for r in a['stages']] for a in arms})
    if suite in SCHEDULE_ARMS:
        require(all(len(a['stages']) == len(SCHEDULE_PLAN) for a in arms), 'Incomplete scheduling comparison')
        report['passed'] = None
        report['strict_qualified'] = next(a['passed'] for a in arms if a['arm'] == 'redis24')
        report['observation_complete'] = next(a['stages'][-1]['observation']['full_window']
                                              for a in arms if a['arm'] == 'explore24')
    elif suite in REDIS_SCALE_ARMS:
        report['highest_qualified_rate'] = {
            a['arm']: max((r['rate'] for r in a['stages'] if r['kind'] == 'probe' and r['qualified']), default=None)
            for a in arms}
        if any(arm in INTAKE_ARMS for arm in order):
            report['rate_clocks'] = {a['arm']: a['receipt_clock'] for a in arms}
            if suite in commit_clock.TARGET and suite not in commit_clock.REUSE:
                report['target_qualified'] = {a['arm']: a['passed'] for a in arms}
            elif suite in commit_clock.REUSE:
                report['connection_limits'] = {a['arm']: a['keep_alive_probe']['requests'] for a in arms}
            else:
                report['passed'] = None
    return report


def main(action):
    lab.check_host()
    commit_clock.sampling()
    if action == 'compare':
        require(len(selected_arms()) == 2, 'Wallet comparison requires two arms, got a single-stack trial')
        report = compare([json.loads((OUTPUT / f'wallet-{arm}.json').read_text(encoding='utf8')) for arm in selected_arms()])
        (OUTPUT / 'wallet-comparison.json').write_text(json.dumps(report, allow_nan=False), encoding='utf8')
        print(json.dumps(report), flush=True)
        if os.environ.get('SUITE') in REDIS_SCALE_ARMS:
            if os.environ['SUITE'] in SCHEDULE_ARMS:
                require(report['observation_complete'], 'Exploration did not reach the end of its window')
            else:
                print('Highest qualified inputs', json.dumps(report['highest_qualified_rate']), flush=True)
                if os.environ['SUITE'] in commit_clock.REUSE:
                    print('Measured requests per connection limit', json.dumps(report['connection_limits']), flush=True)
                    require(report['passed'], 'One or both connection ladders stopped at an unqualified cohort')
                elif os.environ['SUITE'] in commit_clock.TARGET:
                    print('Fixed 4000/s probe and steady', json.dumps(report['target_qualified']), flush=True)
                    require(report['passed'], 'Both arms must qualify for the 30 s and 60 s target windows')
                require(all(report['highest_qualified_rate'].values()), 'No qualifying capacity sample for one or more arms')
            for stages in report['arms'].values():
                require(all(not row['failures'] and not row.get('pending_grants') and not row['durable_without_response']
                            and row['launched'] == row.get('accepted', row['observed_delivered']) == row['wallet_rows'] for row in stages),
                        'Ceiling measurement has unresolved delivery or request failure')
            return
        require(report['passed'], 'Both stacks must sustain the complete target before claiming a comparison')
        return
    with ExitStack() as stack:
        runner = WalletTrial(stack, action)
        try:
            runner.run()
            verify_arm(runner.data, action)
            if runner.burst:
                burst_report(runner.data)
            if action == 'ceiling' or os.environ.get('SUITE') in commit_clock.LADDERS:
                require(runner.data['passed'], 'Wallet ceiling stopped at an unqualified cohort')
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Wallet trial failed during', runner.data['phase'], type(error).__name__,
                  str(error)[:150] if isinstance(error, RuntimeError) else '')
            raise SystemExit(1) from None


if __name__ == '__main__':
    main(sys.argv[1])
