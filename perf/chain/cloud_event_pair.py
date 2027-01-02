import json
import os
import re
import time
from contextlib import ExitStack

import cloud_background
import cloud_checkout as lab
import cloud_component
import cloud_issuer_threads
import cloud_paths
import cloud_profile
from cloud_checkout import require
from cloud_orders import wait_for_reuse
from cloud_wallet_capacity import (
    ACK_PAIR, ASSIST_PAIRS, ASYNC_BATCH_PAIRS, BROKER_PAIRS, COMPAT_PAIRS, COUPON_FETCH, CPU_SAMPLE, CREATED_PAIR,
    CRYPTO_PAIRS, DEBIT_PAIRS, EVENT_PAIR, FETCH_PAIRS, HEADER_PAIRS,
    HOLD_PAIRS, IDLE_CONVERGE_PAIRS, IDLE_PAIR, INDEX_PAIRS, INTAKE_PAIR, JIT_PAIR, KAFKA_POLL_PAIRS, LEAN_BROKER_PAIRS,
    LEAN_POLL_PAIRS, LOCAL_QUOTA_PAIRS, LOW_WRITE_PAIRS, MERCHANT_PAIRS, ORDER_FAST_PAIRS, ORDER_FETCH, ORDER_OFFSET,
    ORDER_PAIRS, ORDER_CODEC, ORDER_WIDTH, PAYMENT_PAIRS, SHARE_PAIRS, SUBMIT_PAIRS, WALLET_FETCH,
    WalletCapacityCheckout, require_mode, stage_stop_reasons,
)


PROFILES = {
    EVENT_PAIR: ('baseline', 'batch'),
    ACK_PAIR: ('ack', 'baseline'),
    IDLE_PAIR: ('baseline', 'idle'),
    CREATED_PAIR: ('reuse', 'baseline'),
    INTAKE_PAIR: ('early', 'baseline'),
    JIT_PAIR: ('baseline', 'tiered'),
    CPU_SAMPLE: ('baseline',),
    COUPON_FETCH[0]: ('baseline', 'long'),
    COUPON_FETCH[1]: ('long', 'baseline'),
    WALLET_FETCH[0]: ('baseline', 'long'),
    WALLET_FETCH[1]: ('long', 'baseline'),
    DEBIT_PAIRS[0]: ('baseline', 'guarded'),
    DEBIT_PAIRS[1]: ('guarded', 'baseline'),
    HOLD_PAIRS[0]: ('baseline', 'hold'),
    HOLD_PAIRS[1]: ('hold', 'baseline'),
    SUBMIT_PAIRS[0]: ('baseline', 'local'),
    SUBMIT_PAIRS[1]: ('local', 'baseline'),
    INDEX_PAIRS[0]: ('baseline', 'omit'),
    INDEX_PAIRS[1]: ('omit', 'baseline'),
    SHARE_PAIRS[0]: ('baseline', 'shared'),
    SHARE_PAIRS[1]: ('shared', 'baseline'),
    COMPAT_PAIRS[0]: ('baseline', 'compact'),
    COMPAT_PAIRS[1]: ('compact', 'baseline'),
    ASSIST_PAIRS[0]: ('baseline', 'assist'),
    ASSIST_PAIRS[1]: ('assist', 'baseline'),
    BROKER_PAIRS[0]: ('baseline', 'broker-c1'),
    BROKER_PAIRS[1]: ('broker-c1', 'baseline'),
    ORDER_FETCH[0]: ('baseline', 'fill'),
    ORDER_FETCH[1]: ('fill', 'baseline'),
    ORDER_OFFSET[0]: ('baseline', 'offset'),
    ORDER_OFFSET[1]: ('offset', 'baseline'),
    ORDER_WIDTH[0]: ('baseline', 'singlelane'),
    ORDER_WIDTH[1]: ('singlelane', 'baseline'),
    MERCHANT_PAIRS[0]: ('baseline', 'merchant'),
    MERCHANT_PAIRS[1]: ('merchant', 'baseline'),
    ORDER_CODEC[0]: ('baseline', 'uncompressed'),
    ORDER_CODEC[1]: ('uncompressed', 'baseline'),
    HEADER_PAIRS[0]: ('baseline', 'headers'),
    HEADER_PAIRS[1]: ('headers', 'baseline'),
    CRYPTO_PAIRS[0]: ('baseline', 'crypto'),
    CRYPTO_PAIRS[1]: ('crypto', 'baseline'),
    KAFKA_POLL_PAIRS[0]: ('baseline', 'kafkapoll'),
    KAFKA_POLL_PAIRS[1]: ('kafkapoll', 'baseline'),
    ORDER_FAST_PAIRS[0]: ('baseline', 'orderfast'),
    ORDER_FAST_PAIRS[1]: ('orderfast', 'baseline'),
    LOW_WRITE_PAIRS[0]: ('baseline', 'lowwrite'),
    LOW_WRITE_PAIRS[1]: ('lowwrite', 'baseline'),
    LEAN_POLL_PAIRS[0]: ('baseline', 'leanpoll'),
    LEAN_POLL_PAIRS[1]: ('leanpoll', 'baseline'),
    ASYNC_BATCH_PAIRS[0]: ('baseline', 'asyncbatch'),
    ASYNC_BATCH_PAIRS[1]: ('asyncbatch', 'baseline'),
    LEAN_BROKER_PAIRS[0]: ('baseline', 'leanbroker'),
    LEAN_BROKER_PAIRS[1]: ('leanbroker', 'baseline'),
    IDLE_CONVERGE_PAIRS[0]: ('baseline', 'idleconverge'),
    IDLE_CONVERGE_PAIRS[1]: ('idleconverge', 'baseline'),
    LOCAL_QUOTA_PAIRS[0]: ('baseline', 'localquota'),
    LOCAL_QUOTA_PAIRS[1]: ('localquota', 'baseline'),
}
TRIALS = {suite: next(p for p in profiles if p != 'baseline') for suite, profiles in PROFILES.items() if len(profiles) > 1}
PROBES = (10, 20)
JIT_CONDITIONING = (('primer', 5, 20),) * 4 + (('primer', 10, 30),)
OBSERVED_PAIRS = (CREATED_PAIR, INTAKE_PAIR, JIT_PAIR, CPU_SAMPLE, *FETCH_PAIRS, *PAYMENT_PAIRS)
HOLD_METRICS = ('at_capacity', 'above_half_at_capacity', 'recovery_pressure', 'recovery_held')
CUT_TRIGGERS = ('failures', 'severe', 'tail')
COUPON_GROUPS = dict(claim='coupon-claim-consumer-group', issue='coupon-issue-v2-group', paid='coupon-order-paid-group')
CREATED_METRICS = ('sent', 'skipped', 'reused', 'acked')
DENIAL_REASONS = ('urgent_cut', 'recent_cut', 'failures', 'severe_latency', 'hard_cap', 'reserve_exhausted')


def probe_rates(suite):
    if suite in PAYMENT_PAIRS:
        return (*PROBES, 40, 80)
    return (*PROBES, 40) if suite in (INTAKE_PAIR, JIT_PAIR, CPU_SAMPLE, *FETCH_PAIRS) else PROBES


def coupon_fetch_flags(extended, wallet=False, wait_ms=500):
    base = '--spring.kafka.consumer.properties[fetch.'
    if wallet:
        return coupon_fetch_flags(True, wait_ms=wait_ms) + [
            '--mall.coupon.redis-wallet.fetch-min-bytes=' + ('1' if extended else '4096'),
            '--mall.coupon.redis-wallet.fetch-max-wait-ms=' + (str(wait_ms) if extended else '8')]
    return [base + 'min.bytes]=' + ('1' if extended else '16384'),
            base + 'max.wait.ms]=' + (str(wait_ms) if extended else '30')]


def coupon_polls(payload):
    return cloud_background.group_counters(payload, COUPON_GROUPS, [4, 4]) | cloud_background.group_counters(
        payload, dict(wallet='coupon-wallet-grant-v1-group'), [1, 1])


def coupon_activity(delta):
    return cloud_background.activity(delta, (*COUPON_GROUPS, 'wallet'), 2)


def recovery_observation(delta, enabled):
    decisions = {key: delta['decision_' + key] for key in HOLD_METRICS}
    cuts = {key: delta['cuts_' + key] for key in CUT_TRIGGERS}
    require(min(decisions.values()) >= 0 and min(cuts.values()) >= 0, 'Payment recovery counter reset')
    require(decisions['above_half_at_capacity'] == 0, 'Intake share exceeded half at payment capacity')
    require(decisions['recovery_held'] == (decisions['recovery_pressure'] if enabled else 0),
            'Unverified payment recovery hold')
    return dict(intake=decisions, urgent=cuts)


def index_evidence(row, omit):
    delta = row['delta']
    skipped = delta['wallet_eviction_omitted']
    require(skipped >= 0 and (omit or skipped == 0) and delta['wallet_redis'] == 0
            and delta['wallet_eviction_error'] == 0, 'Unexpected wallet index access or eviction')
    evictions = row['timers']['coupon'].get('mall_coupon_lock_stage:post_commit_evict', {})
    if row['kind'] == 'probe' and row['verified_payments'] == row['planned']:
        require(evictions.get('count') == row['planned'] and (not omit or skipped >= row['planned']),
                'Insufficient wallet eviction coverage')
    return dict(omitted_users=skipped, lock_cleanup=evictions)


def submit_evidence(row, local):
    delta = row['delta']
    selected, other = ('local', 'redis') if local else ('redis', 'local')
    calls = delta['submit_' + selected]
    attested = delta['attested']
    require(calls >= 0 and attested >= 0 and delta['submit_' + other] == 0, 'Mixed submit guards or reset')
    timers = row['timers']['gateway']
    result = dict(scope=selected, admitted=calls, attested=attested)
    if row['kind'] == 'probe' and row['verified_payments'] == row['planned']:
        require(calls == attested == row['verified_payments'], 'Submit or signed payment coverage mismatch')
        for parent, parts in cloud_profile.PAYMENT_DETAILS.items():
            stages = [timers.get('mall_gateway_payment_stage:' + parent)]
            stages.extend(timers.get('mall_gateway_payment_detail:' + phase) for phase in parts)
            require(all(t and t['count'] == attested for t in stages)
                    and abs(stages[0]['total_ms'] - sum(t['total_ms'] for t in stages[1:]))
                    <= cloud_profile.PHASE_CLOSURE_TOLERANCE_MS, 'Incomplete gateway payment detail')
    return result


def capture_options(enabled):
    state = str(enabled).lower()
    return ['--mall.order.payment.capture-batches=' + state,
            '--mall.order.payment.guarded-batches=' + state,
            '--mall.order.payment.capture-workers=' + ('2' if enabled else '1'),
            '--mall.order.payment.capture-assist=' + state]


def live_capture(row, enabled):
    groups, posted = row['capture_groups'], row['verified_payments']
    require(row['assist_trial'] and groups['guarded']['launched'] == row['launched']
            and groups['locked']['launched'] == 0 and row['captured'] <= posted <= row['requests'].get('pay', 0),
            'Unexpected receipt cohort')
    sample = dict(row, timers=row['timers']['order'], posted=posted, unknown_confirmed=posted - row['captured'])
    evidence = cloud_component.capture_evidence(sample, 2 if enabled else 0)
    assist = cloud_component.assist_evidence(dict(sample, capture_evidence=evidence), enabled)
    return dict(queue=evidence, assist=assist, payment_attempts=row['requests'].get('pay', 0),
                observed_capture=row['captured'], posted=posted,
                queue_ms=sample['timers'].get('mall_order_payment_capture_queue', {}).get('mean_ms'))


def debit_evidence(row, guarded):
    paid = row['verified_payments']
    expected, other = ('guarded', 'locked') if guarded else ('locked', 'guarded')
    timers = row['timers']['order']
    prefix = 'mall_order_payment_capture_single_duration:'
    actual = timers.get(prefix + expected) or {}
    opposite = timers.get(prefix + other) or {}
    groups = row['capture_groups']
    delta = row['delta']
    require(groups[expected]['launched'] == row['launched'] and groups[other]['launched'] == 0
            and opposite.get('count', 0) == 0, 'Mixed payment strategies in one arm')
    if paid == row['planned']:
        require(groups[expected]['posted'] == actual.get('count') == paid
                and delta['guarded_committed'] == (paid if guarded else 0)
                and delta['guarded_rechecked'] == 0, 'Unverified payment execution path')
    return dict(strategy=expected, duration=actual, committed=delta['guarded_committed'],
                rechecked=delta['guarded_rechecked'], order_selects=row['sql_statements'].get(
                    'mall_order:SELECT:seckill_order', {}).get('count'))


def assert_compilation_profile(flags, tiered):
    require(flags == ([] if tiered else lab.compilation_flags('smoke')), 'Incorrect benchmark compiler settings')


def verify_running_compilers(apps, tiered):
    require(set(apps) == {'order', 'coupon', 'seckill', 'gateway'}, 'Not all application JVMs are live')
    verified = {}
    for name, process in apps.items():
        cmd = lab.Path(f'/proc/{process.pid}/cmdline').read_bytes().decode().split(chr(0))
        require('-jar' in cmd, 'No application jar in JVM command')
        flags = [flag for flag in cmd[:cmd.index('-jar')]
                 if flag.startswith(('-XX:TieredStopAtLevel=', '-XX:CICompilerCount=', '-XX:-TieredCompilation'))]
        assert_compilation_profile(flags, tiered)
        verified[name] = flags
    return verified


def valid_offsets(offsets, empty, expected=0):
    return (isinstance(offsets, dict) and set(offsets) == set(cloud_background.TOPICS)
            and all(isinstance(offsets[k], list) and len(offsets[k]) == 8 and all(type(v) is int and v >= 0 for v in offsets[k])
                    for k in cloud_background.TOPICS) and sum(offsets['legacy']) == sum(offsets['sql']) == 0
            and (sum(offsets['current']) == 0 if empty else sum(offsets['current']) >= expected))


BROKERS = ('1', '2', '3')


def live_broker_flags(pids, tiered):
    results = {}
    for name in BROKERS:
        command = lab.Path(f'/proc/{pids[name]}/cmdline').read_bytes().split(b'\0')
        require(b'kafka.Kafka' in command, 'Missing Kafka JVM')
        flags = [arg.decode('ascii') for arg in command[:command.index(b'kafka.Kafka')]
                 if arg.startswith((b'-XX:TieredStopAtLevel=', b'-XX:CICompilerCount=', b'-XX:-TieredCompilation'))]
        assert_compilation_profile(flags, tiered)
        results[name] = flags
    return results


def expected_affinity(cpu_set, shared):
    servers = sorted(map(int, cpu_set['services'].split(',')))
    client = int(cpu_set['client'])
    require(len(set(servers)) == len(servers) == 3 and client not in servers, 'Expected three service CPUs and one driver CPU')
    brokers = sorted([*servers, client]) if shared else servers
    return {name: (brokers if name in BROKERS else servers)
            for name in (*BROKERS, 'mysql', 'redis', 'order', 'coupon', 'gateway', 'seckill')}


def validate_width(arm, width):
    require(arm.get('partitions') == width and arm.get('buckets') == 1, 'Unexpected activity or coupon width')
    for stage in arm['stages']:
        evidence = stage.get('partition_evidence') or {}
        require(evidence.get('activity_partitions') == width and evidence.get('topic_partitions') == 8
                and evidence.get('verified_records') == stage['final_counts']['orders'],
                'Activity routing evidence does not match committed orders')


def validate_arms(control, trial):
    require(control.get('passed') is True and trial.get('passed') is True, 'Both arms must reconcile')
    suite = control.get('experiment')
    require(suite in TRIALS and trial.get('experiment') == suite and control['batch_profile'] == 'baseline'
            and trial['batch_profile'] == TRIALS[suite], 'Unexpected comparison arms')
    for key in ('revision', 'cpu_set', 'durability', 'inflight_limit', 'payment_priority', 'sales_policy'):
        require(control.get(key) is not None and control[key] == trial.get(key), 'Mismatched event comparison: ' + key)
    if suite in ORDER_WIDTH:
        validate_width(control, 4)
        validate_width(trial, 1)
    else:
        require(control.get('partitions') is not None and control['partitions'] == trial.get('partitions'),
                'Mismatched event comparison: partitions')
    require((control['outbox_wake_delay_ms'], trial['outbox_wake_delay_ms']) ==
            ((100, 100) if suite in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) else
             (25, 75 if suite == EVENT_PAIR else (100 if suite in ASYNC_BATCH_PAIRS else 25))),
            'Unexpected outbox delays')
    if suite in OBSERVED_PAIRS:
        for arm in (control, trial):
            expected_reuse = (suite in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)
                              or arm['batch_profile'] in ('reuse', 'leanpoll', 'asyncbatch'))
            require(arm.get('early_intake') == (arm['batch_profile'] == 'early')
                    and arm.get('reuse_created') == expected_reuse,
                    'Unexpected checkout treatment')
    if suite in PAYMENT_PAIRS:
        for arm in (control, trial):
            percent = 100 if suite in ASSIST_PAIRS or arm['batch_profile'] == 'guarded' else 0
            if suite in KAFKA_POLL_PAIRS:
                expected_coupon = coupon_fetch_flags(arm['batch_profile'] == 'kafkapoll', wallet=True)
            elif suite in LOCAL_QUOTA_PAIRS:
                expected_coupon = coupon_fetch_flags(True, wallet=True, wait_ms=2000)
            elif suite in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS):
                expected_coupon = coupon_fetch_flags(
                    True, wallet=True, wait_ms=2000 if arm['batch_profile'] in ('leanbroker', 'idleconverge') else 500)
            elif suite in (*ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS):
                expected_coupon = coupon_fetch_flags(True, wallet=True)
            else:
                expected_coupon = coupon_fetch_flags(True)
            require(arm.get('guarded_capture_percent') == percent and arm.get('coupon_flags') == expected_coupon,
                    'Changed debit or coupon settings')
            if suite in ASSIST_PAIRS:
                require(arm.get('assist_enabled') == (arm['batch_profile'] == 'assist'), 'Changed receipt batch mode')
            if suite in HOLD_PAIRS:
                require(arm.get('hold_recovery') == (arm['batch_profile'] == 'hold'), 'Changed payment recovery mode')
            if suite in SUBMIT_PAIRS:
                require(arm.get('local_submit') == (arm['batch_profile'] == 'local'), 'Changed submit guard')
            if suite in INDEX_PAIRS:
                require(arm.get('omit_eviction') == (arm['batch_profile'] == 'omit'), 'Changed wallet index policy')
    if suite in SHARE_PAIRS:
        for arm in (control, trial):
            expected = expected_affinity(arm['cpu_set'], arm['batch_profile'] == 'shared')
            require(arm.get('process_affinity') == expected, 'Unverified benchmark CPU placement')
    if suite in COMPAT_PAIRS:
        for arm, workers in ((control, 8), (trial, 1)):
            require(arm.get('compatibility_workers') == workers, 'Unexpected compatibility consumer count')
    if suite in ORDER_PAIRS:
        for arm in (control, trial):
            require(arm['create_settings'] == order_settings(arm['batch_profile'])
                    and arm['group_positions'] == arm['end_offsets']['current'], 'Missing final order group evidence')
    if suite in ORDER_CODEC:
        for arm, codec in ((control, 'lz4'), (trial, 'none')):
            verify_order_segments(arm, codec)
    if suite in HEADER_PAIRS:
        require(control.get('combine_trace') is False and trial.get('combine_trace') is True,
                'Unexpected gateway header settings')
    if suite in CRYPTO_PAIRS:
        require(control.get('fast_crypto') is False and trial.get('fast_crypto') is True,
                'Unexpected fast crypto settings')
    if suite in KAFKA_POLL_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is False and trial.get('kafka_poll_opt') is True
                and control.get('compatibility_workers') == 8 and trial.get('compatibility_workers') == 1,
                'Unexpected Kafka poll reduction settings')
    if suite in ORDER_FAST_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is True and trial.get('kafka_poll_opt') is True
                and control.get('compatibility_workers') == 1 and trial.get('compatibility_workers') == 1
                and control.get('order_fast_opt') is False and trial.get('order_fast_opt') is True,
                'Unexpected order fast path settings')
    if suite in LOW_WRITE_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is True and trial.get('kafka_poll_opt') is True
                and control.get('order_fast_opt') is True and trial.get('order_fast_opt') is True
                and control.get('compatibility_workers') == 1 and trial.get('compatibility_workers') == 1
                and control.get('low_write_opt') is False and trial.get('low_write_opt') is True,
                'Unexpected low-write optimization settings')
    if suite in LEAN_POLL_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is True and trial.get('kafka_poll_opt') is True
                and control.get('order_fast_opt') is True and trial.get('order_fast_opt') is True
                and control.get('low_write_opt') is True and trial.get('low_write_opt') is True
                and control.get('compatibility_workers') == 1 and trial.get('compatibility_workers') == 1
                and control.get('lean_poll_opt') is False and trial.get('lean_poll_opt') is True,
                'Unexpected lean-poll optimization settings')
    if suite in ASYNC_BATCH_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is True and trial.get('kafka_poll_opt') is True
                and control.get('order_fast_opt') is True and trial.get('order_fast_opt') is True
                and control.get('low_write_opt') is True and trial.get('low_write_opt') is True
                and control.get('compatibility_workers') == 1 and trial.get('compatibility_workers') == 1
                and control.get('async_batch_opt') is False and trial.get('async_batch_opt') is True,
                'Unexpected async-batch optimization settings')
    if suite in LEAN_BROKER_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is True and trial.get('kafka_poll_opt') is True
                and control.get('order_fast_opt') is True and trial.get('order_fast_opt') is True
                and control.get('low_write_opt') is True and trial.get('low_write_opt') is True
                and control.get('async_batch_opt') is True and trial.get('async_batch_opt') is True
                and control.get('compatibility_workers') == 1 and trial.get('compatibility_workers') == 1
                and control.get('durable_concurrency') == 8 and trial.get('durable_concurrency') == 4
                and control.get('lean_broker_opt') is False and trial.get('lean_broker_opt') is True,
                'Unexpected lean-broker optimization settings')
    if suite in IDLE_CONVERGE_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is True and trial.get('kafka_poll_opt') is True
                and control.get('order_fast_opt') is True and trial.get('order_fast_opt') is True
                and control.get('low_write_opt') is True and trial.get('low_write_opt') is True
                and control.get('async_batch_opt') is True and trial.get('async_batch_opt') is True
                and control.get('compatibility_workers') == 1 and trial.get('compatibility_workers') == 1
                and control.get('durable_concurrency') == 8 and trial.get('durable_concurrency') == 8
                and control.get('idle_converge_opt') is False and trial.get('idle_converge_opt') is True,
                'Unexpected idle-converge optimization settings')
    if suite in LOCAL_QUOTA_PAIRS:
        require(control.get('fast_crypto') is True and trial.get('fast_crypto') is True
                and control.get('kafka_poll_opt') is True and trial.get('kafka_poll_opt') is True
                and control.get('order_fast_opt') is True and trial.get('order_fast_opt') is True
                and control.get('low_write_opt') is True and trial.get('low_write_opt') is True
                and control.get('async_batch_opt') is True and trial.get('async_batch_opt') is True
                and control.get('idle_converge_opt') is True and trial.get('idle_converge_opt') is True
                and control.get('compatibility_workers') == 1 and trial.get('compatibility_workers') == 1
                and control.get('durable_concurrency') == 8 and trial.get('durable_concurrency') == 8
                and control.get('local_quota_opt') is False and trial.get('local_quota_opt') is True,
                'Unexpected local-quota optimization settings')
    if suite in MERCHANT_PAIRS:
        for arm, wait in ((control, 0), (trial, 64)):
            require(arm.get('merchant_wait_ms') == wait and arm.get('merge_merchant_poll') is True
                    and arm.get('await_posting') is True, 'Unexpected merchant lookup or fetch setting')
    if suite in BROKER_PAIRS:
        for arm, expected in ((control, []), (trial, lab.compilation_flags('smoke'))):
            assert_compilation_profile(arm['application_compilation_flags'], False)
            require(arm.get('broker_compilers') == dict.fromkeys(BROKERS, expected), 'Broker JVM flags differ')
            for row in arm['stages']:
                if row['kind'] == 'probe':
                    observed = row.get('broker_scheduler', {})
                    require(set(observed) == set(BROKERS)
                            and all(sum(g['runtime_ms'] for g in stats.values()) > 0 for stats in observed.values()),
                            'Missing Kafka scheduler sample')
    if suite in FETCH_PAIRS:
        for arm, extended in ((control, False), (trial, True)):
            require(arm.get('coupon_flags') == coupon_fetch_flags(extended, suite in WALLET_FETCH),
                    'Unexpected coupon consumer flags')
            if suite in WALLET_FETCH:
                require(arm.get('guarded_capture_percent') == 0, 'Unexpected debit rollout')
            idle = arm.get('idle_coupon_polls', {})
            require(arm.get('coupon_idle_seconds', 0) >= 4 and set(idle) == {*COUPON_GROUPS, 'wallet'}
                    and all(g['fetch'] > 0 for g in idle.values()),
                    'Missing idle coupon measurements')
        observed_groups = ('wallet',) if suite in WALLET_FETCH else ('claim', 'issue')
        for kind in observed_groups:
            rates = [data['idle_coupon_polls'][kind]['fetch'] / data['coupon_idle_seconds']
                     for data in (control, trial)]
            require(rates[1] < rates[0] / 2, 'Coupon consumer idle fetch reduction not observed')
    if suite == JIT_PAIR:
        for arm, tiered in ((control, False), (trial, True)):
            assert_compilation_profile(arm['application_compilation_flags'], tiered)
            require(arm['observed_compilation'] == {
                k: arm['application_compilation_flags'] for k in ('order', 'coupon', 'seckill', 'gateway')
            }, 'JVM flags differ between services')
            primers = [r for r in arm['stages'] if r['kind'] == 'primer']
            require(tuple((r['kind'], r['rate'], r['seconds']) for r in primers) == JIT_CONDITIONING
                    and all(r['verified_payments'] == r['planned'] == r['rate'] * r['seconds']
                            and not stage_stop_reasons(r) for r in primers), 'Incomplete JIT conditioning')
    if suite == IDLE_PAIR or suite in OBSERVED_PAIRS:
        expected_ctrl_bg = cloud_background.settings(
            suite in OBSERVED_PAIRS, wait_ms=2000 if suite in LOCAL_QUOTA_PAIRS else 500)
        expected_trial_bg = cloud_background.settings(
            True, wait_ms=2000 if suite in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) else 500)
        require(control.get('background_order_flags') == expected_ctrl_bg
                and trial.get('background_order_flags') == expected_trial_bg, 'Unexpected background settings')
        for arm in (control, trial):
            idle, orders = arm.get('idle_consumers'), sum((r.get('final_counts') or {}).get('orders', 0) for r in arm['stages'])
            act = idle.get('activity') if isinstance(idle, dict) else None
            require(isinstance(idle, dict) and isinstance(idle.get('seconds'), (int, float)) and idle['seconds'] >= 4
                    and isinstance(act, dict) and set(act) == set(cloud_background.GROUPS)
                    and all(isinstance(act[k], dict) and type(act[k].get('fetch')) is int and act[k]['fetch'] > 0 for k in cloud_background.GROUPS)
                    and valid_offsets(arm.get('empty_offsets'), True) and valid_offsets(arm.get('end_offsets'), False, orders),
                    'Incomplete idle consumer or topic offset evidence')


def verify_order_segments(arm, codec):
    evidence = arm['order_segments']
    sizes = evidence['partition_bytes']
    ends = arm['end_offsets']['current']
    require(evidence['codec'] == arm['order_codec'] == codec and arm['partitions'] == 4
            and evidence['partitions'] == len(sizes) == len(ends) == 8 and evidence['replicas'] == 3
            and all(type(n) is int and n >= 0 and (n > 0) == (end > 0) for n, end in zip(sizes, ends))
            and evidence['bytes_per_replica'] == sum(sizes) > 0
            and evidence['total_bytes'] == 3 * sum(sizes), 'Unverified durable order encoding')


def order_settings(profile):
    require(profile in ('baseline', 'fill', 'offset', 'singlelane', 'uncompressed'), 'Unsupported order comparison')
    return dict(wait_ms=80 if profile == 'fill' else 0, group_offsets=profile == 'offset')


def order_positions(raw, ends):
    require(len(ends) == 8 and all(type(v) is int and v >= 0 for v in ends), 'Missing order high watermarks')
    positions = {}
    for line in raw.splitlines():
        fields = line.split()
        if fields[:2] != [lab.GROUP, lab.TOPIC]:
            continue
        require(len(fields) >= 6 and fields[2].isdecimal(), 'Incomplete order offset')
        partition = int(fields[2])
        require(partition in range(8) and partition not in positions, 'Duplicate or invalid partition')
        current, last, lag = fields[3:6]
        require(last == str(ends[partition]), 'Durable order log advanced during verification')
        if current == '-' and last == '0' and lag in ('0', '-'):
            positions[partition] = 0
        else:
            require(current == last and lag == '0', 'Durable order work remains uncommitted')
            positions[partition] = int(current)
    require(len(positions) == 8, 'Incomplete order group assignment')
    return [positions[k] for k in range(8)]


def final_order_positions(name, ends):
    lab.check_host()
    require(re.fullmatch('checkout-[a-f0-9]{12}', name), 'Invalid order stack')
    raw = lab.execute(['docker', 'exec', name + '-1', '/opt/kafka/bin/kafka-consumer-groups.sh',
                       '--bootstrap-server', name + '-1:9094', '--describe', '--group', lab.GROUP], timeout=30)
    return order_positions(raw, ends)


def creation_cost(row, complete=False):
    delta = row['delta']
    clients = {k.removeprefix('consumer_current_fetch_') for k in delta if k.startswith('consumer_current_fetch_')}
    require(len(clients) == 8 and all(type(v) is int and v >= 0 for k, v in delta.items() if k.startswith('durable_')),
            'Reset or missing order counters')

    def total(prefix, optional=False):
        samples = {k.removeprefix(prefix): v for k, v in delta.items() if k.startswith(prefix)}
        if optional and not samples:
            return None
        require(samples.keys() == clients, 'Mismatched order consumer identities')
        return sum(samples.values())

    sizes = {size: delta['durable_listener_' + size] for size in ('one', 'small', 'medium', 'full', 'large')}
    start, end = row['consumer_record_samples']
    require(start.keys() <= clients and end.keys() <= clients
            and all(end[k] >= start[k] for k in start.keys() & end.keys()), 'Invalid fetch counter sample')
    observed = sum(end.values()) - sum(start.values()) if start.keys() == end.keys() == clients else None
    offsets = total('durable_commits_')
    rows = delta['durable_batched_orders']
    batches = delta['durable_created_batches']
    orders = row['final_counts']['orders']
    timing = row['timers']['order']
    timestamps = [timing.get('mall_order_kafka_durable_record_to_listener:' + clock, {}) for clock in ('create', 'append')]
    records = sum(t.get('count', 0) for t in timestamps)
    transactions = timing.get('mall_order_db_connection_commit:create:ok', {}).get('count', 0)
    inserts = row['sql_statements'].get('mall_order:INSERT:seckill_order', {}).get('count', 0)
    latency = timing.get('mall_order_kafka_durable_listener_to_commit', {})
    if complete:
        minimum = sum(sizes[k] * size for k, size in zip(sizes, (1, 2, 5, 16, 17)))
        require(orders == row['verified_payments'] == row['planned'] and records >= orders > 0
                and (observed is None or observed >= orders)
                and 0 < minimum <= records and offsets > 0 and transactions >= inserts > 0
                and 2 * batches <= rows <= min(16 * batches, orders)
                and latency.get('count') == orders, 'Incomplete durable order creation sample')
    return dict(listener_calls=sum(sizes.values()), sizes=sizes, received=records, fetched=observed, created=orders,
                commits=transactions, inserts=inserts, batches=batches, batched=rows,
                offset_commits=offsets, commit_ns=total('durable_commit_ns_', optional=True),
                fallback=delta['durable_segment_fallbacks'], deadlocks=delta['durable_batch_deadlock_retries'],
                listener_ms=timing.get('mall_order_kafka_durable_record_to_listener:create', {}).get('mean_ms'),
                create_ms=latency.get('mean_ms'))


def verify_trace_rewrites(row, enabled):
    calls = sum(row['requests'].values())
    observed = row['delta']['trace_deferred']
    require(calls > 0 and (observed >= calls if enabled else observed == 0),
            'Unexpected number of gateway requests sharing header rewrites')


def verify_fast_crypto(row, enabled):
    planned = row['planned']
    delta = row['delta']
    keys = ('direct_verified', 'compact_issued', 'compact_verified')
    if not (planned > 0 and all(type(delta.get(k)) is int and delta[k] >= 0 for k in keys)):
        require(False, 'Unexpected fast crypto verification coverage')
    if enabled:
        require(delta['direct_verified'] >= planned and delta['compact_issued'] >= planned
                and delta['compact_verified'] * 2 >= planned, 'Unexpected fast crypto verification coverage')
    else:
        require(all(delta[k] == 0 for k in keys), 'Unexpected fast crypto verification coverage')


def verify_kafka_poll(row, enabled):
    delta = row['delta']
    keys = ('gateway_offsets_skipped', 'fence_lane_syncs_skipped')
    if not all(type(delta.get(k)) is int and delta[k] >= 0 for k in keys):
        require(False, 'Unexpected Kafka poll reduction coverage')
    if enabled:
        require(delta['gateway_offsets_skipped'] > 0 and delta['fence_lane_syncs_skipped'] > 0,
                'Unexpected Kafka poll reduction coverage')
    else:
        require(all(delta[k] == 0 for k in keys), 'Unexpected Kafka poll reduction coverage')


def verify_order_fast(row, enabled):
    planned = row['planned']
    delta = row['delta']
    keys = ('direct_coupon_binds', 'active_flag_skipped')
    if not (planned > 0 and all(type(delta.get(k)) is int and delta[k] >= 0 for k in keys)):
        require(False, 'Unexpected order fast path coverage')
    if enabled:
        pooled = delta.get('pooled_http_requests')
        require(type(pooled) is int and pooled >= planned
                and delta['direct_coupon_binds'] >= planned
                and delta['active_flag_skipped'] + 1 >= planned,
                'Unexpected order fast path coverage')
    else:
        require(all(delta[k] == 0 for k in keys) and delta.get('pooled_http_requests', 0) == 0,
                'Unexpected order fast path coverage')


def verify_low_write(row, enabled):
    planned = row['planned']
    delta = row['delta']
    keys = ('submit_local', 'submit_redis', 'submit_scoped_local',
            'wallet_eviction_omitted', 'wallet_eviction_error', 'wallet_redis',
            'guarded_redemption_rows', 'guarded_redemption_batches')
    if not (planned > 0 and all(type(delta.get(k)) is int and delta[k] >= 0 for k in keys)):
        require(False, 'Unexpected low-write verification coverage')
    require(delta['wallet_eviction_error'] == 0 and delta['wallet_redis'] == 0,
            'Unexpected wallet index access or eviction error')
    if enabled:
        require(delta['submit_local'] >= planned and delta['submit_redis'] == 0
                and delta['submit_scoped_local'] >= planned
                and delta['wallet_eviction_omitted'] >= planned
                and delta['guarded_redemption_rows'] > 0 and delta['guarded_redemption_batches'] > 0,
                'Unexpected low-write verification coverage')
    else:
        require(delta['submit_local'] == 0 and delta['submit_redis'] >= planned
                and delta['submit_scoped_local'] == 0
                and delta['wallet_eviction_omitted'] == 0
                and delta['guarded_redemption_rows'] == 0 and delta['guarded_redemption_batches'] == 0,
                'Unexpected low-write verification coverage')


def verify_idle_converge(row, enabled):
    planned = row['planned']
    delta = row['delta']
    keys = ('lean_allocation_checks', 'direct_single_inserts', 'direct_settlement_inserts')
    if not (planned > 0 and all(type(delta.get(k)) is int and delta[k] >= 0 for k in keys)):
        require(False, 'Unexpected idle-converge verification coverage')
    if enabled:
        require(delta['lean_allocation_checks'] > 0 and delta['direct_settlement_inserts'] >= planned,
                'Unexpected idle-converge verification coverage')
    else:
        require(all(delta[k] == 0 for k in keys), 'Unexpected idle-converge verification coverage')


def verify_local_quota(row, enabled):
    planned = row['planned']
    delta = row['delta']
    keys = ('local_bucket_checked', 'local_bucket_denied', 'quota_combined_checked', 'quota_combined_reused')
    if not (planned > 0 and all(type(delta.get(k)) is int and delta[k] >= 0 for k in keys)):
        require(False, 'Unexpected local-quota verification coverage')
    require(delta['quota_combined_checked'] >= 6 * planned and delta['quota_combined_reused'] >= 6 * planned,
            'Unexpected local-quota verification coverage')
    if enabled:
        require(delta['local_bucket_checked'] >= 6 * planned,
                'Unexpected local-quota verification coverage')
    else:
        require(delta['local_bucket_checked'] == 0 and delta['local_bucket_denied'] == 0,
                'Unexpected local-quota verification coverage')


def merchant_cost(row, complete=False):
    delta, timers = row['delta'], row['timers']['order']
    polls, merged, records = (delta[k] for k in ('poll_calls', 'poll_merged', 'poll_records'))
    received = timers.get('mall_order_payment_merchant_created_to_listener', {})
    transactions = timers.get('mall_order_payment_merchant_transaction', {})
    commits = timers.get('mall_order_db_payment_commit:apply:ok', {}).get('count', 0)
    inserts = row['sql_statements'].get('mall_order:INSERT:order_payment_ledger', {}).get('count', 0)
    if complete:
        require(row['planned'] == row['verified_payments'] == row['final_counts']['postings'] == delta['posted']
                and records >= delta['posted'] > 0 and 0 <= merged <= polls <= records <= 64 * polls
                and received.get('count') == records and delta['timestamp_unusable'] == 0
                and 0 < inserts <= commits <= transactions.get('count', 0)
                and inserts * 16 >= delta['posted'], 'Incomplete merchant posting evidence')
    return dict(polls=polls, merged=merged, records=records, commits=commits, inserts=inserts,
                posted=delta['posted'], fetch_ms=received.get('mean_ms'), transaction_ms=transactions.get('mean_ms'),
                timeouts=delta['read_timeout'], reads=row['requests'].get('payment_lookup', 0))


def event_counts(row):
    delta = row['delta']
    sql = row['sql_statements']
    commits = {schema: sql.get('mall_' + schema + ':COMMIT:other', {}).get('count')
               for schema in ('coupon', 'seckill', 'order')}
    confirmed = row['timers']['order'].get('mall_order_db_connection_commit:outbox:ok', {}).get('count')
    result = dict(commits=commits, outbox_commits=confirmed, sales_fast_batches=delta['sales_batches'],
                  sales_fast_rows=delta['sales_rows'], sales_rereads=delta['sales_rereads'],
                  mixed_ack=cloud_paths.verify_mixed_ack(row, bool(row['batch_enabled'])))
    for key in ('ack_batches', 'ack_rows', 'sales_entry_batches', 'sales_entry_messages'):
        require(type(delta[key]) is int and delta[key] >= 0, 'Event counter reset: ' + key)
        result[key] = delta[key]
    return result


def paired_rates(control, trial):
    validate_arms(control, trial)

    def qualifying(data):
        rates = {}
        for row in data['stages']:
            if row['kind'] != 'probe' or not lab.eligible(row) or stage_stop_reasons(row):
                continue
            require(row['cost_evidence']['complete'] and row['owner_result_reads'] >= row['paid'],
                    'Checkout observations or order owner reads incomplete')
            require(row['rate'] in probe_rates(data['experiment']) and row['rate'] not in rates,
                    'Repeated or unexpected probe rate')
            mixed = (data['batch_profile'] in ('batch', 'ack', 'leanpoll', 'asyncbatch', 'leanbroker', 'idleconverge', 'localquota')
                     or data['experiment'] in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS))
            require(row['batch_enabled'] == mixed, 'Swapped event observations')
            counts = row['event_counts']
            if data['experiment'] in ORDER_PAIRS:
                require(row.get('creation_cost') == creation_cost(row, complete=True), 'Changed order creation evidence')
            if data['experiment'] in MERCHANT_PAIRS:
                require(row.get('merchant_cost') == merchant_cost(row, complete=True), 'Changed merchant evidence')
            if data['experiment'] in HEADER_PAIRS:
                verify_trace_rewrites(row, data['combine_trace'])
            if data['experiment'] in CRYPTO_PAIRS:
                verify_fast_crypto(row, data['fast_crypto'])
            if data['experiment'] in KAFKA_POLL_PAIRS:
                verify_fast_crypto(row, True)
                verify_kafka_poll(row, data['kafka_poll_opt'])
            if data['experiment'] in ORDER_FAST_PAIRS:
                verify_fast_crypto(row, True)
                verify_kafka_poll(row, True)
                verify_order_fast(row, data['order_fast_opt'])
            if data['experiment'] in LOW_WRITE_PAIRS:
                verify_fast_crypto(row, True)
                verify_kafka_poll(row, True)
                verify_order_fast(row, True)
                verify_low_write(row, data['low_write_opt'])
            if data['experiment'] in (*LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                                      *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                verify_fast_crypto(row, True)
                verify_kafka_poll(row, True)
                verify_order_fast(row, True)
                verify_low_write(row, True)
            if data['experiment'] in (*IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                verify_idle_converge(row, data['idle_converge_opt'])
            if data['experiment'] in LOCAL_QUOTA_PAIRS:
                verify_local_quota(row, data['local_quota_opt'])
            if data['experiment'] in ASSIST_PAIRS:
                require(row.get('live_capture') == live_capture(row, data['assist_enabled']), 'Invalid live capture evidence')
            if data['experiment'] in INDEX_PAIRS:
                require(row.get('wallet_index') == index_evidence(row, data['omit_eviction']), 'Invalid wallet evidence')
            if data['experiment'] in SUBMIT_PAIRS:
                require(row.get('submit_guard') == submit_evidence(row, data['local_submit']), 'Invalid submit evidence')
            if data['experiment'] in HOLD_PAIRS:
                require(row.get('payment_recovery') == recovery_observation(row['delta'], data['hold_recovery']),
                        'Payment recovery evidence mismatch')
            if data['experiment'] in DEBIT_PAIRS:
                evidence = debit_evidence(row, data['batch_profile'] == 'guarded')
                require(row.get('debit_path') == evidence and (evidence['order_selects'] or 0) >= row['paid'],
                        'Unverified payment read count')
            if data['experiment'] in FETCH_PAIRS:
                require(row.get('coupon_fetches') == coupon_activity(row['delta'])
                        and all(group['fetch'] > 0 for group in row['coupon_fetches'].values()),
                        'Incomplete coupon consumer observations')
            require(all(isinstance(v, int) and v > 0 for v in counts['commits'].values())
                    and (counts['outbox_commits'] or 0) > 0, 'Missing transaction observations')
            require((counts['sales_fast_rows'] > 0) == (
                    data['batch_profile'] in ('batch', 'lowwrite')
                    or data['experiment'] in (*LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                                              *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)),
                    'Unexpected sales fast path')
            if data['batch_profile'] in ('batch', 'ack'):
                require(counts['mixed_ack']['rounds'] > 0, 'Mixed writer mismatch')
            elif not mixed:
                require(counts['mixed_ack']['rounds'] == 0, 'Mixed writer mismatch')
            require(0 < counts['ack_batches'] <= counts['ack_rows']
                    and 0 < counts['sales_entry_batches'] <= counts['sales_entry_messages']
                    and counts['sales_entry_messages'] >= row['paid'], 'Unverified event batches')
            if data['experiment'] == IDLE_PAIR or data['experiment'] in OBSERVED_PAIRS:
                require(isinstance(row.get('consumer_seconds'), (int, float)) and row['consumer_seconds'] > 0
                        and row.get('consumer_activity') == cloud_background.stage(
                            row, data.get('compatibility_workers', 8), data.get('durable_concurrency', 8)),
                        'Incomplete background consumer observations')
            rates[row['rate']] = row
        return rates

    a, b = qualifying(control), qualifying(trial)
    shared = sorted(a.keys() & b.keys())
    for rate in shared:
        left, right = a[rate], b[rate]
        require((left['seconds'], left['paid']) == (right['seconds'], right['paid']),
                'Mismatched checkout populations')
    return shared


def counter(payload, name, *tags):
    value = lab.value(payload, name + '_total', *tags)
    require(value is not None and value >= 0 and value.is_integer(), 'Invalid event counter: ' + name)
    return int(value)


def reconcile_delivery(row, reuse, early):
    delta, orders = row['delta'], row['final_counts']['orders']
    outcome = row['buyer_outcomes']
    require(sum(outcome.values()) == row['planned'] and outcome['paid'] == row['verified_payments']
            and orders == outcome['paid'] + outcome['both_unpaid'] + outcome['order_only'],
            'Buyer and order populations differ')
    counts = {key: delta['created_' + key] for key in CREATED_METRICS}
    require(min(counts.values()) >= 0 and delta['early_intake'] >= 0, 'Negative delivery counter')
    require(reuse or not counts['reused'], 'Reused an acknowledgment in a control arm')
    require(early or not delta['early_intake'], 'Early intake in a control arm')
    require(counts['acked'] == orders and counts['sent'] >= orders, 'Missing created-event acknowledgment')
    pay = row['gateway_evidence']['payment_protection']
    reasons = {reason: delta['denial_' + reason] for reason in DENIAL_REASONS}
    require(min(reasons.values()) >= 0 and sum(reasons.values()) <= pay['pay_concurrency_rejected'],
            'Inconsistent payment denial attribution')
    reasons['unattributed'] = pay['pay_concurrency_rejected'] - sum(reasons.values())
    return dict(created=counts, extra_sends=counts['sent'] - orders, early_intake=delta['early_intake'],
                reserve_denial=reasons,
                orders=orders, paid=outcome['paid'], pay_rejected=pay['pay_concurrency_rejected'],
                intake_requests_shed=pay['intake_shed_total'], mixed_outcomes=outcome['coupon_only'] + outcome['order_only'],
                locked_at_close=row['settlement_states']['ledger']['locked'])


class EventTrial(WalletCapacityCheckout):
    def __init__(self, stack, profile, suite):
        require(suite in PROFILES and profile in PROFILES[suite], 'Unknown event arm')
        self.experiment = suite
        self.arm = profile
        self.enabled = (profile in ('batch', 'ack', 'leanpoll', 'asyncbatch', 'leanbroker', 'idleconverge', 'localquota')
                        or suite in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS))
        self.idle_pair = suite == IDLE_PAIR or suite in OBSERVED_PAIRS
        super().__init__(stack)
        if self.idle_pair:
            wait_ms = 2000 if (suite in LOCAL_QUOTA_PAIRS
                               or (suite in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS)
                                   and profile in ('leanbroker', 'idleconverge'))) else 500
            self.data['background_order_flags'] = cloud_background.settings(
                profile == 'idle' or suite in OBSERVED_PAIRS, wait_ms=wait_ms)
            self.fetch_times = []
        if suite in OBSERVED_PAIRS:
            self.data.update(early_intake=profile == 'early',
                             reuse_created=(suite in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)
                                            or profile in ('reuse', 'leanpoll', 'asyncbatch')))
        if suite == CPU_SAMPLE:
            self.profiling = True
            self.data.update(sample_scope='middle-probe-window', recording_complete=False)
        if suite in FETCH_PAIRS:
            self.data['coupon_flags'] = coupon_fetch_flags(profile == 'long', suite in WALLET_FETCH)
        if suite in PAYMENT_PAIRS:
            self.data.update(coupon_flags=coupon_fetch_flags(True),
                             guarded_capture_percent=100 if profile == 'guarded' else 0)
        if suite in ASSIST_PAIRS:
            self.data.update(guarded_capture_percent=100, assist_enabled=profile == 'assist')
        if suite in HOLD_PAIRS:
            self.data['hold_recovery'] = profile == 'hold'
        if suite in SUBMIT_PAIRS:
            self.data['local_submit'] = profile == 'local'
        if suite in INDEX_PAIRS:
            self.data['omit_eviction'] = profile == 'omit'
        if suite in COMPAT_PAIRS:
            self.data['compatibility_workers'] = 1 if profile == 'compact' else 8
        if suite in ORDER_PAIRS:
            self.data['create_settings'] = order_settings(profile)
            self.record_samples = []
        if suite in MERCHANT_PAIRS:
            self.data['merchant_wait_ms'] = 64 if profile == 'merchant' else 0
        if suite in ORDER_CODEC:
            self.data['order_codec'] = 'none' if profile == 'uncompressed' else 'lz4'
        if suite in HEADER_PAIRS:
            self.data['combine_trace'] = profile == 'headers'
        if suite in CRYPTO_PAIRS:
            self.data['fast_crypto'] = profile == 'crypto'
        if suite in KAFKA_POLL_PAIRS:
            enabled = profile == 'kafkapoll'
            self.data.update(fast_crypto=True, kafka_poll_opt=enabled,
                             compatibility_workers=1 if enabled else 8,
                             coupon_flags=coupon_fetch_flags(enabled, wallet=True))
        if suite in ORDER_FAST_PAIRS:
            self.data.update(fast_crypto=True, kafka_poll_opt=True,
                             order_fast_opt=profile == 'orderfast',
                             compatibility_workers=1,
                             coupon_flags=coupon_fetch_flags(True, wallet=True))
        if suite in LOW_WRITE_PAIRS:
            self.data.update(fast_crypto=True, kafka_poll_opt=True,
                             order_fast_opt=True,
                             low_write_opt=profile == 'lowwrite',
                             compatibility_workers=1,
                             coupon_flags=coupon_fetch_flags(True, wallet=True))
        if suite in LEAN_POLL_PAIRS:
            self.data.update(fast_crypto=True, kafka_poll_opt=True,
                             order_fast_opt=True,
                             low_write_opt=True,
                             lean_poll_opt=profile == 'leanpoll',
                             compatibility_workers=1,
                             coupon_flags=coupon_fetch_flags(True, wallet=True))
        if suite in ASYNC_BATCH_PAIRS:
            self.data.update(fast_crypto=True, kafka_poll_opt=True,
                             order_fast_opt=True,
                             low_write_opt=True,
                             async_batch_opt=profile == 'asyncbatch',
                             compatibility_workers=1,
                             coupon_flags=coupon_fetch_flags(True, wallet=True))
        if suite in LEAN_BROKER_PAIRS:
            enabled = profile == 'leanbroker'
            self.data.update(fast_crypto=True, kafka_poll_opt=True,
                             order_fast_opt=True,
                             low_write_opt=True,
                             async_batch_opt=True,
                             lean_broker_opt=enabled,
                             durable_concurrency=4 if enabled else 8,
                             compatibility_workers=1,
                             coupon_flags=coupon_fetch_flags(True, wallet=True, wait_ms=2000 if enabled else 500))
        if suite in IDLE_CONVERGE_PAIRS:
            enabled = profile == 'idleconverge'
            self.data.update(fast_crypto=True, kafka_poll_opt=True,
                             order_fast_opt=True,
                             low_write_opt=True,
                             async_batch_opt=True,
                             idle_converge_opt=enabled,
                             durable_concurrency=8,
                             compatibility_workers=1,
                             coupon_flags=coupon_fetch_flags(True, wallet=True, wait_ms=2000 if enabled else 500))
        if suite in LOCAL_QUOTA_PAIRS:
            self.data.update(fast_crypto=True, kafka_poll_opt=True,
                             order_fast_opt=True,
                             low_write_opt=True,
                             async_batch_opt=True,
                             idle_converge_opt=True,
                             local_quota_opt=profile == 'localquota',
                             durable_concurrency=8,
                             compatibility_workers=1,
                             coupon_flags=coupon_fetch_flags(True, wallet=True, wait_ms=2000))
        if suite == JIT_PAIR and profile == 'tiered':
            self.compilation = []
            self.data['application_compilation_flags'] = self.compilation

    def start(self, suffix, image, port, config, *args):
        if self.experiment in BROKER_PAIRS and self.arm == 'broker-c1' and suffix in BROKERS:
            opts = ' '.join([config['KAFKA_HEAP_OPTS'], *lab.compilation_flags('smoke')])
            config = config | dict(KAFKA_HEAP_OPTS=opts)
        return super().start(suffix, image, port, config, *args)

    def container_cpus(self, suffix):
        if self.experiment in SHARE_PAIRS and self.arm == 'shared' and suffix in BROKERS:
            return self.servers + ',' + self.client
        return super().container_cpus(suffix)

    def check_affinity(self):
        expected = expected_affinity(self.data['cpu_set'], self.arm == 'shared')
        actual = {name: sorted(os.sched_getaffinity(self.pids[name])) for name in expected}
        require(actual == expected, 'Unexpected process CPU affinity')
        self.data['process_affinity'] = actual

    def resolve_profile(self):
        return self.arm

    def check_mode(self):
        require_mode(self.experiment)

    def schedule(self):
        schedule = [s for s in super().schedule() if s[0] != 'probe' or s[1] in probe_rates(self.experiment)]
        if self.experiment == JIT_PAIR:
            first_probe = schedule.index(('probe', 10, 30))
            schedule[first_probe:first_probe] = JIT_CONDITIONING
        return schedule

    def settle_after(self, index, kind, rate, seconds, schedule):
        if self.experiment == JIT_PAIR and kind == 'primer':
            self.settle(f'conditioning-{index}')
        else:
            super().settle_after(index, kind, rate, seconds, schedule)

    def expected_wallet_assignment(self):
        if self.experiment in LEAN_POLL_PAIRS and self.data.get('lean_poll_opt'):
            return [2]
        return super().expected_wallet_assignment()

    def expected_order_assignment(self):
        if self.experiment in LEAN_BROKER_PAIRS and self.data.get('lean_broker_opt'):
            return [2, 2, 2, 2]
        return super().expected_order_assignment()

    def expected_sales_assignment(self):
        if (self.experiment in LEAN_POLL_PAIRS and self.data.get('lean_poll_opt')) or (
                self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)
                and self.data.get('async_batch_opt')):
            return [16]
        return super().expected_sales_assignment()

    def ready(self):
        if not super().ready():
            return False
        if self.experiment in LEAN_POLL_PAIRS:
            order = lab.fetch(lab.PORTS['order'], 'prometheus')
            coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
            expected = [8] if self.data['lean_poll_opt'] else [4, 4]
            return (lab.assignments(order, 'order-merchant-posting-v1') == expected
                    and lab.assignments(coupon, 'coupon-order-paid-group') == expected)
        if self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            order = lab.fetch(lab.PORTS['order'], 'prometheus')
            coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
            expected_paid = [8] if self.data['async_batch_opt'] else [4, 4]
            if not (lab.assignments(order, 'order-merchant-posting-v1') == [4, 4]
                    and lab.assignments(coupon, 'coupon-order-paid-group') == expected_paid):
                return False
            if self.experiment in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                converged = self.data.get('lean_broker_opt') or self.data.get('idle_converge_opt')
                expected_idle = [8] if converged else [4, 4]
                return (lab.assignments(coupon, 'coupon-issue-v2-group') == expected_idle
                        and lab.assignments(coupon, 'coupon-claim-consumer-group') == expected_idle)
            return True
        return True

    def batch_service_options(self, service):
        if self.experiment in (*LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                               *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and service == 'seckill':
            return ['--mall.seckill.sales.fast-insert=true']
        if self.experiment in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and service == 'order':
            return ['--mall.order.outbox-combined-ack=true']
        return super().batch_service_options(service)

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if self.experiment in ORDER_CODEC and service == 'seckill':
            options.append('--spring.kafka.producer.properties[compression.type]=' + self.data['order_codec'])
        if self.experiment in (*KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS,
                               *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and service == 'seckill':
            enabled = self.data['kafka_poll_opt']
            options.append('--mall.seckill.kafka-durable.skip-caught-up-lane-sync=' + str(enabled).lower())
            if enabled:
                options.append('--mall.seckill.kafka.cancel-concurrency=1')
        if self.experiment in LEAN_POLL_PAIRS and self.data['lean_poll_opt'] and service == 'seckill':
            options.extend([
                '--spring.kafka.listener.concurrency=1',
                '--mall.seckill.admission-poll-ms=2000',
            ])
        if (self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)
                and self.data['async_batch_opt'] and service == 'seckill'):
            options.extend([
                '--mall.seckill.sales.concurrency=1',
                '--mall.seckill.sales.fetch-wait-ms=100',
                '--mall.seckill.sales.fetch-min-bytes=8192',
                '--mall.seckill.admission-poll-ms=2000',
            ])
        if ((self.experiment in LEAN_BROKER_PAIRS and self.data['lean_broker_opt'])
                or (self.experiment in (*IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and self.data['idle_converge_opt'])) and service == 'seckill':
            options.extend([
                '--spring.kafka.consumer.properties[fetch.min.bytes]=1',
                '--spring.kafka.consumer.properties[fetch.max.wait.ms]=2000',
            ])
        if self.idle_pair and service == 'order':
            options.extend(self.data['background_order_flags'])
            if self.experiment in MERCHANT_PAIRS:
                options.append('--mall.order.payment.merchant-fetch-wait-ms=' + str(self.data['merchant_wait_ms']))
            if self.experiment in (*COMPAT_PAIRS, *KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS,
                                   *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                                   *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                options.append('--mall.order.kafka.compatibility-workers=' + str(self.data['compatibility_workers']))
            if self.experiment in (*KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS,
                                   *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                                   *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and self.data['kafka_poll_opt']:
                options.append('--mall.order.kafka.dlq-concurrency=1')
            if self.experiment in (*ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS,
                                   *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                                   *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                fast_flag = str(self.data['order_fast_opt']).lower()
                options.extend([
                    '--mall.internal.http.pooled-client=' + fast_flag,
                    '--mall.order.coupon.direct-bind=' + fast_flag,
                    '--mall.order.payment.cache-active-flag-check=' + fast_flag,
                ])
            if self.experiment in (*LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS,
                                   *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                low_flag = str(self.data['low_write_opt']).lower()
                options.extend([
                    '--mall.submit.local-inflight=' + low_flag,
                    '--mall.order.coupon.local-inflight-submit=' + low_flag,
                ])
            if self.experiment in LEAN_POLL_PAIRS and self.data['lean_poll_opt']:
                options.extend([
                    '--mall.order.kafka.isolated-concurrency=1',
                    '--mall.order.payment.merchant-workers=1',
                    '--mall.order.outbox-poll-ms=500',
                ])
            if self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and self.data['async_batch_opt']:
                options.extend([
                    '--mall.order.kafka.isolated-concurrency=1',
                    '--mall.order.outbox-poll-ms=500',
                ])
            if self.experiment in LEAN_BROKER_PAIRS and self.data['lean_broker_opt']:
                options.extend([
                    '--mall.order.kafka-durable.concurrency=4',
                    '--mall.order.kafka.idle-fetch-wait-ms=2000',
                    '--mall.order.kafka.isolated-fetch-wait-ms=2000',
                ])
            if self.experiment in (*IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                options.append('--mall.order.kafka-durable.lean-allocation-check=' + str(self.data['idle_converge_opt']).lower())
                if self.data['idle_converge_opt']:
                    options.extend([
                        '--mall.order.kafka.idle-fetch-wait-ms=2000',
                        '--mall.order.kafka.isolated-fetch-wait-ms=2000',
                    ])
            if self.experiment in ASSIST_PAIRS:
                options.extend(capture_options(self.data['assist_enabled']))
            if self.experiment in ORDER_PAIRS:
                settings = self.data['create_settings']
                options.extend(['--mall.order.kafka-durable.fetch-wait-ms=' + str(settings['wait_ms']),
                                '--mall.order.kafka-durable.group-offsets=' + str(settings['group_offsets']).lower()])
        if self.experiment in (*FETCH_PAIRS, *PAYMENT_PAIRS) and service == 'coupon':
            options.extend(self.data['coupon_flags'])
            if self.experiment in INDEX_PAIRS:
                options.append('--mall.coupon.redis-wallet.omit-unused-index-eviction=' + str(self.data['omit_eviction']).lower())
            if self.experiment in (*LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS,
                                   *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                low_flag = str(self.data['low_write_opt']).lower()
                options.extend([
                    '--mall.coupon.redis-wallet.omit-unused-index-eviction=' + low_flag,
                    '--mall.coupon.settlement.guarded-redemption=' + low_flag,
                ])
            if self.experiment in LEAN_POLL_PAIRS and self.data['lean_poll_opt']:
                options.extend([
                    '--spring.kafka.listener.concurrency=1',
                    '--mall.coupon.redis-wallet.recovery-ms=1000',
                ])
            if self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and self.data['async_batch_opt']:
                options.extend([
                    '--mall.coupon.settlement.redemption-concurrency=1',
                    '--mall.coupon.settlement.redemption-fetch-wait-ms=100',
                    '--mall.coupon.settlement.redemption-fetch-min-bytes=8192',
                    '--mall.coupon.redis-wallet.recovery-ms=1000',
                ])
            if self.experiment in LEAN_BROKER_PAIRS and self.data['lean_broker_opt']:
                options.extend([
                    '--spring.kafka.listener.concurrency=1',
                    '--mall.coupon.redis-wallet.concurrency=2',
                ])
            if self.experiment in (*IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
                options.append('--mall.coupon.lock.direct-insert=' + str(self.data['idle_converge_opt']).lower())
                if self.data['idle_converge_opt']:
                    options.extend([
                        '--spring.kafka.listener.concurrency=1',
                        '--mall.coupon.redis-wallet.concurrency=2',
                    ])
        if self.experiment in HOLD_PAIRS and service == 'gateway':
            options.append('--mall.gateway.payment-priority.hold-recovery=' + str(self.data['hold_recovery']).lower())
        if self.experiment in HEADER_PAIRS and service == 'gateway':
            options.append('--mall.gateway.combine-trace-headers=' + str(self.data['combine_trace']).lower())
        if self.experiment in (*KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS,
                               *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS) and service == 'gateway':
            options.append('--mall.gateway.adaptive.kafka.skip-caught-up-offsets=' + str(self.data['kafka_poll_opt']).lower())
        if (self.experiment in (*CRYPTO_PAIRS, *KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS,
                                *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                                *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)
                and service in ('gateway', 'order', 'coupon', 'seckill')):
            options.append('--mall.checkout.fast-crypto=' + str(self.data['fast_crypto']).lower())
        if self.experiment in LOCAL_QUOTA_PAIRS and service == 'gateway':
            options.append('--mall.gateway.combined-quota.local-bucket=' + str(self.data['local_quota_opt']).lower())
        if self.experiment in OBSERVED_PAIRS:
            if service == 'order':
                options.append('--mall.order.outbox-reuse-created-ack=' + str(self.data['reuse_created']).lower())
                if self.experiment in SUBMIT_PAIRS:
                    options.append('--mall.submit.local-inflight=' + str(self.data['local_submit']).lower())
            if service == 'gateway':
                options.append('--mall.gateway.payment-priority.early-intake=' + str(self.data['early_intake']).lower())
        return options

    def launch(self):
        super().launch()
        if self.experiment in BROKER_PAIRS:
            self.data['broker_compilers'] = live_broker_flags(self.pids, self.arm == 'baseline')
        if self.experiment in SHARE_PAIRS:
            self.check_affinity()
        if self.experiment == JIT_PAIR:
            self.data['observed_compilation'] = verify_running_compilers(self.apps, self.arm == 'tiered')
        if self.idle_pair:
            self.phase('idle consumer baseline')
            if self.experiment in FETCH_PAIRS:
                def snapshot():
                    return coupon_polls(lab.fetch(self.ports['coupon'], 'prometheus'))
                coupon_before, started = snapshot(), time.monotonic()
            workers = self.data.get('compatibility_workers', 8)
            durable_workers = self.data.get('durable_concurrency', 8)
            before, start = cloud_background.counters(
                lab.fetch(self.ports['order'], 'prometheus'), workers, durable_workers), time.monotonic()
            time.sleep(4)
            self.check_apps()
            after = cloud_background.counters(
                lab.fetch(self.ports['order'], 'prometheus'), workers, durable_workers)
            elapsed = time.monotonic() - start
            if self.experiment in FETCH_PAIRS:
                coupon_after = snapshot()
                require(coupon_before.keys() == coupon_after.keys(), 'Changed idle coupon consumers')
                counts = coupon_activity({k: v - coupon_before[k] for k, v in coupon_after.items()})
                self.data.update(idle_coupon_polls=counts, coupon_idle_seconds=round(time.monotonic() - started, 3))
            self.data.update(idle_consumers=cloud_background.idle(before, after, elapsed, workers, durable_workers),
                             empty_offsets=cloud_background.observe_offsets(self.name))
            self.save()

    def observed_coupon_counters(self, payload):
        readings = super().observed_coupon_counters(payload)
        if self.experiment in (*CRYPTO_PAIRS, *KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS,
                               *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                               *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_checkout_quote_context_fast_crypto') == int(self.data['fast_crypto']),
                    'Unexpected coupon fast crypto setting')
            readings['compact_verified'] = counter(payload, 'mall_checkout_quote_context_compact', 'action="verified"')
        if self.experiment in (*INDEX_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS,
                               *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            for outcome in ('eviction_omitted', 'eviction_error', 'redis'):
                readings['wallet_' + outcome] = counter(payload, 'mall_cache_events', 'cache="wallet"', f'outcome="{outcome}"')
        if self.experiment in (*LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS,
                               *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_coupon_settlement_guarded_enabled') == int(self.data['low_write_opt']),
                    'Unexpected guarded coupon redemption setting')
            readings['guarded_redemption_rows'] = counter(payload, 'mall_coupon_settlement_guarded_rows')
            readings['guarded_redemption_batches'] = counter(payload, 'mall_coupon_settlement_guarded_batches')
        if self.experiment in LEAN_POLL_PAIRS:
            expected_paid = [8] if self.data['lean_poll_opt'] else [4, 4]
            require(lab.assignments(payload, 'coupon-order-paid-group') == expected_paid,
                    'Unexpected coupon order-paid assignment')
        if self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            enabled = self.data['async_batch_opt']
            expected_paid = [8] if enabled else [4, 4]
            require(lab.assignments(payload, 'coupon-order-paid-group') == expected_paid,
                    'Unexpected coupon order-paid assignment')
            require(lab.value(payload, 'mall_coupon_settlement_redemption_fetch_wait_ms') == (100 if enabled else 0),
                    'Unexpected redemption fetch wait gauge')
        if self.experiment in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            converged = self.data.get('lean_broker_opt') or self.data.get('idle_converge_opt')
            expected_idle = [8] if converged else [4, 4]
            require(lab.assignments(payload, 'coupon-issue-v2-group') == expected_idle
                    and lab.assignments(payload, 'coupon-claim-consumer-group') == expected_idle,
                    'Unexpected idle coupon assignment')
        if self.experiment in (*IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_coupon_lock_direct_insert') == int(self.data['idle_converge_opt']),
                    'Unexpected direct settlement insert setting')
            readings['direct_settlement_inserts'] = counter(payload, 'mall_coupon_lock_direct_inserts')
        if self.experiment in FETCH_PAIRS:
            readings.update(coupon_polls(payload))
        return readings

    def observed_order_counters(self, payload):
        values = super().observed_order_counters(payload)
        if self.experiment in (*CRYPTO_PAIRS, *KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS,
                               *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                               *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_checkout_quote_context_fast_crypto') == int(self.data['fast_crypto'])
                    and lab.value(payload, 'mall_submit_fast_crypto_enabled') == int(self.data['fast_crypto']),
                    'Unexpected order fast crypto setting')
            values['compact_issued'] = counter(payload, 'mall_checkout_quote_context_compact', 'action="issued"')
        if self.experiment in (*ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS,
                               *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            enabled = self.data['order_fast_opt']
            require(lab.value(payload, 'mall_order_coupon_bind_direct_enabled') == int(enabled)
                    and lab.value(payload, 'mall_order_payment_cache_active_flag_check') == int(enabled),
                    'Unexpected order fast path gauge')
            values['direct_coupon_binds'] = counter(payload, 'mall_order_coupon_bind_direct')
            values['active_flag_skipped'] = counter(payload, 'mall_order_payment_active_flag_check_skipped')
            if enabled:
                require(lab.value(payload, 'mall_internal_http_pooled_client_enabled') == 1,
                        'Missing pooled Feign client gauge')
                values['pooled_http_requests'] = counter(payload, 'mall_internal_http_pooled_client_requests')
            else:
                require(lab.value(payload, 'mall_internal_http_pooled_client_enabled') is None,
                        'Unexpected pooled Feign client in control arm')
        if self.experiment in (*LOW_WRITE_PAIRS, *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS,
                               *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            for scope in ('redis', 'local'):
                values['submit_' + scope] = counter(payload, 'mall_submit_inflight_admitted', f'scope="{scope}"')
            values['submit_scoped_local'] = counter(payload, 'mall_submit_scoped_admitted', 'scope="local"')
        if self.experiment in LEAN_POLL_PAIRS:
            expected_merchant = [8] if self.data['lean_poll_opt'] else [4, 4]
            require(lab.assignments(payload, 'order-merchant-posting-v1') == expected_merchant,
                    'Unexpected merchant posting assignment')
        if self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.assignments(payload, 'order-merchant-posting-v1') == [4, 4],
                    'Unexpected merchant posting assignment')
        if self.experiment in (*LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_order_kafka_durable_listener_concurrency') == self.data['durable_concurrency'],
                    'Unexpected durable listener concurrency gauge')
        if self.experiment in (*IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_order_kafka_durable_lean_allocation_check') == int(self.data['idle_converge_opt']),
                    'Unexpected lean allocation check gauge')
            values['lean_allocation_checks'] = counter(payload, 'mall_order_kafka_durable_lean_allocation_checks')
            values['direct_single_inserts'] = counter(payload, 'mall_order_kafka_durable_direct_single_inserts')
        if self.experiment in MERCHANT_PAIRS:
            wait = self.data['merchant_wait_ms']
            require(lab.value(payload, 'mall_order_payment_merchant_fetch_wait_ms') == wait
                    and lab.value(payload, 'mall_order_payment_merchant_fetch_min_bytes') == (4096 if wait else 0),
                    'Unverified merchant fetch override')
        if self.experiment in ORDER_PAIRS:
            values.update(cloud_background.durable_counters(payload, **self.data['create_settings'],
                                                            record_samples=self.record_samples))
        if self.experiment in ASSIST_PAIRS:
            enabled = self.data['assist_enabled']
            require(lab.value(payload, 'mall_order_payment_capture_assist_enabled') == int(enabled)
                    and lab.value(payload, 'mall_order_payment_capture_guarded_batch_limit') == 16,
                    'Unverified live assist setting')
            values.update(cloud_paths.capture_counters(payload, enabled, workers=2 if enabled else 1, observe_queue=True))
            values['assist_starts'] = counter(payload, 'mall_order_payment_capture_assist_starts')
        if self.experiment in SUBMIT_PAIRS:
            for scope in ('redis', 'local'):
                values['submit_' + scope] = counter(payload, 'mall_submit_inflight_admitted', f'scope="{scope}"')
        values.update(cloud_paths.mixed_ack_counts(payload, self.enabled))
        values.update(ack_batches=counter(payload, 'mall_order_outbox_ack_batches'),
                      ack_rows=counter(payload, 'mall_order_outbox_ack_rows'))
        if self.idle_pair:
            self.fetch_times.append(time.monotonic())
            values.update(cloud_background.counters(
                payload, self.data.get('compatibility_workers', 8), self.data.get('durable_concurrency', 8)))
        if self.experiment in OBSERVED_PAIRS:
            require(lab.value(payload, 'mall_order_outbox_created_reuse_enabled') == int(self.data['reuse_created']),
                    'Unexpected created-event protection setting')
            for key in CREATED_METRICS:
                values['created_' + key] = counter(payload, 'mall_order_outbox_created_' + key)
        return values

    def observed_gateway_counters(self, payload):
        values = super().observed_gateway_counters(payload)
        if self.experiment in (*CRYPTO_PAIRS, *KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS,
                               *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                               *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_gateway_fast_crypto_enabled') == int(self.data['fast_crypto']),
                    'Unexpected gateway fast crypto setting')
            values['direct_verified'] = counter(payload, 'mall_gateway_identity_direct_verified')
        if self.experiment in (*KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS,
                               *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                               *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(payload, 'mall_gateway_delivery_skip_caught_up_offsets') == int(self.data['kafka_poll_opt']),
                    'Unexpected gateway offset skip setting')
            values['gateway_offsets_skipped'] = counter(payload, 'mall_gateway_delivery_offsets_skipped')
        if self.experiment in LOCAL_QUOTA_PAIRS:
            require(lab.value(payload, 'mall_gateway_quota_local_bucket_enabled') == int(self.data['local_quota_opt']),
                    'Unexpected gateway local bucket setting')
            values['local_bucket_checked'] = counter(payload, 'mall_gateway_quota_local_bucket_checked')
            values['local_bucket_denied'] = counter(payload, 'mall_gateway_quota_local_bucket_denied')
        if self.experiment in HEADER_PAIRS:
            require(lab.value(payload, 'mall_gateway_trace_combined_enabled') == int(self.data['combine_trace']),
                    'Unexpected gateway trace header behavior')
            values['trace_deferred'] = counter(payload, 'mall_gateway_trace_combined_deferred')
        if self.experiment in SUBMIT_PAIRS:
            values['attested'] = counter(payload, 'mall_gateway_payment_attested')
        if self.experiment in HOLD_PAIRS:
            require(lab.value(payload, 'mall_gateway_payment_recovery_hold_enabled') == int(self.data['hold_recovery']),
                    'Unexpected payment recovery switch')
            for key in HOLD_METRICS:
                values['decision_' + key] = counter(payload, 'mall_gateway_payment_intake_' + key)
            for key in CUT_TRIGGERS:
                values['cuts_' + key] = counter(payload, 'mall_gateway_payment_urgent_cuts', f'trigger="{key}"')
        if self.experiment in OBSERVED_PAIRS:
            require(lab.value(payload, 'mall_gateway_payment_early_intake_enabled') == int(self.data['early_intake']),
                    'Unexpected early intake setting')
            values['early_intake'] = counter(payload, 'mall_gateway_payment_early_intake')
            values['recovered_intake'] = counter(payload, 'mall_gateway_payment_intake_recovered')
            for reason in DENIAL_REASONS:
                values['denial_' + reason] = counter(payload, 'mall_gateway_payment_reserve_denied',
                                                    f'reason="{reason}"')
        return values

    def counters(self):
        counts = super().counters()
        sales = lab.fetch(self.ports['seckill'], 'prometheus')
        counts.update(cloud_paths.sales_counters(
            sales, self.arm in ('batch', 'lowwrite') or self.experiment in (
                *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS)))
        counts.update(sales_entry_batches=counter(sales, 'mall_seckill_sales_entry_batches'),
                      sales_entry_messages=counter(sales, 'mall_seckill_sales_entry_messages'))
        if self.experiment in (*KAFKA_POLL_PAIRS, *ORDER_FAST_PAIRS, *LOW_WRITE_PAIRS,
                               *LEAN_POLL_PAIRS, *ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS,
                               *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(sales, 'mall_seckill_kafka_durable_skip_caught_up_lane_sync') == int(self.data['kafka_poll_opt']),
                    'Unexpected seckill fence lane skip setting')
            counts['fence_lane_syncs_skipped'] = counter(sales, 'mall_seckill_kafka_durable_fence_lane_syncs_skipped')
        if self.experiment in (*ASYNC_BATCH_PAIRS, *LEAN_BROKER_PAIRS, *IDLE_CONVERGE_PAIRS, *LOCAL_QUOTA_PAIRS):
            require(lab.value(sales, 'mall_seckill_sales_fetch_wait_ms') == (100 if self.data['async_batch_opt'] else 0),
                    'Unexpected sales fetch wait gauge')
        return counts

    def run(self):
        super().run()
        qualified = self.data['passed']
        self.data['passed'] = False
        for row in self.data['stages']:
            if self.experiment in ORDER_PAIRS:
                row['creation_cost'] = creation_cost(row)
            if self.experiment in MERCHANT_PAIRS:
                row['merchant_cost'] = merchant_cost(row)
            if self.experiment in ASSIST_PAIRS:
                row['live_capture'] = live_capture(row, self.data['assist_enabled'])
            if self.experiment in INDEX_PAIRS:
                row['wallet_index'] = index_evidence(row, self.data['omit_eviction'])
            if self.experiment in SUBMIT_PAIRS:
                row['submit_guard'] = submit_evidence(row, self.data['local_submit'])
            if self.experiment in HOLD_PAIRS:
                row['payment_recovery'] = recovery_observation(row['delta'], self.data['hold_recovery'])
            if self.experiment in FETCH_PAIRS:
                row['coupon_fetches'] = coupon_activity(row['delta'])
            if self.experiment in DEBIT_PAIRS:
                row['debit_path'] = debit_evidence(row, self.arm == 'guarded')
            row['sales_links'] = cloud_paths.verify_sales_links(
                self.sql, row, row['final_counts']['orders'], row['verified_payments'])
            if self.experiment in OBSERVED_PAIRS:
                row['delivery_evidence'] = reconcile_delivery(row, self.data['reuse_created'], self.data['early_intake'])
                row['intake_impact'] = cloud_paths.intake_impact(row, True)
                row['intake_impact']['defer_to_allow'] = row['delta']['recovered_intake']
        if self.idle_pair:
            self.phase('order topic isolation check')
            self.data['end_offsets'] = cloud_background.observe_offsets(
                self.name, sum(row['final_counts']['orders'] for row in self.data['stages']))
            if self.experiment in ORDER_PAIRS:
                self.data['group_positions'] = final_order_positions(self.name, self.data['end_offsets']['current'])
                require(self.data['group_positions'] == self.data['end_offsets']['current'],
                        'Durable order consumer has not drained')
                if self.experiment in ORDER_CODEC:
                    self.data['order_segments'] = cloud_issuer_threads.observe_order_segments(
                        self.name, self.data['order_codec'], self.data['group_positions'])
        self.data['reconciled'] = True
        if self.experiment == CPU_SAMPLE:
            self.sample_checkout()
        self.data['passed'] = qualified

    def sample_checkout(self):
        rows = self.data['stages']
        require(len(rows) == len(self.sample_windows), 'Unmatched sampling windows')
        require(set(self.ports) == {'order', 'coupon', 'gateway', 'seckill'}, 'Unexpected checkout services')
        probes = [row for row in rows if row['kind'] == 'probe']
        require(probes, 'No checkout probes to profile')
        self.sample_windows = [cloud_paths.sample_interval(row, bounds)
                               for row, bounds in zip(rows, self.sample_windows)]
        self.capture_profiles()
        for row in probes:
            row['sample_totals'] = cloud_paths.sample_totals(row, self.ports)
        self.data['recording_complete'] = True

    def run_driver(self, first, rate, seconds, prepared=None, setup_payload=None):
        if self.experiment not in BROKER_PAIRS:
            return super().run_driver(first, rate, seconds, prepared, setup_payload)
        before = {node: cloud_profile.scheduler(self.pids[node], kafka_node=True) for node in BROKERS}
        row = super().run_driver(first, rate, seconds, prepared, setup_payload)
        row['broker_scheduler'] = {
            node: cloud_profile.schedule_delta(before[node], cloud_profile.scheduler(self.pids[node], kafka_node=True))
            for node in BROKERS}
        return row

    def measure(self, index, kind, rate, seconds):
        if self.idle_pair:
            self.fetch_times.clear()
        if self.experiment in ORDER_PAIRS:
            self.record_samples.clear()
        row = super().measure(index, kind, rate, seconds)
        if self.experiment in ORDER_PAIRS:
            require(len(self.record_samples) == 2, 'Missing order consumer boundaries')
            row['consumer_record_samples'] = list(self.record_samples)
        if self.experiment in ASSIST_PAIRS:
            row['assist_trial'] = True
        row['batch_enabled'] = self.enabled
        row['event_counts'] = event_counts(row)
        if self.idle_pair:
            require(len(self.fetch_times) == 2 and self.fetch_times[1] > self.fetch_times[0], 'Incomplete consumer interval')
            row['consumer_seconds'] = round(self.fetch_times[1] - self.fetch_times[0], 3)
            row['consumer_activity'] = cloud_background.stage(
                row, self.data.get('compatibility_workers', 8), self.data.get('durable_concurrency', 8))
        if self.experiment in SHARE_PAIRS:
            self.check_affinity()
        return row


def main():
    suite = os.getenv('SUITE')
    require(suite in PROFILES, 'Unsupported event comparison')
    require_mode(suite)
    result = dict(revision=os.environ['GITHUB_SHA'], experiment=suite, stages=[], arms={}, passed=False)
    try:
        for profile in PROFILES[suite]:
            if result['arms']:
                ephemeral = tuple(map(int, lab.Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
                wait_for_reuse(lab.LAB_PORTS, ephemeral)
            with ExitStack() as stack:
                runner = EventTrial(stack, profile, suite)
                result['arms'][profile] = runner.data
                try:
                    runner.run()
                    require(runner.data['reconciled'], 'Checkout arm did not reconcile: ' + profile)
                except Exception:
                    runner.diagnostics()
                    raise
        if suite == CPU_SAMPLE:
            baseline = result['arms']['baseline']
            require(baseline['recording_complete'] and baseline['passed'], 'No verified CPU profile')
            result.update(phase='finished', passed=True)
            return
        result['matched_rates'] = paired_rates(result['arms']['baseline'], result['arms'][TRIALS[suite]])
        require(result['matched_rates'], 'No matched event cost sample')
        result.update(phase='finished', passed=True)
        print('Verified event comparison', result['matched_rates'], flush=True)
    finally:
        lab.OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        lab.OUTPUT.write_text(json.dumps(result, allow_nan=False), encoding='utf-8')


if __name__ == '__main__':
    main()
