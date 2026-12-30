import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

import cloud_wallet as wallet


class WalletComparisonTest(unittest.TestCase):
    def setUp(self):
        self.stack = self.enterContext(ExitStack())
        self.enterContext(patch.dict(wallet.os.environ, GITHUB_SHA='a' * 40, RUNNER_ENVIRONMENT='github-hosted',
                                     RUNNER_OS='Linux', GITHUB_EVENT_NAME='workflow_dispatch', MODE='component-wallet'))
        self.enterContext(patch('os.sched_getaffinity', return_value={0, 1, 2, 3}, create=True))
        self.enterContext(patch.object(wallet.lab, 'SECOND_STACK', False))
        self.enterContext(patch.object(wallet.lab, 'PORTS', wallet.lab.listener_ports(False)[0]))

    def test_admission_starts_after_the_issuer_group_is_assigned_and_other_suites_keep_their_guard(self):
        values = ['kafka_consumer_coordinator_assigned_partitions'
                  f'{{client_id="consumer-coupon-issue-v2-group-{i}"}} 4' for i in (1, 2)]
        with patch.object(wallet.cloud_green.GreenCheckout, 'ready', side_effect=[False, True, True, True, True]), \
             patch.object(wallet.lab, 'fetch', side_effect=['', values[0], '\n'.join(values)]) as fetch:
            prepared = self.runner('component-admit-reverse')
            self.assertFalse(prepared.ready())
            fetch.assert_not_called()
            self.assertFalse(prepared.ready())
            self.assertEqual([], prepared.data['issuer_assignment'])
            self.assertFalse(prepared.ready())
            self.assertEqual([4], prepared.data['issuer_assignment'])
            self.assertTrue(prepared.ready())
            self.assertEqual([4, 4], prepared.data['issuer_assignment'])
            self.assertTrue(self.runner('component-instant').ready())
            self.assertEqual(3, fetch.call_count)

    def runner(self, suite, previous=None):
        wallet.os.environ['SUITE'] = suite
        scope, arms = wallet.wallet_plan(suite)
        job = wallet.Wallet(self.stack, scope, arms[int(previous is not None)], previous)
        job.jwt = 'test'
        return job

    def test_only_explicit_pairs_shorten_the_instant_schedule(self):
        original = wallet.wallet_schedule('instant')
        paired = wallet.wallet_schedule('instant', True)
        self.assertEqual(paired, [entry for entry in original if entry[0] <= 200])
        self.assertEqual(paired[-2:], [(200, 30), (200, 60)])
        for scope in ('instant', 'delivery', 'stages', 'existing'):
            self.assertEqual(wallet.wallet_plan('component-' + scope),
                             ('instant' if scope == 'delivery' else scope, (None,)))
        for suite in ('instant', 'component-reverse', 'component-delivery-pair', 'component-notify'):
            with self.assertRaises(RuntimeError):
                wallet.wallet_plan(suite)
        delivery = self.runner('component-delivery')
        self.assertEqual('true', delivery.wallet_environment()['CHECKOUT_AWAIT_DELIVERY'])
        self.assertEqual('true', delivery.wallet_environment()['CHECKOUT_RECEIPT_PAIR'])
        self.assertNotIn('CHECKOUT_WALLET_PAIR', delivery.wallet_environment())

    def test_serial_fresh_stacks_close_in_order_and_keep_the_first_result(self):
        for suite, expected in [('component-capture-pair', ('single', 'batch')),
                                ('component-capture-reverse', ('batch', 'single')),
                                ('component-bind-pair', ('bind-single', 'bind-batch')),
                                ('component-bind-reverse', ('bind-batch', 'bind-single')),
                                ('component-lock-pair', ('lock-single', 'lock-batch')),
                                ('component-lock-reverse', ('lock-batch', 'lock-single')),
                                ('component-admit-pair', ('admit-base', 'admit-prepared')),
                                ('component-admit-reverse', ('admit-prepared', 'admit-base')),
                                ('component-notify-pair', ('immediate', 'signal')),
                                ('component-notify-reverse', ('signal', 'immediate')),
                                ('component-expedite-pair', ('immediate', 'reserved')),
                                ('component-expedite-reverse', ('reserved', 'immediate')),
                                ('component-quota-pair', ('quota-1', 'quota-2')),
                                ('component-quota-reverse', ('quota-2', 'quota-1')),
                                ('component-lanes-pair', ('lanes-1', 'lanes-8')),
                                ('component-lanes-reverse', ('lanes-8', 'lanes-1'))]:
            wallet.os.environ['SUITE'] = suite
            jobs, closed = [], []

            def run(job):
                self.assertEqual(len(jobs), len(closed))
                job.stack.callback(closed.append, job.arm)
                job.data.update(passed=True, phase='finished')
                jobs.append(job)

            with patch.object(wallet.Wallet, 'run', run):
                wallet.main()
            self.assertEqual(tuple(closed), expected)
            self.assertIs(jobs[0].data, jobs[1].data['first_arm'])
            self.assertNotEqual(jobs[0].directory, jobs[1].directory)
            self.assertNotEqual(jobs[0].name, jobs[1].name)
            self.assertNotIn('first_arm', jobs[0].data)

    def test_only_the_selected_server_switches_change(self):
        reference = self.runner('component-instant')
        expected_env = reference.wallet_environment() | dict(CHECKOUT_WALLET_PAIR='true')
        self.assertEqual('false', expected_env['CHECKOUT_AWAIT_DELIVERY'])
        self.assertEqual('false', expected_env['CHECKOUT_RECEIPT_PAIR'])
        self.assertEqual('true', expected_env['CHECKOUT_QUOTE_CONTEXT'])
        self.assertEqual('100', expected_env['CHECKOUT_CAPTURE_PERCENT'])
        for suite in wallet.PAIRS:
            job = self.runner(suite)
            expected = expected_env | dict(CHECKOUT_LAYOUT_PAIR='true') if job.layout_trial or job.admission_pair else expected_env
            self.assertEqual(expected, job.wallet_environment())
            self.assertTrue(job.data['queue_pending_enabled'])
            self.assertEqual(512, job.data['inflight_limit'])
            for service, port in reference.ports.items():
                options = job.service_options(service, service, port)
                baseline = reference.service_options(service, service, port)
                extra = []
                if job.arm in wallet.CAPTURE_ARMS and service == 'order':
                    enabled = str(job.arm == 'batch').lower()
                    extra = ['--mall.order.payment.capture-batches=' + enabled,
                             '--mall.order.payment.guarded-batches=' + enabled,
                             '--mall.order.payment.capture-workers=1']
                if job.measure_binding and service == 'order':
                    extra = ['--mall.order.coupon.bind-batches=' + str(job.arm == 'bind-batch').lower(),
                             '--mall.order.coupon.bind-workers=1']
                if job.measure_binding and service == 'coupon':
                    extra = ['--mall.coupon.issue.expedite.await-pending-signal=false']
                if job.arm == 'lock-batch' and service == 'order':
                    extra.append('--mall.order.coupon.grouped-lock=true')
                if job.arm == 'lock-batch' and service == 'coupon':
                    extra.append('--mall.coupon.lock.grouped-write=true')
                if (job.notification_pair or job.expedite_pair) and service == 'coupon':
                    extra = ['--mall.coupon.issue.await-delivery=true',
                             '--mall.coupon.issue.expedite.await-pending-signal=' + str(job.arm == 'signal').lower()]
                    if job.arm == 'reserved':
                        extra.append('--mall.coupon.issue.expedite.reserve-before-validation=true')
                if job.arm in wallet.layout.ARMS or job.admission_pair:
                    lanes = 8 if job.arm == 'lanes-8' else 1
                    width = 1 if job.arm == 'quota-1' else 2
                    self.assertEqual((job.lanes, job.data['partitions'], job.data['buckets']), (lanes, lanes, width))
                    self.assertFalse(job.capture_trial or job.notification_pair or job.data['server_await_delivery'])
                    self.assertEqual(job.data['issuer_partitioning'], 'native')
                    self.assertEqual(job.observed_order_counters(''), {})
                    key = ('--mall.coupon.issue.bucket-count=' if service == 'coupon'
                           else '--mall.seckill.kafka-durable.activity-partitions=')
                    baseline.remove(key + '1')
                    extra = [key + str(width if service == 'coupon' else lanes)]
                    if job.admission_pair and service == 'coupon':
                        extra += wallet.admission.options(job.data)
                self.assertCountEqual(options, baseline + extra)
                pricing = wallet.lab.pricing_flags(service, 'target', profile=reference.data)
                if job.arm == 'admit-prepared' and service == 'coupon':
                    pricing = ['--mall.coupon.lock.combined-prefetch=true', '--mall.coupon.issue.optimistic-confirm=true',
                               '--mall.coupon.issue.batch-quota-read=true']
                self.assertEqual(pricing, wallet.lab.pricing_flags(service, 'target', profile=job.data))

    def test_admission_arms_reuse_quota_two_without_changing_checkout_or_issuer_routing(self):
        reference = self.runner('component-quota-reverse')
        for suite in wallet.admission.PAIRS:
            first = self.runner(suite)
            previous = first.data | dict(phase='finished', passed=True)
            for job in (first, self.runner(suite, previous)):
                self.assertTrue(job.admission_pair and job.layout_balanced)
                self.assertFalse(job.capture_trial or job.layout_trial or job.expedite_pair or job.bind_pair)
                self.assertEqual(reference.wallet_environment(), job.wallet_environment())
                self.assertEqual((job.lanes, job.data['partitions'], job.data['buckets']), (1, 1, 2))
                for service, port in job.ports.items():
                    flags = reference.service_options(service, service, port)
                    if service == 'coupon' and job.arm == 'admit-prepared':
                        flags += ['--mall.coupon.issue.' + key + '=true' for key in (
                            'prepared-wallet', 'prepared-ledger', 'combined-preflight', 'combined-bucket-view',
                            'prepared-delivery-read', 'reuse-created-dispatch', 'reuse-verified-snapshots', 'collect-first')]
                        flags += ['--mall.coupon.issue.batch-size=64', '--mall.coupon.issue.batch-wake-size=8',
                                  '--mall.coupon.issue.batch-linger-ms=12']
                    self.assertEqual(job.service_options(service, service, port), flags)
            for bad in (dict(admission_settings={}), dict(buckets=1), dict(partitions=8), dict(issuer_partitioning='striped'),
                        dict(optimized_pricing=not first.data['optimized_pricing']), dict(combined_binding=False),
                        dict(quote_context=False), dict(identity_reuse=True), dict(merchant_polling=True)):
                with self.assertRaisesRegex(RuntimeError, 'admission'):
                    self.runner(suite, previous | bad)

    def test_admission_summary_requires_grouped_work_and_both_original_short_windows(self):
        for suite, arms in wallet.admission.PAIRS.items():
            def subject(arm):
                rows = [dict(first=570400000 + i * 100000, rate=10, seconds=s, interrupted=False,
                             eligible=True, audit_passed=True, expiry_confirmed=True, planned=10*s,
                             captured=10*s, verified_payments=10*s, windows=dict(checkout=dict(eligible=True)),
                             admission_path=dict(path_exercised=arm == 'admit-prepared' and s == 60))
                        for i, s in enumerate((30, 60))]
                return dict(arm=arm, suite=suite, stages=rows)

            pair = subject(arms[1]) | dict(first_arm=subject(arms[0]))
            wallet.summarize_pair(pair)
            self.assertEqual([s['path_exercised'] for s in pair['matched_windows']], [False, True])
            pair['stages'][0]['eligible'] = False
            wallet.summarize_pair(pair)
            self.assertFalse(pair['matched_windows'])

    def test_bind_comparison_keeps_the_instant_buyer_flow_and_rejects_mismatched_profiles(self):
        reference = self.runner('component-instant')
        for suite in wallet.bind.PAIRS:
            first = self.runner(suite)
            previous = first.data | dict(phase='finished', passed=True)
            for job in (first, self.runner(suite, previous)):
                self.assertTrue(job.bind_pair)
                self.assertFalse(job.capture_trial or job.notification_pair or job.layout_trial or job.expedite_pair)
                self.assertIs(job.data['bind_batches'], job.arm == 'bind-batch')
                self.assertEqual(job.data['configured_bind_workers'], 1)
                self.assertFalse(job.data['server_await_delivery'] or job.data['await_pending_signal'])
                self.assertEqual(job.wallet_environment(), reference.wallet_environment() | dict(CHECKOUT_WALLET_PAIR='true'))
            for changes in (dict(bind_batches=not first.data['bind_batches']), dict(configured_bind_workers=2),
                            dict(await_pending_signal=True), dict(guarded_batches=True), dict(merchant_polling=True),
                            dict(buckets=2), dict(partitions=8), dict(identity_reuse=True), dict(combined_binding=False),
                            dict(optimized_pricing=True), dict(quote_context=False), dict(route='gateway')):
                with self.assertRaisesRegex(RuntimeError, 'bind comparison'):
                    self.runner(suite, previous | changes)

    def test_lock_trials_share_single_binding_admission_and_only_activate_both_lock_flags_together(self):
        base = self.runner('component-bind-pair')
        for suite in wallet.lock.PAIRS:
            first = self.runner(suite)
            previous = first.data | dict(phase='finished', passed=True)
            for job in (first, self.runner(suite, previous)):
                self.assertFalse(job.bind_pair or job.capture_trial or job.admission_pair or job.layout_balanced)
                self.assertEqual(job.wallet_environment(), base.wallet_environment())
                self.assertEqual((job.lanes, job.data['buckets'], job.data['bind_batches']), (1, 1, False))
                for service, port in job.ports.items():
                    expected = base.service_options(service, service, port)
                    if job.arm == 'lock-batch':
                        expected += dict(order=['--mall.order.coupon.grouped-lock=true'],
                                         coupon=['--mall.coupon.lock.grouped-write=true']).get(service, [])
                    self.assertEqual(job.service_options(service, service, port), expected)
            for change in (dict(bind_batches=True), dict(grouped_lock=not first.data['grouped_lock']),
                           dict(buckets=2), dict(partitions=8), dict(quote_context=False),
                           dict(guarded_batches=False), dict(configured_bind_workers=2), dict(await_pending_signal=True)):
                with self.assertRaisesRegex(RuntimeError, 'lock comparison'):
                    self.runner(suite, previous | change)

    @staticmethod
    def bind_metrics(enabled):
        base = wallet.bind.PREFIX
        counts = dict(enabled=int(enabled), workers=int(enabled), guarded=1, shard_grouped=0,
                      batches_total=2, batched_total=8, singles_total=4, fallback_total=2, bypass_total=1,
                      failures_total=0, queue_seconds_count=12, queue_seconds_sum=0.030)
        if not enabled:
            counts.update(batches_total=0, batched_total=0, singles_total=12, fallback_total=0, bypass_total=0,
                          queue_seconds_count=0, queue_seconds_sum=0)
        lines = [f'{base}{name} {value}' for name, value in counts.items()]
        lines += [f'{base}queue_exit_total{{reason="{reason}"}} {int(enabled and reason == "capacity")}'
                  for reason in wallet.bind.EXITS]
        lines += ['mall_order_payment_capture_' + key + ' 0' for key in ('enabled', 'workers', 'guarded_batches_enabled')]
        return '\n'.join(lines)

    @staticmethod
    def bind_row(delta):
        return dict(planned=12, launched=12, captured=12, interrupted=False, calls=dict(apply=12, pay=12),
                    delta=delta, reports=dict(checkout=dict(peak=6)),
                    split={name: dict(times=dict(bind=dict(count=6))) for name in ('snapshot', 'lookup')})

    def test_bind_evidence_requires_actual_batched_rows_and_measured_queue_exits(self):
        for suite in wallet.bind.PAIRS:
            job = self.runner(suite)
            enabled = job.arm == 'bind-batch'
            payload = self.bind_metrics(enabled)
            delta = job.observed_order_counters(payload)
            self.assertIs(job.data['observed_bind_batches'], enabled)
            self.assertEqual(job.data['observed_bind_workers'], int(enabled))
            row = self.bind_row(delta)
            path = wallet.bind.evidence(row, job.data)
            self.assertIs(path['path_exercised'], enabled)
            self.assertEqual((path['batch_commits'], path['batch_rows'], path['singles']), (2, 8, 4) if enabled else (0, 0, 12))
            self.assertEqual((path['queue_ms'], path['queue_total_ms']), (2.5, 30) if enabled else (None, 0))
            self.assertEqual(path['queue_exits']['capacity'], path['bypass'])
            self.assertEqual(path['fallback'], 2 if enabled else 0)
            for bad in (payload.replace('bind_workers ' + str(int(enabled)), 'bind_workers 2'),
                        payload.replace('bind_enabled ' + str(int(enabled)), 'bind_enabled ' + str(int(not enabled))),
                        payload.replace('capture_enabled 0', 'capture_enabled 1'), payload.replace('guarded 1', 'guarded 0'),
                        payload.replace('shard_grouped 0', 'shard_grouped 1'), payload.replace('singles_total', 'unknown'),
                        payload.replace('queue_seconds_sum', 'unknown'), payload.replace('capacity', 'unknown'),
                        payload + '\nmall_order_coupon_bind_queue_exit_total{reason="capacity"} 1'):
                with self.assertRaises(RuntimeError):
                    job.observed_order_counters(bad)
            if not enabled:
                with self.assertRaisesRegex(RuntimeError, 'Disabled'):
                    job.observed_order_counters(payload.replace('batches_total 0', 'batches_total 1'))
                continue
            individual = delta | dict(bind_batches=0, bind_batched=0, bind_singles=12)
            self.assertFalse(wallet.bind.evidence(row | dict(delta=individual), job.data)['path_exercised'])
            for change in (dict(bind_batches=0), dict(bind_batches=5), dict(bind_singles=3), dict(bind_queue_ns=-1),
                           dict(bind_queue_capacity=0), dict(bind_fallback=1), dict(bind_fallback=4), dict(bind_queued=11),
                           dict(bind_failures=1), dict(bind_bypass=3), dict(bind_queue_interrupted=-1)):
                with self.assertRaises(RuntimeError):
                    wallet.bind.evidence(row | dict(delta=delta | change), job.data)
            for change in (dict(reports=dict(checkout=dict(peak=513))), dict(launched=11), dict(calls=dict(apply=11, pay=12))):
                with self.assertRaises(RuntimeError):
                    wallet.bind.evidence(row | change, job.data)

    def test_bind_arms_do_not_activate_pending_signals_or_other_issuer_trials(self):
        gauges = dict(issue_expedite_await_pending_signal_enabled=0, issue_expedite_reserve_enabled=0,
                      lock_combined_prefetch=1, issue_optimistic_confirm=0, issue_batch_quota_read=0)
        raw = '\n'.join(f'mall_coupon_{name} {value}' for name, value in gauges.items())
        self.assertIs(wallet.bind.coupon_controls(raw), False)
        prefix = 'mall_coupon_settlement_guarded_'
        keys = ('enabled', 'batches_total', 'rows_total', 'fallbacks_total')
        guarded = raw + ''.join(f'\n{prefix}{k} 0' for k in keys)
        self.assertIs(wallet.bind.coupon_controls(guarded), False)
        for metric in keys:
            with self.assertRaisesRegex(RuntimeError, 'guarded redemption'):
                wallet.bind.coupon_controls(guarded.replace(f'{prefix}{metric} 0', f'{prefix}{metric} 1'))
        with self.assertRaisesRegex(RuntimeError, 'guarded redemption'):
            wallet.bind.coupon_controls(guarded.replace(prefix + 'enabled', 'missing'))
        for key, value in gauges.items():
            with self.assertRaises(RuntimeError):
                wallet.bind.coupon_controls(raw.replace(f'{key} {value}', f'{key} {1-value}'))

    def test_bind_summary_requires_original_short_cohorts_and_discloses_unexercised_batches(self):
        for suite, arms in (wallet.bind.PAIRS | wallet.lock.PAIRS).items():
            def subject(name):
                rows = [dict(first=570400000 + i * 100000, rate=10, seconds=s, interrupted=False,
                             eligible=True, audit_passed=True, expiry_confirmed=True,
                             planned=10*s, captured=10*s, verified_payments=10*s,
                             windows=dict(checkout=dict(eligible=True)),
                             lock_path=dict(path_exercised=name == 'lock-batch' and s == 60),
                             bind_path=dict(path_exercised=name == 'bind-batch' and s == 60))
                        for i, s in enumerate((30, 60))]
                return dict(suite=suite, arm=name, stages=rows)

            result = subject(arms[1]) | dict(first_arm=subject(arms[0]))
            wallet.summarize_pair(result)
            self.assertEqual([r['path_exercised'] for r in result['matched_windows']], [False, True])
            left = result['first_arm']['stages']
            left.append(left[0] | dict(repeat_of=left[0]['first'], first=571800000))
            left[0]['eligible'] = False
            wallet.summarize_pair(result)
            self.assertEqual(result['matched_windows'], [])

    def test_bind_partial_stage_resamples_after_drain_and_reconciles_lost_receipts_before_reporting(self):
        job = self.runner('component-bind-reverse')
        delta = job.observed_order_counters(self.bind_metrics(True))
        row = self.bind_row(delta) | dict(interrupted=True, captured=10, template_closed=True)
        before = dict.fromkeys(delta, 0)
        job.order_counters = Mock(side_effect=[delta | dict(bind_singles=3), delta])
        job.finish_counters(row, before)
        self.assertNotIn('bind_path', row)
        self.assertEqual(row['delta']['bind_singles'], 3)
        row.update(expiry_confirmed=True, final_counts=dict(orders=12, charges=11, postings=11, settlements=12, wallet=12),
                   settlement_states=wallet.lab.settlement_summary('ledger 0 1 0\nledger 1 11 0\nwallet 3 1 0\nwallet 1 11 0'),
                   verified_payments=11, posted_without_capture_receipt=1)
        job.finish_counters(row, job.interrupted_bind_initial, settled=True)
        self.assertEqual(row['bind_path']['singles'], 4)
        with self.assertRaisesRegex(RuntimeError, 'Unreconciled'):
            wallet.bind.settlement(row)
        row['unpaid_recovery'] = dict(complete=True, returned=1, unlocked=1)
        wallet.bind.settlement(row)
        self.assertEqual(row['bind_path']['payments'], dict(captured=10, charges=11, posted=11, verified=11,
                                                            redeemed=11, used=11, missing_client_receipts=1))
        for change in (dict(posted_without_capture_receipt=0), dict(verified_payments=10), dict(expiry_confirmed=False),
                       dict(settlement_states=row['settlement_states'] | dict(invalid_links=1)),
                       dict(final_counts=row['final_counts'] | dict(postings=12))):
            with self.assertRaisesRegex(RuntimeError, 'Unreconciled'):
                wallet.bind.settlement(row | change)

    def test_bind_ladder_keeps_all_short_cohorts_and_stops_on_the_first_overloaded_probe(self):
        job = self.runner('component-bind-pair')
        job.dependencies = Mock()
        job.launch = Mock()
        job.save = Mock()
        job.settle = Mock()
        job.closed = Mock(return_value=True)
        job.phase = lambda phase: job.data.update(phase=phase)
        counters = dict.fromkeys(job.observed_order_counters(self.bind_metrics(False)), 0)
        counters.update(dict.fromkeys(('invalid', 'failed', 'split', 'quarantined'), 0))
        job.order_counters = Mock(return_value=counters)

        def measure(first, rate, seconds):
            stopped = rate == 20
            n = 0 if stopped else rate * seconds
            ok = not stopped and seconds > 1
            row = dict(first=first, rate=rate, seconds=seconds, planned=rate * seconds, launched=n,
                       scope='instant', interrupted=stopped, eligible=ok, template_closed=True,
                       audit_passed=not stopped, measured_reuse=ok, matched_receipts=n,
                       posted_without_capture_receipt=0, captured=n, verified_payments=n,
                       reports=dict(checkout=dict(peak=int(bool(n)))), windows=dict(checkout=dict(eligible=ok)),
                       final_counts=dict(orders=n, charges=n, postings=n, settlements=n, wallet=n),
                       settlement_states=wallet.lab.settlement_summary(f'ledger 1 {n} 0\nwallet 1 {n} 0' if n else ''),
                       delta=counters | dict(bind_singles=n), calls=dict(apply=n, pay=n),
                       split=dict(snapshot=dict(times=dict(bind=dict(count=n))), lookup=dict(times=dict(bind=None))))
            if stopped:
                job.finish_counters(row, counters)
            else:
                row['bind_path'] = wallet.bind.evidence(row, job.data)
            job.data['stages'].append(row)
            return ok

        job.measure_wallet = measure
        with patch.object(wallet.lab, 'check_host'), patch.object(wallet.Path, 'read_text', return_value='32768 60999'), \
                patch.object(wallet.lab, 'check_loopback'), patch.object(wallet.cloud_expiry, 'observe_returns') as returns:
            job.run()
        rows = job.data['stages']
        self.assertEqual([(r['rate'], r['seconds']) for r in rows], wallet.wallet_schedule('instant', True)[:7])
        self.assertEqual(job.data['highest_repeated_input'], 10)
        self.assertEqual(job.data['stop_rate'], 20)
        self.assertEqual(job.closed.call_count, len(rows))
        self.assertEqual(job.order_counters.call_count, 2)
        self.assertTrue(all(r['bind_path']['payments']['redeemed'] == r['verified_payments'] for r in rows))
        self.assertTrue(all(not r['bind_path']['path_exercised'] for r in rows))
        returns.assert_called_once_with(job)

    def test_expedite_pair_changes_only_reservation_before_order_validation(self):
        baseline = self.runner('component-notify-pair')
        for suite in wallet.expedite.PAIRS:
            first = self.runner(suite)
            previous = first.data | dict(phase='finished', passed=True)
            for job in (first, self.runner(suite, previous)):
                self.assertTrue(job.expedite_pair)
                self.assertTrue(job.data['server_await_delivery'])
                self.assertFalse(job.notification_pair or job.layout_trial or job.capture_trial)
                self.assertFalse(job.data['await_pending_signal'])
                self.assertEqual(job.wallet_environment(), baseline.wallet_environment())
                for service, port in job.ports.items():
                    options = baseline.service_options(service, service, port)
                    if job.arm == 'reserved' and service == 'coupon':
                        options.append('--mall.coupon.issue.expedite.reserve-before-validation=true')
                    self.assertEqual(job.service_options(service, service, port), options)
            for bad in (dict(reserve_before_validation=not first.data['reserve_before_validation']),
                        dict(await_pending_signal=True), dict(buckets=2), dict(partitions=8),
                        dict(combined_binding=False), dict(quote_context=False), dict(merchant_polling=True)):
                with self.assertRaisesRegex(RuntimeError, 'expedite comparison'):
                    self.runner(suite, previous | bad)

    def test_expedite_summary_requires_matched_qualified_fallbacks_in_either_direction(self):
        for suite, arms in wallet.expedite.PAIRS.items():
            def arm(name):
                rows = [dict(rate=10, seconds=seconds, first=index, eligible=True, interrupted=False,
                             audit_passed=True, expiry_confirmed=True, planned=10*seconds, captured=10*seconds,
                             verified_payments=10*seconds, windows=dict(checkout=dict(eligible=True)),
                             expedite_path=dict(path_exercised=name == 'reserved' and seconds == 60))
                        for index, seconds in enumerate((30, 60))]
                return dict(arm=name, suite=suite, stages=rows)

            data = arm(arms[1]) | dict(first_arm=arm(arms[0]))
            wallet.summarize_pair(data)
            self.assertEqual([item['path_exercised'] for item in data['matched_windows']], [False, True])
            data['first_arm']['stages'][1]['expiry_confirmed'] = False
            wallet.summarize_pair(data)
            self.assertEqual([item['seconds'] for item in data['matched_windows']], [30])

    def test_layout_pair_rejects_ignored_switches_and_unrelated_tuning(self):
        for suite in wallet.layout.PAIRS:
            first = self.runner(suite).data | dict(phase='finished', passed=True)
            for invalid in (dict(issuer_partitioning='bucket'), dict(buckets=8), dict(partitions=2),
                            dict(combined_binding=False), dict(optimized_pricing=True), dict(identity_reuse=True),
                            dict(quote_context=False), dict(direct_expedite=False), dict(route='gateway')):
                with self.assertRaisesRegex(RuntimeError, 'layouts'):
                    self.runner(suite, first | invalid)

    def test_layout_summary_uses_only_matched_originals_in_either_direction(self):
        def arm(name):
            enabled = name in ('quota-2', 'lanes-8')
            rows = [dict(rate=10, seconds=seconds, first=first, eligible=True, interrupted=False, audit_passed=True,
                         expiry_confirmed=True, planned=10*seconds, captured=10*seconds, verified_payments=10*seconds,
                         windows=dict(checkout=dict(eligible=True)), layout_path=dict(path_exercised=enabled))
                    for seconds, first in [(30, 1), (60, 2)]]
            return dict(arm=name, stages=rows)

        for left, right in wallet.layout.PAIRS.values():
            second = arm(right) | dict(first_arm=arm(left))
            second['stages'][1]['eligible'] = False
            second['stages'].append(second['stages'][1] | dict(first=3, eligible=True, repeat_of=2))
            wallet.summarize_pair(second)
            self.assertEqual(second['matched_windows'], [dict(first=1, rate=10, seconds=30, path_exercised=True)])

    def test_previous_result_must_match_before_reusing_ports_and_durability(self):
        suite = 'component-capture-pair'
        first = self.runner(suite).data | dict(phase='finished', passed=True, durability={'acks': 'all'})
        for invalid in (dict(phase='failed'), dict(passed=False), dict(arm='batch'), dict(revision='stale'),
                        dict(queue_pending_enabled=False), dict(first_arm={}), dict(guarded_capture_percent=50)):
            with self.assertRaises(RuntimeError):
                self.runner(suite, first | invalid)
        job = self.runner(suite, first)
        job.dependencies = Mock(side_effect=lambda: job.data.update(durability={'acks': '1'}))
        job.launch = Mock()
        with patch.object(wallet.lab, 'check_host'), patch.object(wallet.Path, 'read_text', return_value='32768 60999'), \
                patch.object(wallet.lab, 'check_loopback'), patch.object(wallet.cloud_orders, 'wait_for_reuse') as wait:
            with self.assertRaisesRegex(RuntimeError, 'durability'):
                job.run()
            wait.assert_called_once_with(wallet.lab.LAB_PORTS, (32768, 60999))
            job.launch.assert_not_called()

    def test_repeats_reserve_distinct_buyers_without_displacing_later_comparisons(self):
        job = self.runner('component-notify-reverse')
        job.measure_wallet = lambda first, rate, seconds: first
        subsequent = job.fixed_window(10, 60)
        buyers = {job.fixed_window(rate, seconds) for rate, seconds in wallet.wallet_schedule('instant', True)}
        for attempt in range(4):
            repeated = job.fixed_window(10, 30, repeat=True)
            self.assertNotIn(repeated, buyers)
            buyers.add(repeated)
            job.data['stages'].append(dict(first=repeated, repeat_of=570400000))
        self.assertEqual(job.fixed_window(10, 60), subsequent)
        self.assertTrue(all(570000000 <= uid < 580000000 for uid in buyers))

    def test_batch_gauges_and_charge_rows_are_checked_in_both_arms(self):
        for suite, enabled in [('component-capture-pair', False), ('component-capture-reverse', True)]:
            job = self.runner(suite)
            metrics = dict(enabled=int(enabled), workers=int(enabled), guarded_batches_enabled=int(enabled),
                           batches_total=0, batched_total=0, singles_total=12, fallback_total=0,
                           bypass_total=0, failures_total=0)
            payload = '\n'.join(f'mall_order_payment_capture_{k} {v}' for k, v in metrics.items())
            delta = job.observed_order_counters(payload) | dict(guarded_committed=12, guarded_rechecked=0)
            self.assertEqual(job.data['configured_capture_workers'], 1)
            self.assertEqual(job.data['observed_capture_workers'], int(enabled))
            with self.assertRaisesRegex(RuntimeError, 'guarded batch'):
                job.observed_order_counters(payload.replace(f'workers {int(enabled)}', 'workers 2'))
            timers = {'mall_order_payment_capture_queue': dict(count=12, mean_ms=2.5)} if enabled else {}
            row = dict(delta=delta, timers=dict(order=timers), statements={}, planned=12, captured=12, interrupted=False)
            self.assertFalse(wallet.capture_path(row, enabled)['path_exercised'])
            batched = delta | dict(capture_batches=2, capture_batched=8, capture_singles=4, capture_fallback=2,
                                   capture_bypass=1)
            if not enabled:
                with self.assertRaises(RuntimeError):
                    wallet.capture_path(row | dict(delta=batched), False)
                continue
            result = wallet.capture_path(row | dict(delta=batched), True)
            self.assertTrue(result['path_exercised'])
            self.assertEqual((result['batch_commits'], result['batch_rows'], result['singles']), (2, 8, 4))
            self.assertEqual((result['fallback'], result['bypass'], result['queue_ms']), (2, 1, 2.5))
            for change in (dict(capture_batches=5), dict(capture_batches=0), dict(capture_singles=5),
                           dict(guarded_committed=11), dict(guarded_rechecked=1), dict(capture_fallback=1),
                           dict(capture_bypass=3), dict(capture_failures=1), dict(capture_fallback=-1)):
                with self.assertRaises(RuntimeError):
                    wallet.capture_path(row | dict(delta=batched | change), True)
            with self.assertRaises(RuntimeError):
                wallet.capture_path(row | dict(timers=dict(order={})), True)

    def test_signal_registration_and_completions_are_bounded_by_read_only_fallbacks(self):
        prefix = 'mall_coupon_issue_expedite_await_pending_signal_enabled '
        raw = '\n'.join(f'mall_coupon_issue_expedite_operations_total{{outcome="signal_{key}"}} {value}'
                        for key, value in dict(wait=4, delivered=3, timeout=1, skipped=2).items())
        counts = wallet.notification_counters(prefix + '1\n' + raw, True)
        for text, enabled in ((prefix + '0\n' + raw, True), (prefix + '0\n' + raw, False),
                              (prefix + '1\n' + raw.replace('timeout', 'missing'), True)):
            with self.assertRaises(RuntimeError):
                wallet.notification_counters(text, enabled)
        counts.update(green_queue_pending=2, green_receipt_fallback=3, green_worker_queue=1,
                      receipt_direct=0, receipt_notified=0, receipt_timeout=0)
        receipts = dict(claim=dict(PENDING=7, DELIVERED=1), expedite=dict(PENDING=3, DELIVERED=3))
        row = dict(calls=dict(expedite=7, receipt=4), path_delta=counts, interrupted=False,
                   planned=8, pressure=dict(client_throttled=1), client_receipts=receipts)
        wallet.verify_client_receipts(row)
        for change in (dict(calls=dict(expedite=7, receipt=3)), dict(planned=9), dict(pressure=dict(client_throttled=0))):
            with self.assertRaises(RuntimeError):
                wallet.verify_client_receipts(row | change)
        result = wallet.notification_path(row, True)
        self.assertTrue(result['path_exercised'])
        self.assertEqual((result['waiting'], result['delivered'], result['timeout'], result['skipped']), (4, 3, 1, 2))
        for change in (dict(green_signal_wait=3), dict(green_signal_timeout=0), dict(green_signal_skipped=3),
                       dict(receipt_notified=1), dict(green_worker_queue=0)):
            with self.assertRaises(RuntimeError):
                wallet.notification_path(row | dict(path_delta=counts | change), True)
        for change in (dict(PENDING=2, DELIVERED=4), dict(PENDING=4, DELIVERED=2)):
            with self.assertRaises(RuntimeError):
                wallet.notification_path(row | dict(client_receipts=receipts | dict(expedite=change)), True)
        with self.assertRaises(RuntimeError):
            wallet.notification_path(row | dict(path_delta=counts | dict(green_signal_wait=0, green_signal_timeout=0,
                                                                         green_signal_delivered=0)), True)
        zero = row | dict(path_delta=dict.fromkeys(counts, 0))
        for enabled in (False, True):
            self.assertFalse(wallet.notification_path(zero, enabled)['path_exercised'])

    def test_same_duration_matched_windows_exclude_failed_original_even_after_a_clean_repeat(self):
        def row(rate, seconds, first, eligible=True, exercised=False):
            return dict(rate=rate, seconds=seconds, first=first, eligible=eligible, interrupted=False,
                        audit_passed=True, expiry_confirmed=True, planned=rate*seconds, captured=rate*seconds,
                        verified_payments=rate*seconds, windows=dict(checkout=dict(eligible=True)),
                        capture_path=dict(path_exercised=exercised))

        first = dict(arm='batch', stages=[row(10, 30, 1, exercised=True), row(10, 60, 2), row(20, 30, 3)])
        second = dict(arm='single', first_arm=first,
                      stages=[row(10, 30, 1), row(10, 60, 2), row(20, 30, 3, eligible=False),
                              row(20, 30, 4) | dict(repeat_of=3),
                              dict(rate=40, seconds=30, first=5, interrupted=True, eligible=False)])
        wallet.summarize_pair(second)
        self.assertEqual(second['highest_capture_input'], 20)
        self.assertEqual([r['first'] for r in second['failed_windows']], [3, 5])
        self.assertEqual(second['matched_windows'], [dict(first=1, rate=10, seconds=30, path_exercised=True),
                                                    dict(first=2, rate=10, seconds=60, path_exercised=False)])
        first['stages'][0]['first'] = 6
        with self.assertRaises(RuntimeError):
            wallet.summarize_pair(second)

    def test_interrupted_checkout_stops_the_ladder_and_still_checks_inventory_and_returns(self):
        job = self.runner('component-notify-pair')
        job.dependencies = Mock()
        job.launch = Mock()
        job.save = Mock()
        job.phase = lambda name: job.data.update(phase=name)
        job.settle = Mock()
        job.closed = Mock(return_value=True)

        def measure(first, rate, seconds):
            complete = rate != 20
            eligible = complete and seconds > 1
            job.data['stages'].append(dict(first=first, scope='instant', rate=rate, seconds=seconds,
                                          interrupted=not complete, eligible=eligible, measured_reuse=eligible,
                                          windows=dict(checkout=dict(eligible=eligible)),
                                          delta=dict.fromkeys(('invalid', 'failed', 'split', 'quarantined'), 0)))
            return eligible

        job.measure_wallet = measure
        with patch.object(wallet.lab, 'check_host'), patch.object(wallet.Path, 'read_text', return_value='32768 60999'), \
                patch.object(wallet.lab, 'check_loopback'), patch.object(wallet.cloud_expiry, 'observe_returns') as returns:
            job.run()
        rows = job.data['stages']
        self.assertEqual([(r['rate'], r['seconds']) for r in rows], wallet.wallet_schedule('instant', True)[:7])
        self.assertEqual(job.settle.call_count, 4)
        self.assertEqual(job.closed.call_count, len(rows))
        self.assertTrue(all(r['expiry_confirmed'] for r in rows))
        returns.assert_called_once_with(job)
        self.assertEqual(job.data['stop_rate'], 20)
        self.assertEqual(job.data['highest_clean_input'], 10)
        self.assertEqual(job.data['highest_repeated_input'], 10)
        self.assertEqual([row['first'] for row in job.data['failed_windows']], [rows[-1]['first']])


class WalletTest(unittest.TestCase):
    def test_same_snapshot_excludes_posting_before_charge(self):
        self.assertEqual(wallet.sample_summary([[1, 8, 5, 4], [2, 10, 10, 10]]),
                         dict(pending_post_peak=3, pending_use_peak=1, pending_end=0))
        for invalid in [[[1, 5, 6, 1]], [[1, 5, 4, 5]], [[1, 5, 4, 2], [2, 6, 6, 1]]]:
            with self.assertRaises(RuntimeError):
                wallet.sample_summary(invalid)

    def test_only_individual_steps_may_claim_single_request(self):
        totals = dict(total_paid=1, final_inflight=0, total_calls=1)
        report = dict(first=1, planned=1, launched=1, completed=1, failures={}, late=0, dropped=0,
                      per_second=dict(totals=totals))
        row = dict(scope='stages', first=1, planned=1, reports=dict.fromkeys(wallet.PLANS['stages'], report))
        wallet.verify_steps(row, 'stages')
        totals['total_calls'] = 2
        with self.assertRaises(RuntimeError):
            wallet.verify_steps(row, 'stages')

    def test_immediate_comparison_verifies_remote_reads_and_denies_hidden_queries(self):
        times = dict.fromkeys(('ready', 'quote', 'bind', 'pay', 'buyer'), dict(count=2))
        split = dict(snapshot=dict(times=times, forwarded=2, expedited=1, throttled=0),
                     lookup=dict(times=times, forwarded=0, expedited=0, throttled=0))
        delta = dict(quote_used=1, quote_fallback=3, quote_issued=4, remote_order_reads=3,
                     green_queue_pending=0, green_entry_permit=0, green_worker_queue=0, green_rejected=0, green_disabled=0, green_quarantined=0, green_failed=0, green_order_validations=0)
        calls = dict(claim=4, buy=4, quote=4, apply=4, pay=4, expedite=1, result=4)
        checkout = dict(per_second=dict(totals=dict(total_calls=25)))
        row = dict(planned=4, calls=calls, path_delta=delta, split=split, interrupted=False, reports=dict(checkout=checkout))
        wallet.check_instant(row)
        self.assertTrue(row['measured_reuse'])
        wallet.check_instant(row | dict(path_delta=delta | dict(remote_order_reads=4, green_order_validations=1)))
        for fields in [dict(path_delta=delta | dict(remote_order_reads=1)),
                       dict(path_delta=delta | dict(remote_order_reads=4)),
                       dict(path_delta=delta | dict(remote_order_reads=3, green_order_validations=1)),
                       dict(path_delta=delta | dict(remote_order_reads=5, green_order_validations=2)),
                       dict(calls=calls | dict(result=3, payment_lookup=1)),
                       dict(path_delta=delta | dict(quote_used=3, quote_fallback=1, remote_order_reads=1))]:
            with self.assertRaises(RuntimeError):
                wallet.check_instant(row | fields)

    def test_worker_pressure_is_distinct_from_client_throttling(self):
        counts = dict(green_entry_permit=2, green_worker_queue=34, green_rejected=36,
                      green_queue_pending=2, green_order_validations=36)
        split = dict(snapshot=dict(throttled=1), lookup=dict(throttled=1))
        self.assertEqual(wallet.priority_pressure(counts, split, 40),
                         dict(entry_rejected=2, worker_rejected=34, client_throttled=2, queue_pending=2))
        for delta in (dict(green_rejected=35), dict(green_queue_pending=5), dict(green_worker_queue=-1, green_rejected=1),
                      dict(green_entry_permit=7, green_rejected=41)):
            with self.assertRaises(RuntimeError):
                wallet.priority_pressure(counts | delta, split, 40)

    def test_instant_ladder_has_short_and_long_windows_without_cohort_overlap(self):
        steps = wallet.wallet_schedule('instant')
        self.assertEqual(steps[:4], [(1, 1), (1, 20), (3, 20), (5, 20)])
        self.assertEqual(len(set(steps)), len(steps))
        self.assertTrue(all(rate * seconds < 100000 for rate, seconds in steps))
        for rate in (200, 500, 1000):
            self.assertIn((rate, 30), steps)
            self.assertIn((rate, 60), steps)

    def test_delivery_and_quote_mixes_have_the_same_size_and_cover_pending_reads(self):
        group = dict(launched=10, snapshots=5, expedited=5, throttled=0, reads=1, ready=dict(count=10), buyer=dict(count=10))
        accounts = dict(wait=group | dict(wait=True), immediate=group | dict(wait=False))
        row = dict(planned=20, launched=20, delivery=accounts, interrupted=False, calls=dict(expedite=10, receipt=2),
                   path_delta=dict(receipt_direct=1, receipt_notified=3, receipt_timeout=6))
        wallet.verify_delivery(row)
        for field in ['launched', 'snapshots', 'expedited', 'reads']:
            other = row | dict(delivery=accounts | dict(wait=accounts['wait'] | {field: 0}))
            with self.assertRaises(RuntimeError):
                wallet.verify_delivery(other)
        with self.assertRaises(RuntimeError):
            wallet.verify_delivery(row | dict(path_delta=dict(receipt_direct=1, receipt_notified=2, receipt_timeout=7)))

    def test_repeat_requires_one_buyer_full_audit_and_no_throttling_or_delayed_settlement(self):
        timeline = dict(window_seconds=30, total_seconds=30.04, totals=dict(final_inflight=0))
        report = dict(per_second=timeline, failures={}, dropped=0, late=0, peak=9)
        window = dict(reasons=['persistent_net_backlog'], net_backlog=1)
        debt = dict(pending_end=0, pending_post_peak=1, pending_use_peak=3)
        row = dict(scope='instant', eligible=False, interrupted=False, seconds=30, planned=300, paid=300,
                   launched=300, captured=300, matched_receipts=300, measured_reuse=True, audit_passed=True,
                   template_closed=True, debt=debt, windows=dict(checkout=window), reports=dict(checkout=report),
                   path_delta=dict(green_rejected=0))
        self.assertTrue(wallet.single_buyer_drift(row))
        for change in (dict(windows=dict(checkout=window | dict(net_backlog=2))), dict(audit_passed=False),
                       dict(path_delta=dict(green_rejected=1)), dict(debt=debt | dict(pending_end=1)),
                       dict(interrupted=True), dict(matched_receipts=299), dict(scope='existing'),
                       dict(reports=dict(checkout=report | dict(late=1))), dict(debt=debt | dict(pending_use_peak=16))):
            self.assertFalse(wallet.single_buyer_drift(row | change))

    def test_recheck_keeps_original_and_needs_two_clean_new_cohorts(self):
        for results in ((True, True), (True, False), (False, True)):
            original = dict(first=570000000, rate=10, seconds=30, eligible=False)
            job = object.__new__(wallet.Wallet)
            job.data = dict(stages=[original])
            job.settle = Mock()
            job.delivery_sample = Mock(return_value=(0, dict(covered=True, ready=True, orders=0, sales=0)))
            job.save = Mock()
            def measure(first, rate, seconds):
                self.assertEqual((rate, seconds), (10, 30))
                ok = results[len(job.data['stages']) - 1]
                job.data['stages'].append(dict(first=first, eligible=ok))
                return ok
            job.measure_wallet = measure
            self.assertEqual(job.recheck(original), all(results))
            self.assertFalse(original['eligible'])
            rows = job.data['stages']
            self.assertEqual([r['first'] for r in rows], [570000000 + i*100000 for i in range(2+int(results[0]))])
            self.assertTrue(all(r['repeat_of'] == original['first'] for r in rows[1:]))
