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
            expected = expected_env | dict(CHECKOUT_LAYOUT_PAIR='true') if job.layout_trial else expected_env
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
                if (job.notification_pair or job.expedite_pair) and service == 'coupon':
                    extra = ['--mall.coupon.issue.await-delivery=true',
                             '--mall.coupon.issue.expedite.await-pending-signal=' + str(job.arm == 'signal').lower()]
                    if job.arm == 'reserved':
                        extra.append('--mall.coupon.issue.expedite.reserve-before-validation=true')
                if job.arm in wallet.layout.ARMS:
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
                self.assertCountEqual(options, baseline + extra)
                self.assertEqual(wallet.lab.pricing_flags(service, 'target', profile=reference.data),
                                 wallet.lab.pricing_flags(service, 'target', profile=job.data))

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
