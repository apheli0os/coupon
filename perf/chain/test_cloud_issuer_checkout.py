import unittest
from unittest.mock import patch

import cloud_checkout as lab
import cloud_issuer_checkout as journey


class IssuerCheckoutTest(unittest.TestCase):
    def test_issued_profile_drains_before_ramping_with_every_original_stage_intact(self):
        runner = journey.IssuerCheckout.__new__(journey.IssuerCheckout)
        runner.data = dict(workload='warmed', issuer_sql='issued')
        runner.prepared = False
        original = lab.boot_plan('warmed') + lab.probe_plan('warmed')
        plan = runner.schedule()
        self.assertEqual(plan[1:3], [('primer', 1, 20), ('primer', 3, 20)])
        self.assertEqual([plan[0], *plan[3:]], original)
        with patch.object(lab.Runner, 'measure', return_value=dict(audit_passed=False)), patch.object(runner, 'settle') as settle:
            runner.measure(1, *plan[1])
            settle.assert_called_once_with('after-cold-probe')
        runner.data['issuer_sql'] = 'mapper'
        self.assertEqual(runner.schedule(), original)

    def test_post_benchmark_application_settings_preserve_gateway_and_payment_protection(self):
        runner = journey.IssuerCheckout.__new__(journey.IssuerCheckout)
        runner.lanes = 1
        runner.prepared = True
        runner.data = dict(workload='warmed', buckets=1, issuer_sql='issued', issuer_profile='64x128', issuer_wait_ms=12, preflight_mode='combined')
        for service in lab.PORTS:
            flags = runner.service_options(service, service, lab.PORTS[service])
            if service == 'coupon':
                self.assertIn('--server.tomcat.threads.max=128', flags)
                self.assertIn('--spring.datasource.hikari.data-source-properties.prepStmtCacheSqlLimit=8192', flags)
                self.assertIn('--mall.coupon.issue.read-ahead=true', flags)
                self.assertIn('--mall.coupon.issue.async-first-send=true', flags)
                self.assertIn('--mall.coupon.issue.reuse-verified-snapshots=true', flags)
                self.assertIn('--mall.coupon.issue.prepared-delivery-read=true', flags)
                self.assertIn('--mall.coupon.issue.fetch-min-bytes=32768', flags)
                self.assertIn('--spring.kafka.producer.compression-type=lz4', flags)
                self.assertIn('--spring.kafka.producer.properties[linger.ms]=20', flags)
                self.assertIn('--mall.coupon.issue.batch-wake-size=8', flags)
                self.assertIn('--mall.coupon.issue.reuse-created-dispatch=true', flags)
                self.assertIn('--mall.coupon.issue.batch-linger-ms=12', flags)
                self.assertIn('--mall.coupon.issue.combined-preflight=true', flags)
                self.assertNotIn('--mall.coupon.issue.max-inflight=2147483647', flags)
            else:
                self.assertEqual(lab.flags(service, 1, 1), flags)
        delta = dict(wallet_bound=7, ledger_inserts=7, delivery_reads=7, dispatch_created=7, dispatch_decoded=0,
                     preflight_failed=0, ahead_unavailable=0, publisher_queued=6, publisher_started=6,
                     snapshot_verified=7, snapshot_decoded=0, publisher_inline=1, publisher_abandoned=0, publisher_depth=0)
        row = dict(audit_passed=True, paid=7, delta=delta)
        with patch.object(lab.Runner, 'measure', return_value=row):
            self.assertIs(runner.measure(1, 'probe', 10, 30), row)
            delta.update(delivery_reads=6)
            with self.assertRaises(RuntimeError):
                runner.measure(1, 'probe', 10, 30)
            delta.update(delivery_reads=7, snapshot_verified=6, snapshot_decoded=1)
            with self.assertRaises(RuntimeError):
                runner.measure(1, 'probe', 10, 30)
            delta.update(snapshot_verified=7, snapshot_decoded=0, dispatch_created=6)
            with self.assertRaises(RuntimeError):
                runner.measure(1, 'probe', 10, 30)

    def test_wallet_companion_changes_only_grouping_and_refuses_unprotected_profiles(self):
        env = dict(ISSUER_WALLET_STACK='true', GITHUB_SHA='a' * 40)
        with patch.dict(journey.os.environ, env), patch.object(journey.lab, 'SECOND_STACK', False), patch.object(
                journey.os, 'sched_getaffinity', create=True, return_value=set(range(4))), journey.ExitStack() as stack:
            candidate = journey.IssuerCheckout(stack, 'issued', '64x256', 12, 2)
            with self.assertRaises(RuntimeError):
                journey.IssuerCheckout(stack, 'issued', '64x128', 12, 2)
            with patch.dict(journey.os.environ, ISSUER_WALLET_STACK='false'):
                baseline = journey.IssuerCheckout(stack, 'issued', '64x256', 12, 2)
            for service, port in journey.lab.PORTS.items():
                expected = {'--mall.coupon.issue.combine-wallets=true'} if service == 'coupon' else set()
                old = set(baseline.service_options(service, service, port))
                self.assertEqual(old | expected, set(candidate.service_options(service, service, port)))

    def test_protected_two_buckets_do_not_change_seckill_lanes(self):
        with patch.dict(lab.os.environ, GITHUB_SHA='a'*40), patch.object(
                lab.os, 'sched_getaffinity', create=True, return_value=set(range(4))), journey.ExitStack() as stack:
            runner = journey.IssuerCheckout(stack, 'issued', '64x256', 12, 2)
            self.assertEqual(runner.lanes, 1)
            for service in lab.PORTS:
                options = runner.service_options(service, service, lab.PORTS[service])
                if service == 'coupon':
                    self.assertIn('--mall.coupon.issue.bucket-count=2', options)
                    self.assertIn('--mall.coupon.issue.partition-by-bucket=true', options)
                    self.assertIn('--mall.coupon.issue.partitions-per-bucket=4', options)
                    self.assertIn('--mall.coupon.issue.combined-bucket-view=true', options)
                else:
                    self.assertEqual(lab.flags(service, 1, 1), options)
            with self.assertRaises(RuntimeError):
                journey.IssuerCheckout(stack, 'mapper', buckets=2)

    def test_wider_issuer_preserves_the_protected_admission_limit(self):
        runner = journey.IssuerCheckout.__new__(journey.IssuerCheckout)
        runner.lanes = 1
        runner.prepared = True
        for profile in ('64x128', '64x256', '128x256'):
            width, threads = profile.split('x')
            runner.data = dict(workload='warmed', buckets=1, issuer_sql='issued',
                               issuer_profile=profile, issuer_wait_ms=0, preflight_mode='combined')
            flags = runner.service_options('coupon', 'coupon', lab.PORTS['coupon'])
            self.assertIn('--mall.coupon.issue.batch-linger-ms=0', flags)
            self.assertIn('--mall.coupon.issue.batch-size=' + width, flags)
            self.assertIn('--server.tomcat.threads.max=' + threads, flags)
            self.assertFalse(any('max-inflight' in flag or 'sentinel.' in flag for flag in flags))
        with self.assertRaises(RuntimeError):
            journey.IssuerCheckout(None, 'mapper', '128x256')

    def test_only_coupon_service_changes_and_controls_keep_ordinary_limits(self):
        runner = journey.IssuerCheckout.__new__(journey.IssuerCheckout)
        runner.lanes = 8
        runner.data = dict(workload='warmed', buckets=8)
        for service in lab.PORTS:
            runner.prepared = False
            control = runner.service_options(service, service, lab.PORTS[service])
            self.assertEqual(lab.flags(service, 8, 8), control)
            runner.prepared = True
            extra = ['--mall.coupon.issue.prepared-wallet=true', '--mall.coupon.issue.prepared-ledger=true']
            self.assertEqual(control + (extra if service == 'coupon' else []),
                             runner.service_options(service, service, lab.PORTS[service]))

    def test_preflight_pair_keeps_gateway_and_payment_flags_identical(self):
        runner = journey.IssuerCheckout.__new__(journey.IssuerCheckout)
        runner.lanes = 1
        runner.prepared = True
        for arm in ('combined', 'separate'):
            runner.data = dict(workload='warmed', buckets=1, issuer_sql=arm, preflight_mode=arm)
            for service in lab.PORTS:
                flags = runner.service_options(service, service, lab.PORTS[service])
                if service == 'coupon':
                    self.assertIn('--mall.coupon.issue.combined-preflight=' + str(arm == 'combined').lower(), flags)
                    self.assertIn('--mall.coupon.issue.bucket-count=1', flags)
                    self.assertIn('--mall.coupon.reconcile-bound-pages=true', flags)
                    self.assertNotIn('--mall.coupon.issue.max-inflight=2147483647', flags)
                else:
                    self.assertEqual(lab.flags(service, 1, 1), flags)
            delta = dict(preflight_failed=0, preflight_history=0, preflight_fresh=13)
            row = dict(audit_passed=False, delta=delta)
            with patch.object(lab.Runner, 'measure', return_value=row):
                if arm == 'combined':
                    self.assertIs(runner.measure(1, 'probe', 10, 30), row)
                else:
                    with self.assertRaises(RuntimeError):
                        runner.measure(1, 'probe', 10, 30)
                delta['preflight_failed'] = 1
                with self.assertRaises(RuntimeError):
                    runner.measure(1, 'probe', 10, 30)

    def test_prepared_checkout_requires_runtime_gauges_and_sufficient_bound_rows(self):
        runner = journey.IssuerCheckout.__new__(journey.IssuerCheckout)
        runner.data = dict(issuer_sql='prepared')
        runner.prepared = True
        coupon = ('mall_coupon_issue_wallet_prepared 1\nmall_coupon_issue_wallet_bound_total 10\n'
                  'mall_coupon_issue_ledger_prepared 1\nmall_coupon_issue_ledger_lookups_total 0\n'
                  'mall_coupon_issue_ledger_inserts_total 10')
        with patch.object(lab.Runner, 'counters', return_value={}), patch.object(lab, 'fetch', return_value=coupon):
            counts = runner.counters()
        journey.verify_writes(dict(audit_passed=True, paid=10, delta=counts))
        for key in ('wallet_bound', 'ledger_inserts'):
            with self.assertRaises(RuntimeError):
                journey.verify_writes(dict(audit_passed=True, paid=10, delta={**counts, key: 9}))
