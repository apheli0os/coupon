import unittest
from unittest.mock import patch

import cloud_checkout as lab
import cloud_issuer_checkout as journey


class IssuerCheckoutTest(unittest.TestCase):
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
