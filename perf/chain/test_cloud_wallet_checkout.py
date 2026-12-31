import os
import unittest
from unittest.mock import Mock, patch

import cloud_wallet_checkout as trial


class WalletCheckoutTest(unittest.TestCase):
    def test_quote_key_is_ephemeral_and_scoped_to_the_two_quote_services(self):
        def init(runner, stack, lanes, mode):
            runner.data = {}
            runner.app_environment = {}
        with patch.dict(os.environ, dict(SUITE=trial.TRADE, GITHUB_ACTIONS='true', RUNNER_ENVIRONMENT='github-hosted')), \
                patch.object(trial, 'require_mode'), patch.object(trial.lab.Runner, '__init__', init):
            first = trial.WalletCheckout(None, 1, 'smoke')
            other = trial.WalletCheckout(None, 1, 'smoke')
            key = first.service_environment('seckill')['MALL_QUOTE_CONTEXT_KEY']
            self.assertRegex(key, r'^[0-9a-f]{64}$')
            self.assertEqual(key, first.service_environment('coupon')['MALL_QUOTE_CONTEXT_KEY'])
            self.assertNotEqual(key, other.service_environment('coupon')['MALL_QUOTE_CONTEXT_KEY'])
            for service in ('gateway', 'order'):
                self.assertNotIn('MALL_QUOTE_CONTEXT_KEY', first.service_environment(service))
            self.assertNotIn(key, str(first.data))

    def test_trade_is_bounded_and_does_not_extend_smoke(self):
        runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        runner.data = dict(workload='smoke', experiment=trial.SUITE)
        self.assertEqual([('single', 1, 1), ('warmup', 5, 20), ('probe', 10, 20)], runner.schedule())
        runner.data['experiment'] = trial.TRADE
        self.assertEqual([('probe', n, 30) for n in (10, 20, 40, 80, 160, 320)], runner.schedule()[2:])

    def test_incomplete_trade_reconciles_but_cannot_count_as_passed(self):
        runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        runner.data = dict(workload='smoke', experiment=trial.TRADE)
        row = dict(status='incomplete', audit_passed=False, template_closed=True, paid=2, planned=3)
        with patch.object(trial.lab.Runner, 'measure', return_value=row):
            self.assertFalse(runner.measure(0, 'probe', 10, 30)['audit_passed'])
            row['template_closed'] = False
            with self.assertRaises(RuntimeError):
                runner.measure(0, 'probe', 10, 30)

    def test_only_hosted_manual_primary_stack_can_enter(self):
        env = dict(SUITE=trial.SUITE, GITHUB_EVENT_NAME='workflow_dispatch', CHECKOUT_SECOND_STACK='false')
        with patch.object(trial.lab, 'SECOND_STACK', False), patch.object(trial.lab, 'check_host') as check:
            with patch.dict(os.environ, env, clear=True):
                trial.require_mode()
                check.assert_called_once()
            for change in (dict(SUITE='smoke'), dict(GITHUB_EVENT_NAME='push'), dict(CHECKOUT_SECOND_STACK='true'),
                           dict(CLAIM_DIRECT='true'), dict(CHECKOUT_ROUTE='direct')):
                with patch.dict(os.environ, env | change, clear=True), self.assertRaises(RuntimeError):
                    trial.require_mode()

    def test_legacy_and_redis_payment_proofs_use_their_own_original_key(self):
        for runner in (trial.lab.Runner, trial.WalletCheckout):
            client = runner.__new__(runner)
            client.lanes = 1
            client.sql = Mock(return_value='')
            client.verified_payments(dict(template='12', activity='13'))
            query = client.sql.call_args.args[0]
            self.assertIn('r.request_key=' + ('w' if client.redis_issuance else 'i') + '.request_key', query)
            self.assertEqual(not client.redis_issuance, 'coupon_claim_issue' in query)
            for required in ('local_channel_charge', 'order_payment_ledger', 'coupon_settlement', 'w.status=1',
                             's.status=1', "r.state='CREATED'", 's.pay_amount=o.pay_amount', 'l.paid_at=c.captured_at'):
                self.assertIn(required, query)

    def test_closed_template_must_have_no_secondary_inventory_or_pending_delivery(self):
        checkout = trial.WalletCheckout.__new__(trial.WalletCheckout)
        checkout.redis = 'isolated'
        epoch = 'a' * 40 + ':' + 'b' * 40
        row = dict(planned=1, first=510000000, template='12')
        receipts = [(510000000, '7', '501')]
        proof = ['epoch', epoch, 'total', '1', 'remaining', '0', 'limit', '1', 'state', 'closed',
                 'g:510000000:checkout-12-510000000', '501:1001', 'u:510000000', '1', 'pending']
        snapshot = ([], [1, 0, 0, 1], [], ['missing', '0', '0'])
        with patch.object(trial.claims.ClaimRunner, 'template_evidence', return_value=snapshot) as inventory, \
                patch.object(trial.lab, 'execute') as read:
            def check(values):
                read.return_value = '\n'.join(values)
                checkout.sql = Mock(side_effect=['510000000 501 1001', epoch, '0'])
                checkout.check_wallet(row, receipts)
            check(proof)
            self.assertEqual(1, row['redis_grants'])
            self.assertIn('w.status=1 AND w.order_id IS NOT NULL', checkout.sql.call_args_list[0].args[0])
            for change in ({'closed': 'open'}, {'501:1001': '502:1001'}, {'501:1001': '501:1002'},
                           {proof[10]: 'g:510000000:issue-510000000'}):
                with self.assertRaises(RuntimeError):
                    check([change.get(k, k) for k in proof])
            with self.assertRaises(RuntimeError):
                check(proof + ['510000000:checkout-12-510000000'])
            for values in ([1, 0, 1, 1], [1, 1, 0, 1]):
                inventory.return_value = ([], values, [], snapshot[-1])
                with self.assertRaises(RuntimeError):
                    check(proof)

    def test_lost_or_unconsumed_delivery_message_cannot_pass(self):
        row = dict(audit_passed=True, template_closed=True, paid=1, planned=1, wallet_rows=1, redis_grants=1)
        counters = {'redis_' + name: 0 for name in trial.wallet.QUEUE_METRICS}
        runner = trial.WalletCheckout.__new__(trial.WalletCheckout)
        with patch.object(trial.lab.Runner, 'measure', return_value=row):
            for sent, fetched in ((0, 0), (1, 0), (0, 1)):
                row['delta'] = counters | dict(redis_kafka_sent=sent, redis_kafka_fetched=fetched)
                with self.assertRaises(RuntimeError):
                    runner.measure(0, 'single', 1, 1)
            row['delta'] = counters | dict(redis_kafka_sent=1, redis_kafka_fetched=1)
            self.assertIs(row, runner.measure(0, 'single', 1, 1))
