import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import cloud_green as green


class GreenTest(unittest.TestCase):
    def test_credit_check_waits_for_exact_owner_projection_and_released_leases(self):
        row = dict(template='41', planned=3)
        sql = Mock(side_effect=['3 2 2 1 0', '3 3 3 0 0'])
        with patch.object(green.time, 'sleep'):
            green.verify_notices(sql, row)
        self.assertEqual(2, sql.call_count)
        self.assertEqual(3, row['credit_evidence']['notified'])
        self.assertIn('n.user_id=i.user_id', sql.call_args.args[0])
        with self.assertRaises(RuntimeError):
            green.verify_notices(sql, dict(row, template='41 OR 1'))
        with self.assertRaises(RuntimeError), patch.object(green.time, 'monotonic', side_effect=[0, 35]):
            green.verify_notices(lambda _: '3 3 2 0 0', row)

    def test_same_rate_and_duration_in_all_arms(self):
        runner = SimpleNamespace(data=dict(mix_rate=10))
        rows = green.GreenCheckout.schedule(runner)
        self.assertEqual(rows[2:], [('probe', 10, 30)] * 5)

    def test_zero_intent_cannot_expedite(self):
        row = dict(launched=100, planned=100, requests={}, green=dict(selected=0, used=0, percent=0, throttled=0),
                   delta={'green_' + k: 0 for k in green.EVENTS})
        green.validate_mix(row, 0)
        row['delta']['green_leased'] = 1
        with self.assertRaises(RuntimeError):
            green.validate_mix(row, 0)
        row['green'].update(percent=10, selected=10, used=3)
        row['requests']['expedite'] = 3
        row['delta'].update(green_credited=1, green_replayed=1)
        green.validate_mix(row, 10)
        row['delta']['green_replayed'] = 3
        with self.assertRaises(RuntimeError):
            green.validate_mix(row, 10)

    def test_wrong_mix_never_counts(self):
        row = dict(launched=200, planned=200, requests={}, green=dict(selected=1, used=0, percent=1, throttled=0))
        with self.assertRaises(RuntimeError):
            green.validate_mix(row, 1)
