import unittest

from cloud_claim_pressure import OUTCOMES, counters, evidence


class ClaimPressureTest(unittest.TestCase):
    @staticmethod
    def row():
        sample = dict(throttled=5, sentinel_rejected=0, admission_timeout=3, admission_overflow=2)
        text = '\n'.join(f'mall_coupon_issue_operations_total{{outcome="{k}",}} {v}.0' for k, v in sample.items())
        return dict(path_delta=counters(text), calls=dict(claim=30, expedite=18, buy=30),
                    throttling=dict(claim=5, expedite=7, buy=1))

    def test_disjoint_claim_and_expedite(self):
        result = evidence(self.row())
        self.assertTrue(result['consistent'])
        self.assertEqual(0, result['server']['sentinel_rejected'])
        self.assertEqual(3, result['server']['admission_timeout'])
        self.assertEqual(7, result['client']['expedite'])

    def test_lost_response_remains_unattributed(self):
        row = self.row()
        row['throttling']['claim'] -= 1
        result = evidence(row)
        self.assertFalse(result['consistent'])
        self.assertEqual(-1, result['client_minus_server'])
        row['path_delta']['claim_path_admission_timeout'] = 0
        self.assertEqual(3, evidence(row)['unexplained_server'])

    def test_only_registered_outcomes_and_known_endpoints(self):
        for response in ({'other': 2}, {'receipt': 1}, {'claim': 31}, {'claim': -1}, {'claim': True}):
            with self.assertRaises(RuntimeError):
                evidence(self.row() | dict(throttling=response))
        with self.assertRaises(RuntimeError):
            counters('')
        for name in OUTCOMES:
            row = self.row()
            row['path_delta']['claim_path_' + name] = -1
            with self.assertRaises(RuntimeError):
                evidence(row)

    def test_no_pressure_and_no_headers_persisted(self):
        row = self.row()
        result = evidence(dict(path_delta=dict.fromkeys(row['path_delta'], 0), calls={}, throttling={}))
        self.assertTrue(result['consistent'])
        self.assertFalse(result['client'])
