import unittest

import cloud_recovery as recovery


class RecoveryTest(unittest.TestCase):
    def test_only_verified_monotone_ledger_progress(self):
        actual = recovery.verify_curve([[0, 0], [10, 98], [20, 99], [30, 100]], 100)
        self.assertEqual(actual, dict(p50=10, p95=10, p99=20, p100=30))
        for curve in ([], [[0, 0], [1, 99]], [[0, 0], [1, 101], [2, 100]], [[0, 0], [0, 100]]):
            with self.assertRaises(RuntimeError):
                recovery.verify_curve(curve, 100)
