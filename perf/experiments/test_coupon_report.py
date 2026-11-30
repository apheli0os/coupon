import unittest
from decimal import Decimal

from coupon_report import parse_sources, summarize


class ReportTests(unittest.TestCase):
    def test_merges_user_level_moments_before_comparing_arms(self):
        rows = [
            ("0", "1", "0", "0", "0", "0", "0", "0", "0"),
            ("0", "1", "1", "1", "2", "10", "5", "3", "9"),
            ("1", "1", "1", "1", "1", "9", "0", "7", "49"),
        ]
        result = summarize(rows)
        self.assertEqual(Decimal("0.5"), result["groups"]["control"]["paid_conversion"])
        self.assertEqual(Decimal("5.5"), result["treatment_minus_control"]["net_per_assigned"]["difference"])
        self.assertIsNone(result["treatment_minus_control"]["paid_conversion"]["approximate_ci95"])

    def test_confidence_interval_uses_users_as_independent_units(self):
        result = summarize([("0", "40", "0", "20", "20", "20", "0", "20", "20"),
                            ("1", "40", "40", "20", "20", "20", "0", "20", "20")])
        for item in result["treatment_minus_control"].values():
            lower, upper = item["approximate_ci95"]
            self.assertLess(lower, 0)
            self.assertEqual(-lower, upper)
        self.assertIsNone(summarize([])["treatment_minus_control"]["net_per_assigned"])

    def test_missing_duplicate_or_mixed_shards_are_rejected(self):
        for values in [["mall_order_1"], ["mall_order_0"] * 2, ["mall_order", "mall_order_1"]]:
            with self.assertRaises(ValueError):
                parse_sources(values)
        self.assertEqual("primary", parse_sources(["mall_order:primary"])[0].login_path)
        self.assertEqual("mall_order_0", parse_sources(["mall_order_1:b", "mall_order_0:a"])[0].database)


if __name__ == "__main__":
    unittest.main()
