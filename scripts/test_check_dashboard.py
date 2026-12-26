import json
import unittest
from pathlib import Path

from scripts.check_dashboard import rules_for_dashboard


class DashboardTest(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1]
        path = root / 'monitoring/grafana/dashboards/mall-order-chain.json'
        self.dashboard = json.loads(path.read_text(encoding='utf8'))

    def test_checkout_queries_are_distinct_and_cover_the_completion_path(self):
        rows = rules_for_dashboard(self.dashboard)['groups'][0]['rules']
        self.assertEqual(len(rows), len({row['record'] for row in rows}))
        combined = ' '.join(row['expr'] for row in rows)
        self.assertNotIn('$__', combined)
        for metric in ('mall_gateway_result_unavailable_total', 'mall_gateway_payment_intake_percent', 'mall_seckill_creation_read_total',
                       'mall_coupon_issue_receipt_grace_extended_total', 'mall_order_payment_merchant_posted_total'):
            self.assertIn(metric, combined)

    def test_overlaps_duplicates_and_unexpanded_variables_are_rejected(self):
        first, second = self.dashboard['panels'][:2]
        for invalid in (dict(first, title=''), dict(first, id=second['id']), dict(first, gridPos=second['gridPos']),
                        dict(first, targets=[]), dict(first, targets=first['targets'] * 2),
                        dict(first, targets=[{'refId': 'A', 'expr': '$__unexpected'}])):
            with self.subTest(panel=invalid['id']), self.assertRaises(ValueError):
                rules_for_dashboard({'panels': [invalid, second]})
