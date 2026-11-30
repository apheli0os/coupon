import contextlib
import io
import json
import sys
import unittest
from unittest.mock import patch

import verify


class InventoryVerificationTest(unittest.TestCase):
    def verify_activity(self, buckets, due=0):
        def query(sql):
            if "GROUP BY" in sql:
                return "0"
            if "SUM(quantity)" in sql or "sold_count" in sql:
                return "1"
            if "mall_order.seckill_order" in sql:
                return "2"
            return "0"

        def redis(*command):
            if command[0] == "ZCARD":
                return str(due)
            self.assertEqual(command[:2], ("--json", "MGET"))
            self.assertEqual(command[2:], tuple(f"seckill:{{7}}:stock:{n}" for n in range(16)))
            return json.dumps(buckets)

        metadata = {"totalStock": 16, "total": 10, "perUserLimit": 2}
        with (patch.object(sys, "argv", ["verify", "--template-id", "1", "--activity-id", "7", "--wait-mq", "0"]),
              patch.object(verify, "mysql_scalar", side_effect=query),
              patch.object(verify, "redis_cmd", side_effect=redis),
              patch.object(verify, "http_get", return_value=metadata),
              patch.object(verify, "issue_token", return_value="test"),
              contextlib.redirect_stdout(io.StringIO())):
            verify.main()

    def test_cancelled_orders_are_excluded_from_stock_conservation(self):
        self.verify_activity(["0"] + ["1"] * 15)

    def test_missing_negative_short_or_pending_stock_fails(self):
        cases = (([None] + ["1"] * 15, 0),
                 (["-1", "2"] + ["1"] * 14, 0),
                 (["0", "0"] + ["1"] * 14, 0),
                 (["0"] + ["1"] * 15, 1))
        for buckets, due in cases:
            with self.subTest(buckets=buckets, due=due), self.assertRaises(SystemExit) as failed:
                self.verify_activity(buckets, due)
            self.assertEqual(failed.exception.code, 1)
