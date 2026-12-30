import unittest

from cloud_issuance_profile import GROUP, TOPIC, audit, demands, kafka_offsets, qualified


class IssuanceProfileTest(unittest.TestCase):
    def test_offsets_require_all_partitions_and_account_for_uncommitted_empty_partitions(self):
        rows = [f'{GROUP} {TOPIC} 0 5 7 2 consumer host client']
        rows += [f'{GROUP} {TOPIC} {i} - 0 - consumer host client' for i in range(1, 8)]
        offsets = kafka_offsets('\n'.join(rows))
        self.assertEqual(offsets[0], {'end': 7, 'committed': 5, 'lag': 2})
        self.assertEqual(offsets[1], {'end': 0, 'committed': None, 'lag': 0})
        with self.assertRaisesRegex(RuntimeError, 'Incomplete'):
            kafka_offsets('\n'.join(rows[:-1]))
        rows[0] = f'{GROUP} {TOPIC} 0 - 7 - consumer host client'
        self.assertEqual(kafka_offsets('\n'.join(rows))[0], {'end': 7, 'committed': None, 'lag': 7})
        rows[0] = f'{GROUP} {TOPIC} 0 6 7 2 consumer host client'
        with self.assertRaisesRegex(RuntimeError, 'Inconsistent'):
            kafka_offsets('\n'.join(rows))

    def test_partial_cohort_reconciles_ledger_by_template_and_buyer_bucket(self):
        first = 800000000
        ids = [10, 11, 12, 13]
        start = 100000
        driver = dict(samples=[[first + i, i * 100, i * 100 + 10, str(ids[i])] for i in range(4)],
                      failures={}, stop='scheduler', epoch=start)
        row = dict(planned=150, seconds=15, rate=10)
        initial = demands(150, 4, 4)
        tuples = [[first + i, ids[i], start + i * 100 + 5, start + i * 100 + 8] for i in range(4)]
        parts = []
        for index, total in enumerate(initial):
            records = tuples if index == 0 else []
            n = len(records)
            buckets = [[b, total // 4 + int(b < total % 4), n // 4, n // 4] for b in range(4)]
            parts.append((records, [total, n, n, n], buckets, [str(total - n), str(n), '0']))
        self.assertTrue(audit(row, driver, first, parts, 4))
        self.assertEqual(row['matched_wallet'], 4)
        self.assertEqual(row['templates'][0]['launched'], 4)
        self.assertEqual(row['templates'][1]['launched'], 0)
        parts[0][3][-1] = '1'
        self.assertFalse(audit(row, driver, first, parts, 4))
        self.assertIs(row['inventory_reconciled'], False)

    def test_qualification_requires_selected_path_and_full_wallet_delivery(self):
        count = 150
        row = dict(audited=True, idle_drained=True, planned=count, launched=count, accepted=count, delivered=count,
                   kind='fixed', within_500ms=count, scheduled_within_500ms=count, tail_ms=10, delay_ms=10,
                   events_reconciled=True, observer_errors=0,
                   observed_writes=count, past_window_writes=0, kafka_produced=0,
                   delta=dict(accepted=count, delivered=count, retry=0, dispatch_failed=0, cleanup_failed=0,
                              recovery_error=0, admission_overflow=0, admission_timeout=0, sentinel_rejected=0,
                              conflict=0, shard_failed=0, local_batch_sum=count, kafka_fetch_sum=0,
                              local_fallback_full=0, worker_0=count, worker_1=0, worker_2=0, worker_3=0))
        self.assertTrue(qualified(row, True))
        self.assertFalse(qualified(row, False))
        for patch in [dict(events_reconciled=False), dict(observer_errors=1), dict(delay_ms=101),
                      dict(tail_ms=1001), dict(scheduled_within_500ms=145), dict(within_500ms=145)]:
            with self.subTest(patch=patch):
                self.assertFalse(qualified(dict(row, **patch), True))
        row['past_window_writes'] = 1
        self.assertFalse(qualified(row, True))
        row['past_window_writes'] = 0
        row['delta']['worker_0'] -= 1
        self.assertFalse(qualified(row, True))
        row['delta']['worker_0'] += 1
        row['delta']['local_fallback_full'] = 1
        self.assertFalse(qualified(row, True))
        row['delta']['local_fallback_full'] = 0
        row['delta']['kafka_fetch_sum'] = count
        row['kafka_produced'] = count
        self.assertTrue(qualified(row, False))
        self.assertFalse(qualified(dict(row, delivered=count - 1), False))


if __name__ == '__main__':
    unittest.main()
