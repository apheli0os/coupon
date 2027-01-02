import json
import unittest
from unittest.mock import MagicMock, patch

import cloud_collision as collision


def make_draft(activity, first, base):
    return dict(activity=str(activity), first=first, base_partition=base,
                partitions=sorted((base + lane) % 8 for lane in range(4)))


def make_row(activity, first, rate=10, seconds=20, completed=None, launched=None, failures=None,
             eligible=True, reasons=None, clock=(1000.0, 21000.0)):
    planned = rate * seconds
    launched = planned if launched is None else launched
    completed = launched if completed is None else completed
    return dict(
        activity=str(activity),
        first=first,
        rate=rate,
        seconds=seconds,
        planned=planned,
        launched=launched,
        completed=completed,
        late=0,
        dropped=0,
        mode='plain',
        calls=dict(buy=launched, result=launched, pay=completed),
        failures=dict(failures or {}),
        receipts=[[first + i, str(1000 + i), (i % 4), str(i), f'1:{i + 1}:1'] for i in range(launched)],
        clock_ms=list(clock),
        latency_ms=dict(
            visible=dict(count=launched, p50=12.0, p95=25.0, p99=40.0),
            pay=dict(count=completed, p50=8.0, p95=16.0, p99=24.0),
        ),
        per_second=dict(totals=dict(total_calls=launched * 2 + completed, total_paid=completed, final_inflight=0)),
        status='completed' if completed == planned and not failures else 'incomplete',
        audit_passed=True,
        window=dict(
            eligible=eligible,
            reasons=list(reasons or []),
            http_qps=round(rate * 3.0, 3),
            completion_tps=float(rate),
            net_backlog=0,
            effective_inflight=2.5,
        ),
    )


class CloudCollisionTest(unittest.TestCase):
    def test_base_partition_matches_kafka_murmur2_vectors(self):
        expected = {'1': 7, '10': 6, '101': 2, '1000': 6, '94905': 6}
        for activity, base in expected.items():
            observed, parts = collision.draft_partitions(activity)
            self.assertEqual(observed, base)
            self.assertEqual(parts, sorted((base + lane) % 8 for lane in range(4)))

    def test_select_pair_quad_avoids_greedy_trap_and_preserves_distinct_drafts(self):
        pool = [
            make_draft(101, 560000000, 0),
            make_draft(102, 560100000, 0),
            make_draft(103, 560200000, 4),
            make_draft(104, 560300000, 1),
            make_draft(105, 560400000, 1),
        ]
        selected = collision.select_pair_quad(pool)
        self.assertIsNotNone(selected)
        ov_geom = collision.pair_geometry('overlap', selected['overlap'])
        co_geom = collision.pair_geometry('complementary', selected['complementary'])
        self.assertEqual(ov_geom['bases'], [1, 1])
        self.assertEqual(ov_geom['expected_partition_count'], 4)
        self.assertEqual(ov_geom['overlap_partitions'], [1, 2, 3, 4])
        self.assertEqual(co_geom['base_distance'], 4)
        self.assertEqual(co_geom['expected_partitions'], list(range(8)))
        self.assertEqual(co_geom['overlap_partitions'], [])
        all_ids = [d['activity'] for arm in ('overlap', 'complementary') for d in selected[arm]]
        self.assertEqual(len(all_ids), len(set(all_ids)))

    def test_select_pair_quad_returns_none_when_no_complementary_remains(self):
        pool = [
            make_draft(201, 560000000, 0),
            make_draft(202, 560100000, 0),
            make_draft(203, 560200000, 1),
            make_draft(204, 560300000, 2),
            make_draft(205, 560400000, 3),
        ]
        self.assertIsNone(collision.select_pair_quad(pool))

    def test_pair_geometry_rejects_misaligned_pairs(self):
        with self.assertRaises(RuntimeError):
            collision.pair_geometry('overlap', [make_draft(1, 560000000, 0), make_draft(2, 560100000, 1)])
        with self.assertRaises(RuntimeError):
            collision.pair_geometry('complementary', [make_draft(1, 560000000, 0), make_draft(2, 560100000, 3)])

    def test_parse_drafts_validates_stride_and_unique_decimal_ids(self):
        raw = dict(drafts=[dict(activity='1', first=560000000), dict(activity='101', first=560100000)])
        parsed = collision.parse_drafts(raw, [560000000, 560100000])
        self.assertEqual([d['base_partition'] for d in parsed], [7, 2])
        with self.assertRaises(RuntimeError):
            collision.parse_drafts(dict(drafts=[dict(activity='1', first=560000001)]), [560000001])
        with self.assertRaises(RuntimeError):
            collision.parse_drafts(dict(drafts=[dict(activity='1', first=560000000),
                                                dict(activity='1', first=560100000)]), [560000000, 560100000])

    def test_validate_run_payload_checks_overlap_skew_and_latencies(self):
        drafts = [make_draft(1, 560000000, 7), make_draft(101, 560100000, 2)]
        rows = [make_row(1, 560000000, 10, 20, clock=(1000, 21000)),
                make_row(101, 560100000, 10, 20, clock=(1015, 21015))]
        sync = collision.validate_run_payload(dict(rows=rows, start_skew_ms=15.0), drafts, 10, 20)
        self.assertEqual(sync['start_skew_ms'], 15.0)
        self.assertGreater(sync['overlap_ratio'], 0.99)
        non_overlapping = [make_row(1, 560000000, 10, 20, clock=(1000, 2000)),
                           make_row(101, 560100000, 10, 20, clock=(3000, 4000))]
        with self.assertRaisesRegex(RuntimeError, 'overlap'):
            collision.validate_run_payload(dict(rows=non_overlapping, start_skew_ms=2000), drafts, 10, 20)
        bad_lat = make_row(1, 560000000, 10, 20)
        bad_lat['latency_ms'].pop('pay')
        with self.assertRaisesRegex(RuntimeError, 'latency'):
            collision.validate_run_payload(dict(rows=[bad_lat, rows[1]], start_skew_ms=5), drafts, 10, 20)
        zero_done = make_row(1, 560000000, 10, 20, launched=2, completed=0, failures=dict(http_429_429=2))
        zero_done['latency_ms'] = {}
        collision.validate_run_payload(dict(rows=[zero_done, rows[1]], start_skew_ms=5), drafts, 10, 20)

    def test_summarize_lag_identifies_busiest_partition_growth_and_offsets(self):
        before = collision.parse_lag_sample(json.dumps(dict(
            available=True, ts_ms=1000, covered=True, total_lag=0,
            end=[0] * 8, committed=[0] * 8, lag=[0] * 8,
        )))
        after = collision.parse_lag_sample(json.dumps(dict(
            available=True, ts_ms=25000, covered=True, total_lag=0,
            end=[100, 100, 100, 100, 0, 0, 0, 0],
            committed=[100, 100, 100, 100, 0, 0, 0, 0],
            lag=[0] * 8,
        )))
        samples = []
        for idx, p2_lag in enumerate([1, 2, 5, 8, 12, 16, 20, 24]):
            lags = [1, 2, p2_lag, 1, 0, 0, 0, 0]
            ends = [10 * (idx + 1)] * 4 + [0] * 4
            commits = [e - l for e, l in zip(ends, lags)]
            samples.append(collision.parse_lag_sample(json.dumps(dict(
                available=True, ts_ms=2000 + idx * 1000, covered=True, total_lag=sum(lags),
                end=ends, committed=commits, lag=lags,
            ))))
        summary = collision.summarize_lag(samples, [0, 1, 2, 3], before, after, seconds=20)
        self.assertTrue(summary['covered_all'])
        self.assertTrue(summary['complete'])
        self.assertTrue(summary['monotonic_offsets'])
        self.assertEqual(summary['missed_samples'], 0)
        self.assertEqual(summary['busiest_partition'], 2)
        self.assertEqual(summary['busiest_partition_start_lag'], 1)
        self.assertEqual(summary['busiest_partition_peak_lag'], 24)
        self.assertEqual(summary['busiest_partition_end_lag'], 24)
        self.assertGreater(summary['busiest_partition_growth'], 0)
        self.assertGreater(summary['busiest_partition_growth_per_s'], 0)
        self.assertEqual(summary['inactive_partitions_lag_peak'], 0)
        self.assertEqual(summary['produced_by_partition']['2'], 100)
        self.assertEqual(summary['committed_by_partition']['2'], 100)
        self.assertEqual(summary['window_produced_by_partition']['2'], 70)
        self.assertEqual(summary['window_committed_by_partition']['2'], 47)
        self.assertIsNone(summary['window_commit_ratio_by_partition']['4'])
        self.assertGreater(summary['window_commit_ratio'], 0)

    def test_summarize_lag_never_treats_missing_samples_as_zero(self):
        before = collision.parse_lag_sample(json.dumps(dict(
            available=True, ts_ms=1000, covered=True, total_lag=0,
            end=[0] * 8, committed=[0] * 8, lag=[0] * 8,
        )))
        after = collision.parse_lag_sample(json.dumps(dict(
            available=True, ts_ms=25000, covered=True, total_lag=0,
            end=[10, 10, 10, 10, 0, 0, 0, 0],
            committed=[10, 10, 10, 10, 0, 0, 0, 0],
            lag=[0] * 8,
        )))
        missed = [collision.parse_lag_sample(json.dumps(dict(
            available=False, ts_ms=2000, covered=False, total_lag=-1, end=[], committed=[], lag=[],
        )))]
        empty_summary = collision.summarize_lag(missed, [0, 1, 2, 3], before, after, seconds=20)
        self.assertFalse(empty_summary['covered_all'])
        self.assertFalse(empty_summary['complete'])
        self.assertEqual(empty_summary['unavailable_samples'], 1)
        self.assertEqual(empty_summary['missed_samples'], 1)
        self.assertIsNone(empty_summary['busiest_partition'])
        self.assertIsNone(empty_summary['busiest_partition_start_lag'])
        self.assertIsNone(empty_summary['busiest_partition_peak_lag'])
        self.assertIsNone(empty_summary['busiest_partition_end_lag'])
        self.assertIsNone(empty_summary['busiest_partition_growth'])
        self.assertIsNone(empty_summary['busiest_partition_growth_per_s'])
        self.assertIsNone(empty_summary['total_lag_peak'])
        self.assertIsNone(empty_summary['window_commit_ratio'])
        self.assertIsNone(empty_summary['sample_span_s'])
        self.assertTrue(all(v is None for v in empty_summary['peak_lag_by_partition'].values()))
        single = [collision.parse_lag_sample(json.dumps(dict(
            available=True, ts_ms=2000, covered=True, total_lag=2,
            end=[2, 0, 0, 0, 0, 0, 0, 0], committed=[0] * 8, lag=[2, 0, 0, 0, 0, 0, 0, 0],
        )))]
        one_summary = collision.summarize_lag(single, [0, 1, 2, 3], before, after, seconds=20)
        self.assertFalse(one_summary['complete'])
        self.assertIsNone(one_summary['busiest_partition_growth'])
        self.assertIsNone(one_summary['busiest_partition_growth_per_s'])
        self.assertIsNone(one_summary['window_commit_ratio'])

    def test_arm_stop_reasons_and_boundary_gate_tier_40(self):
        def stage_for(rate, arm, clean, skew=5.0, cpu=60.0):
            rows = [make_row(1, 560000000, rate, 20, eligible=clean, reasons=[] if clean else ['persistent_net_backlog']),
                    make_row(2, 560100000, rate, 20, eligible=True)]
            geom = dict(arm=arm, bases=[0, 0] if arm == 'overlap' else [0, 4],
                        base_distance=0 if arm == 'overlap' else 4,
                        expected_partitions=[0, 1, 2, 3] if arm == 'overlap' else list(range(8)),
                        overlap_partitions=[0, 1, 2, 3] if arm == 'overlap' else [],
                        expected_partition_count=4 if arm == 'overlap' else 8)
            stage = dict(
                kind='probe', arm=arm, rate=rate, seconds=20, geometry=geom,
                sync=dict(start_skew_ms=skew, overlap_ms=19995.0, span_ms=20000.0, overlap_ratio=0.99975),
                rows=rows,
                partition_summary=dict(expected_partitions=geom['expected_partitions'],
                                       union_observed_partitions=geom['expected_partitions'],
                                       actual_partition_count=geom['expected_partition_count'],
                                       combined_counts_by_partition={str(p): 50 for p in range(8)}),
                lag=dict(sample_count=20, valid_samples=20, missed_samples=0, covered_all=True, complete=True,
                         monotonic_offsets=True, window_commit_ratio=0.95,
                         total_lag_start=1, total_lag_end=2,
                         total_lag_peak=12 if arm == 'overlap' else 4,
                         busiest_partition=0, busiest_partition_start_lag=1,
                         busiest_partition_peak_lag=8 if arm == 'overlap' else 2,
                         busiest_partition_end_lag=2 if arm == 'overlap' else 1,
                         busiest_partition_growth=3.0 if arm == 'overlap' else 0.5,
                         busiest_partition_growth_per_s=0.15 if arm == 'overlap' else 0.025,
                         produced_by_partition={str(p): 50 for p in range(8)},
                         committed_by_partition={str(p): 50 for p in range(8)}),
                totals=dict(planned=2 * rate * 20, launched=2 * rate * 20, orders_created=2 * rate * 20,
                            completed=2 * rate * 20, verified_payments=2 * rate * 20,
                            combined_paid_tps=float(2 * rate), combined_http_qps=float(6 * rate),
                            max_visible_p99_ms=40.0, max_pay_p99_ms=24.0),
                rejections=dict(client_failures_by_activity={}, client_failure_total=0, seckill_backlog_rejected=0),
                service_cores=dict(order=0.6, seckill=0.5, total=1.1),
                cpu_busy_pct=dict(cpu0=cpu, cpu1=cpu, cpu2=cpu),
                service_cpu_busy_pct=cpu,
            )
            stage['stop_reasons'] = collision.arm_stop_reasons(stage, '0,1,2')
            stage['clean'] = not stage['stop_reasons']
            return stage

        stages = [
            stage_for(10, 'overlap', True),
            stage_for(10, 'complementary', True),
            stage_for(20, 'complementary', True),
            stage_for(20, 'overlap', False),
        ]
        comparison = collision.build_comparison(stages)
        self.assertEqual([t['order'] for t in comparison], [['overlap', 'complementary'], ['complementary', 'overlap']])
        self.assertTrue(comparison[0]['both_clean'])
        self.assertFalse(comparison[1]['both_clean'])
        self.assertEqual(comparison[0]['complementary_minus_overlap']['actual_partition_count'], 4)
        self.assertEqual(comparison[0]['complementary_minus_overlap']['busiest_partition_peak_lag'], -6)
        boundary = collision.build_boundary(comparison)
        self.assertEqual(boundary['highest_paired_clean_rate'], 10)
        self.assertFalse(boundary['tier_40_reached'])
        self.assertEqual(boundary['skipped_rates'], [40])
        self.assertEqual(boundary['arms']['overlap']['highest_clean_rate'], 10)
        self.assertEqual(boundary['arms']['overlap']['first_overloaded_rate'], 20)
        self.assertEqual(boundary['arms']['complementary']['highest_clean_rate'], 20)
        self.assertIsNone(boundary['arms']['complementary']['first_overloaded_rate'])
        skewed = stage_for(10, 'overlap', True, skew=300.0)
        self.assertIn('start_skew_exceeded', skewed['stop_reasons'])
        saturated = stage_for(10, 'overlap', True, cpu=96.0)
        self.assertIn('cpu_saturated', saturated['stop_reasons'])
        missing_cpu = stage_for(10, 'overlap', True, cpu=60.0)
        missing_cpu['cpu_busy_pct'] = {}
        self.assertIn('cpu_measurement_missing', collision.arm_stop_reasons(missing_cpu, '0,1,2'))
        incomplete_lag = stage_for(10, 'overlap', True)
        incomplete_lag['lag']['complete'] = False
        self.assertIn('lag_observation_incomplete', collision.arm_stop_reasons(incomplete_lag, '0,1,2'))

    def test_require_mode_and_collision_env_enforce_direct_isolated_contract(self):
        env = dict(
            SUITE='component-activity-collision',
            GITHUB_EVENT_NAME='workflow_dispatch',
            CHECKOUT_SECOND_STACK='false',
            MODE='component-orders',
        )
        with patch.dict(collision.os.environ, env, clear=False), patch.object(collision.lab, 'check_host'), \
                patch.object(collision.lab, 'SECOND_STACK', False):
            self.assertEqual(collision.require_mode(), collision.SUITE)
        with patch.dict(collision.os.environ, env | dict(SUITE=collision.REVERSE_SUITE), clear=False), \
                patch.object(collision.lab, 'check_host'), patch.object(collision.lab, 'SECOND_STACK', False):
            self.assertEqual(collision.require_mode(), collision.REVERSE_SUITE)
        with patch.dict(collision.os.environ, env | dict(MODE='smoke'), clear=False), \
                patch.object(collision.lab, 'check_host'), patch.object(collision.lab, 'SECOND_STACK', False):
            with self.assertRaises(RuntimeError):
                collision.require_mode()
        with patch.dict(collision.os.environ, env | dict(SUITE='component-plain'), clear=False), \
                patch.object(collision.lab, 'check_host'), patch.object(collision.lab, 'SECOND_STACK', False):
            with self.assertRaises(RuntimeError):
                collision.require_mode()

        runner = object.__new__(collision.CollisionRunner)
        runner.suite = collision.SUITE
        runner.jwt = 'secret-value'
        runner.data = dict(
            workload='component-activity-collision',
            first_coupon_read_ms=800,
            await_delivery=False,
            await_posting=True,
            creation_pair=False,
            delivery_pair=False,
            posting_pair=False,
            page_reads=False,
            focused_quote=False,
            guarded_capture_percent=100,
        )
        with patch.object(collision.lab, 'SECOND_STACK', False):
            node_env = runner.collision_env()
        self.assertEqual(node_env['MODE'], 'component-orders')
        self.assertEqual(node_env['SUITE'], 'component-activity-collision')
        self.assertEqual(node_env['CHECKOUT_ROUTE'], 'direct')
        self.assertEqual(node_env['CHECKOUT_SECOND_STACK'], 'false')
        self.assertEqual(node_env['CHECKOUT_SCALE'], 'true')
        self.assertEqual(node_env['RUNNER_OS'], 'Linux')
        self.assertEqual(node_env['RUNNER_ENVIRONMENT'], 'github-hosted')
        self.assertEqual(node_env['GITHUB_EVENT_NAME'], 'workflow_dispatch')
        self.assertEqual(node_env['GITHUB_ACTIONS'], 'true')
        self.assertEqual(node_env['JWT_SECRET'], 'secret-value')
        runner.suite = collision.REVERSE_SUITE
        with patch.object(collision.lab, 'SECOND_STACK', False):
            rev_env = runner.collision_env()
        self.assertEqual(rev_env['SUITE'], collision.REVERSE_SUITE)
        self.assertEqual(rev_env['MODE'], 'component-orders')

    def test_partial_overload_reconciliation_checks_subset_receipts_and_expiry(self):
        runner = object.__new__(collision.CollisionRunner)
        runner.partial_activities = {'77'}
        runner.receipts = {'77': [[560000000, '9001', 0, '10', '1:1:1'],
                                  [560000001, '9002', 1, '11', '1:2:1']]}
        runner.bounds = {}
        row = dict(activity='77', first=560000000, planned=4, launched=3, completed=1)
        facts = '\n'.join([
            '560000000\t9001\t0\t10\t1:1:1\t1',
            '560000001\t9002\t1\t11\t1:2:1\t0',
        ])
        runner.sql = MagicMock(side_effect=[facts, '4 2 2 2 0 1 1 0'])
        self.assertTrue(runner.verify_row(row))
        self.assertEqual(row['actual_orders'], 2)
        self.assertEqual(row['verified_payments'], 1)
        self.assertEqual(row['unreconciled_failures'], 1)
        released_facts = '\n'.join([
            '560000000\t9001\t0\t10\t1:1:1\t1',
            '560000001\t9002\t1\t11\t1:2:1\t2',
        ])
        runner.sql = MagicMock(side_effect=[released_facts, '4 1 2 2 0 1 1 0'])
        self.assertTrue(runner.verify_row(row, released=True))
        runner.sql = MagicMock(return_value='2 1 4 3 4 1')
        self.assertTrue(runner.closing_row(row, released=True))

    def test_build_tier_pool_caps_at_36_drafts_and_tracks_unselected(self):
        runner = object.__new__(collision.CollisionRunner)
        runner.next_first = collision.FIRST_START
        runner.unselected_drafts = []
        runner.data = dict(pools=[])
        runner.save = MagicMock()
        batches = [
            [make_draft(1000 + i, collision.FIRST_START + i * collision.FIRST_STRIDE, i % 4) for i in range(12)],
            [make_draft(2000 + i, collision.FIRST_START + (12 + i) * collision.FIRST_STRIDE, 4 + (i % 4)) for i in range(6)],
        ]
        runner.create_draft_batch = MagicMock(side_effect=batches)
        selected = runner.build_tier_pool(10, 20)
        self.assertEqual(runner.create_draft_batch.call_count, 2)
        self.assertEqual(len(runner.unselected_drafts), 14)
        self.assertEqual(runner.data['pools'][0]['created'], 18)
        self.assertEqual(runner.data['pools'][0]['selected'], 4)
        self.assertEqual(collision.pair_geometry('overlap', selected['overlap'])['expected_partition_count'], 4)
        self.assertEqual(collision.pair_geometry('complementary', selected['complementary'])['expected_partition_count'], 8)

    def test_select_six_pair_geometry_validation_and_budget_bounds(self):
        total_budget = (2 + 2 + 3 * collision.MAX_DRAFTS_PER_TIER
                        + len(collision.SIX_ROUNDS) * collision.MAX_DRAFTS_PER_SIX_ROUND)
        max_slots = (collision.FIRST_END - collision.FIRST_START) // collision.FIRST_STRIDE
        self.assertLessEqual(total_budget, max_slots)

        pool = []
        idx = 0
        for base, count in ((0, 5), (4, 1), (1, 3), (5, 3)):
            for _ in range(count):
                pool.append(make_draft(5000 + idx, collision.FIRST_START + idx * collision.FIRST_STRIDE, base))
                idx += 1
        selected = collision.select_six_pair(pool)
        self.assertIsNotNone(selected)
        skewed_geom = collision.six_geometry('skewed_5_1', selected['skewed_5_1'])
        balanced_geom = collision.six_geometry('balanced_3_3', selected['balanced_3_3'])
        self.assertEqual(skewed_geom['base_distance'], 4)
        self.assertEqual(skewed_geom['max_partition_multiplicity'], 5)
        self.assertEqual(skewed_geom['min_partition_multiplicity'], 1)
        self.assertEqual(skewed_geom['expected_partitions'], list(range(8)))
        self.assertEqual(balanced_geom['base_distance'], 4)
        self.assertEqual(balanced_geom['max_partition_multiplicity'], 3)
        self.assertEqual(balanced_geom['min_partition_multiplicity'], 3)
        all_ids = [d['activity'] for arm in collision.SIX_ARMS for d in selected[arm]]
        all_firsts = [d['first'] for arm in collision.SIX_ARMS for d in selected[arm]]
        self.assertEqual(len(all_ids), 12)
        self.assertEqual(len(set(all_ids)), 12)
        self.assertEqual(len(set(all_firsts)), 12)

        with self.assertRaises(RuntimeError):
            collision.six_geometry('skewed_5_1', selected['skewed_5_1'][:5] + [selected['skewed_5_1'][0]])
        bad_pair = [make_draft(6000 + i, collision.FIRST_START + i * collision.FIRST_STRIDE, 0 if i < 5 else 2)
                    for i in range(6)]
        with self.assertRaises(RuntimeError):
            collision.six_geometry('skewed_5_1', bad_pair)
        bad_ratio = [make_draft(6100 + i, collision.FIRST_START + i * collision.FIRST_STRIDE, 0 if i < 4 else 4)
                     for i in range(6)]
        with self.assertRaises(RuntimeError):
            collision.six_geometry('balanced_3_3', bad_ratio)

    def test_validate_run_payload_supports_six_activities_at_10x20_only(self):
        drafts = [make_draft(7000 + i, collision.FIRST_START + i * collision.FIRST_STRIDE, 0 if i < 3 else 4)
                  for i in range(6)]
        rows = [make_row(7000 + i, drafts[i]['first'], 10, 20, clock=(1000 + i * 2, 21000 + i * 2))
                for i in range(6)]
        sync = collision.validate_run_payload(dict(rows=rows, start_skew_ms=10.0), drafts, 10, 20)
        self.assertEqual(sync['start_skew_ms'], 10.0)
        self.assertGreater(sync['overlap_ratio'], 0.99)
        with self.assertRaisesRegex(RuntimeError, 'Six-activity'):
            collision.validate_run_payload(dict(rows=rows, start_skew_ms=10.0), drafts, 20, 20)
        dup_drafts = drafts[:5] + [drafts[0]]
        with self.assertRaisesRegex(RuntimeError, 'Duplicate'):
            collision.validate_run_payload(dict(rows=rows, start_skew_ms=10.0), dup_drafts, 10, 20)

    def test_reverse_schedule_order_gates_escalation_and_summarizes_six_rounds(self):
        runner = object.__new__(collision.CollisionRunner)
        runner.suite = collision.REVERSE_SUITE
        runner.reverse = True
        runner.data = dict(pair_stages=[], six_stages=[], pools=[])
        runner.build_tier_pool = MagicMock(side_effect=lambda rate, seconds: dict(
            overlap=[make_draft(rate * 100 + 1, 560000000, 0), make_draft(rate * 100 + 2, 560100000, 0)],
            complementary=[make_draft(rate * 100 + 3, 560200000, 0), make_draft(rate * 100 + 4, 560300000, 4)],
        ))
        runner.build_six_pool = MagicMock(side_effect=lambda r: dict(
            skewed_5_1=[make_draft(r * 1000 + i, 561000000 + i * 100000, 0 if i < 5 else 4) for i in range(6)],
            balanced_3_3=[make_draft(r * 1000 + 10 + i, 562000000 + i * 100000, 1 if i < 3 else 5) for i in range(6)],
        ))
        calls = []

        def fake_run(kind, arm, drafts, rate, seconds, round_no=None):
            calls.append((kind, arm, len(drafts), rate, seconds, round_no))
            clean = not (kind == 'six_probe' and arm == 'skewed_5_1')
            return dict(kind=kind, arm=arm, rate=rate, seconds=seconds, round=round_no,
                        clean=clean, stop_reasons=[] if clean else ['cpu_saturated'])

        runner.run_pair = MagicMock(side_effect=fake_run)
        runner.run_reverse_schedule(collision.REVERSE_DUAL_TIERS)
        self.assertEqual(calls, [
            ('probe', 'complementary', 2, 10, 20, None),
            ('probe', 'overlap', 2, 10, 20, None),
            ('probe', 'overlap', 2, 20, 20, None),
            ('probe', 'complementary', 2, 20, 20, None),
            ('six_probe', 'skewed_5_1', 6, 10, 20, 1),
            ('six_probe', 'balanced_3_3', 6, 10, 20, 1),
            ('six_probe', 'balanced_3_3', 6, 10, 20, 2),
            ('six_probe', 'skewed_5_1', 6, 10, 20, 2),
        ])
        self.assertEqual(runner.data['stop_tier'], 'six-10-r2')

        def make_six_stage(round_no, arm, clean=True):
            drafts = [make_draft(8000 + round_no * 100 + i, 570000000 + i * 100000,
                                 (0 if i < 5 else 4) if arm == 'skewed_5_1' else (0 if i < 3 else 4))
                      for i in range(6)]
            rows = [make_row(d['activity'], d['first'], 10, 20) for d in drafts]
            geom = collision.six_geometry(arm, drafts)
            stage = dict(
                kind='six_probe', arm=arm, rate=10, seconds=20, round=round_no, geometry=geom,
                sync=dict(start_skew_ms=8.0, overlap_ms=19992.0, span_ms=20000.0, overlap_ratio=0.9996),
                rows=rows,
                partition_summary=dict(expected_partitions=list(range(8)),
                                       union_observed_partitions=list(range(8)),
                                       actual_partition_count=8,
                                       combined_counts_by_partition={str(p): 150 for p in range(8)}),
                lag=dict(sample_count=20, valid_samples=20, missed_samples=0, covered_all=True, complete=True,
                         monotonic_offsets=True, window_commit_ratio=0.92,
                         total_lag_start=2, total_lag_end=4,
                         total_lag_peak=30 if arm == 'skewed_5_1' else 12,
                         busiest_partition=0, busiest_partition_start_lag=1,
                         busiest_partition_peak_lag=20 if arm == 'skewed_5_1' else 5,
                         busiest_partition_end_lag=4 if arm == 'skewed_5_1' else 1,
                         busiest_partition_growth=8.0 if arm == 'skewed_5_1' else 1.0,
                         busiest_partition_growth_per_s=0.4 if arm == 'skewed_5_1' else 0.05,
                         produced_by_partition={str(p): 150 for p in range(8)},
                         committed_by_partition={str(p): 150 for p in range(8)}),
                totals=dict(planned=1200, launched=1200, orders_created=1200, completed=1200,
                            verified_payments=1200, combined_paid_tps=60.0, combined_http_qps=180.0,
                            max_visible_p99_ms=45.0, max_pay_p99_ms=28.0),
                rejections=dict(client_failures_by_activity={}, client_failure_total=0, seckill_backlog_rejected=0),
                service_cores=dict(order=0.9, seckill=0.8, total=1.7),
                cpu_busy_pct=dict(cpu0=70.0, cpu1=70.0, cpu2=70.0),
                service_cpu_busy_pct=70.0,
            )
            if not clean:
                stage['cpu_busy_pct'] = dict(cpu0=96.0, cpu1=96.0, cpu2=96.0)
            stage['stop_reasons'] = collision.arm_stop_reasons(stage, '0,1,2')
            stage['clean'] = not stage['stop_reasons']
            return stage

        six_stages = [
            make_six_stage(1, 'skewed_5_1', True),
            make_six_stage(1, 'balanced_3_3', True),
            make_six_stage(2, 'balanced_3_3', True),
            make_six_stage(2, 'skewed_5_1', False),
        ]
        six_comp = collision.build_six_comparison(six_stages)
        self.assertEqual([r['order'] for r in six_comp],
                         [['skewed_5_1', 'balanced_3_3'], ['balanced_3_3', 'skewed_5_1']])
        self.assertEqual(six_comp[0]['balanced_minus_skewed']['busiest_partition_peak_lag'], -15)
        self.assertTrue(six_comp[0]['both_clean'])
        self.assertFalse(six_comp[1]['both_clean'])
        six_bound = collision.build_six_boundary(six_comp)
        self.assertFalse(six_bound['all_rounds_clean'])
        self.assertEqual(six_bound['arms']['skewed_5_1']['overloaded_rounds'], [2])
        self.assertEqual(six_bound['arms']['balanced_3_3']['clean_rounds'], [1, 2])
        bad_stage = make_six_stage(1, 'skewed_5_1', True)
        bad_stage['rows'][5] = bad_stage['rows'][0]
        self.assertIn('invalid_geometry_or_duplicate_activity',
                      collision.arm_stop_reasons(bad_stage, '0,1,2'))


if __name__ == '__main__':
    unittest.main()
