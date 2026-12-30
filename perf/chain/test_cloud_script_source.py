import unittest
from unittest.mock import patch

import cloud_script_source as scripts


def payload(enabled, loads, calls):
    lines = [f'mall_redis_issuer_pin_enabled {int(enabled)}']
    for script in scripts.SCRIPTS:
        for metric, count in [('loads', loads), ('calls', calls)]:
            lines.append(f'mall_redis_issuer_pinned_{metric}_total{{script="{script}"}} {count}')
    return '\n'.join(lines)


def window(calls, keys, grouped, holds, rows=1):
    return dict(kind='probe', rate=2000, qualified=True, failures={}, stop='',
                delta=dict(auth_calls=calls, auth_keys=keys, admission_count=1, admission_sum=rows,
                           lua_revocation_calls=grouped, lua_hold_calls=holds))


class ScriptSourceTest(unittest.TestCase):
    def test_metrics_are_bound_to_loaded_scripts_on_the_expected_arm(self):
        self.assertEqual(scripts.snapshot(payload(True, 1, 5), True),
                         dict(lua_revocation_loads=1, lua_hold_loads=1, lua_revocation_calls=5, lua_hold_calls=5))
        for data, enabled in [(payload(False, 0, 0), True), (payload(False, 1, 0), False),
                              (payload(True, 0, 1), True), (payload(True, 2, 3), True),
                              (payload(True, 1, 1.5), True), (payload(True, 1, -1), True),
                              (payload(True, 1, 1).replace('hold', 'other'), True)]:
            with self.subTest(data=data), self.assertRaises(RuntimeError):
                scripts.snapshot(data, enabled)

    def test_individual_lookups_are_not_counted_as_batch_scripts(self):
        for keys in (3, 17):
            scripts.verify_window(window(2, keys, 1, 1, 2), True)
        scripts.verify_window(window(1, 1, 0, 0), True)
        scripts.verify_window(window(1, 12, 0, 0, 12), False)
        for row in [window(2, 18, 1, 1), window(2, 3, 2, 1), window(2, 4, 0, 1),
                    window(1, 1, 0, 0, 3), window(1, 1, 0, True), window(1, 1, 0, -1)]:
            with self.subTest(row=row), self.assertRaises(RuntimeError):
                scripts.verify_window(row, True)
        with self.assertRaises(RuntimeError):
            scripts.verify_window(window(2, 3, 1, 0), False)

    def test_only_disjoint_stack_categories_contribute_to_the_total(self):
        self.assertEqual(scripts.profile({}), dict(java=None, allocated=None))
        data = dict(java_total=dict(all=24), java_lua=dict(remaining=11, modified_fill=3, modified=2,
                    resource_fill=1, execute_fill=7), allocated_total=dict(all=64), allocated_lua=dict(remaining=64))
        report = scripts.profile(dict(jfr=dict(coupon=data)))
        self.assertEqual(report['java'], dict(total=24, executor=13, modified=5, modified_fill=3, other_resource=1))
        self.assertEqual(report['allocated']['executor'], 0)
        for labels in (None, dict(execute=23), dict(unknown=24), dict(remaining=-1, execute=25), dict(modified=24.0)):
            with patch.dict(data, java_lua=labels), self.assertRaises(RuntimeError):
                scripts.profile(dict(jfr=dict(coupon=data)))

    def test_success_requires_actual_execution_outside_warmup(self):
        warm = window(2, 3, 1, 1, 2)
        warm.update(kind='warmup', rate=10)
        measured = window(1, 1, 0, 0)
        measured.update(jfr={'coupon': dict(java_total={'all': 3}, java_lua={'remaining': 3},
                                           allocated_total={'all': 4}, allocated_lua={'remaining': 4})})
        for row in warm, measured:
            row.update(script_access=scripts.verify_window(row, True), script_profile=scripts.profile(row))
        data = dict(pin_issuer_scripts=True, issuer_target=2000, passed=True, stages=[warm, measured],
                    pinned_script_loads={'hold': 1, 'revocation': 1})
        with self.assertRaisesRegex(RuntimeError, 'measured cohorts'):
            scripts.verify_run(data, True)
        with patch.dict(data, passed=False):
            scripts.verify_run(data, True)
            with patch.dict(data['pinned_script_loads'], hold=0), self.assertRaisesRegex(RuntimeError, 'successful load'):
                scripts.verify_run(data, True)
