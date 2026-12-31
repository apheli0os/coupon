import contextlib
import io
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import verify_changed as vc


class ChangeVerificationTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.main = 'mall-gateway/src/main/java/com/mall/Admission.java'
        self.test = 'mall-gateway/src/test/java/com/mall/AdmissionTest.java'
        self.files = {
            self.main: 'class Admission {}',
            self.test: 'class AdmissionTest { Admission admission; }',
            self.test.replace('AdmissionTest', 'UnrelatedTest'): 'class UnrelatedTest {}',
            self.test.replace('AdmissionTest', 'LiveTest'): '@EnabledIfEnvironmentVariable(named = "LIVE_DB", matches = "1") class LiveTest { Admission a; }',
            self.test.replace('AdmissionTest', 'DatabaseTest'): '@Testcontainers class DatabaseTest { Admission a; }',
            self.test.replace('AdmissionTest', 'AdmissionIT'): 'class AdmissionIT {}',
            'scripts/check.py': '',
            'scripts/test_check.py': '',
            'sql/migration-v14-test.py': '',
            'perf/chain/work.test.cjs': '',
            'web/tests/cart.mjs': '',
        }
        for name, content in self.files.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding='utf8')

    def checks(self, *changes):
        return list(vc.plan(self.root, changes, sorted(self.files)))

    def test_module_selection_keeps_architecture_rules_even_without_a_symbol_reference(self):
        relative = 'mall-gateway/src/test/java/com/mall/architecture/ArchitectureRulesTest.java'
        path = self.root / relative
        path.parent.mkdir(parents=True)
        self.files[relative] = 'class ArchitectureRulesTest {}'
        path.write_text(self.files[relative], encoding='utf8')
        check = self.checks(self.main)[0]
        self.assertIn(('mall-gateway', 'com.mall.architecture.ArchitectureRulesTest'), check.reports)
        self.assertEqual([], self.checks('docs/note.md'))

    def test_cloud_observation_changes_select_the_offline_driver_suite_once(self):
        expected = ('python', '-B', '-m', 'unittest', 'discover', '-s', 'perf/chain', '-p', 'test_cloud*.py')
        for changes in [('perf/chain/cloud_issuer_threads.py', 'perf/chain/test_cloud_issuer_threads.py'),
                        ('perf/chain/check_issuer_pair.py',), ('perf/chain/cloud_profile.py',)]:
            self.assertEqual([expected], [check.command for check in self.checks(*changes)])
        self.assertEqual([], self.checks('perf/chain/cloud_issuer_threads.md'))

    def test_selects_affected_tests_and_skips_containers_and_local_coverage(self):
        checks = self.checks(self.main)
        self.assertEqual(1, len(checks))
        self.assertIn('-Dtest=com.mall.AdmissionTest', checks[0].command)
        self.assertIn('-Djacoco.skip=true', checks[0].command)
        self.assertIn('-o', checks[0].command)
        self.assertEqual('compile', self.checks('mall-order-service/src/test/java/OnlyIT.java')[0].name)
        self.assertEqual([], self.checks('docs/text.md'))

    def test_opt_in_external_service_flags_are_distinct_from_the_calling_environment(self):
        with patch.dict(os.environ, {'LIVE_DB': '1'}), patch.object(vc, 'executable', return_value='mvn'), \
                patch.object(vc.subprocess, 'run') as child:
            vc.invoke(self.root, ('mvn', 'test'))
            self.assertNotIn('LIVE_DB', child.call_args.kwargs['env'])
            self.assertEqual('1', os.environ['LIVE_DB'])

    def test_hosted_runner_can_resolve_dependencies_without_changing_test_selection(self):
        command = ('mvn', '-B', '-o', 'test', '-Dtest=CouponTest')
        hosted = dict(GITHUB_ACTIONS='true', RUNNER_ENVIRONMENT='github-hosted', RUNNER_OS='Linux')
        with patch.dict(os.environ, hosted), patch.object(vc, 'executable', side_effect=lambda tool: tool), \
                patch.object(vc.subprocess, 'run') as child:
            vc.invoke(self.root, command)
            self.assertEqual(['python', '-B', 'scripts/ci_maven.py', '-B', 'test', '-Dtest=CouponTest'], child.call_args.args[0])
            for key in hosted:
                with patch.dict(os.environ, {key: 'other'}):
                    vc.invoke(self.root, command)
                    self.assertEqual(list(command), child.call_args.args[0])

    def test_shared_changes_and_untracked_files_are_covered(self):
        check = self.checks('mall-common/src/main/java/Admission.java')[0]
        self.assertEqual(','.join(sorted(vc.MODULES)), check.command[check.command.index('-pl') + 1])
        self.assertEqual({'web-types', 'web', 'python', 'migration', 'benchmark'},
                         {c.name for c in self.checks('web/tests/cart.mjs', 'scripts/check.py',
                                                      'sql/migration-v14.sql', 'perf/chain/work.cjs')})

    def test_archunit_short_name_is_bound_to_the_exact_surefire_suite(self):
        name = 'com.mall.coupon.architecture.ArchitectureRulesTest'
        path = self.root / ('TEST-' + name + '.xml')
        before = {(path, name): None}
        case = '<testcase classname="ArchitectureRulesTest" name="controllersMustNotDependOnMappers"/>'
        path.write_text(f'<testsuite name="{name}">{case}</testsuite>')
        vc.check_reports(before)
        for other in ('', 'com.mall.common.architecture.ArchitectureRulesTest'):
            path.write_text(f'<testsuite name="{other}">{case}</testsuite>')
            with self.assertRaises(ValueError):
                vc.check_reports(before)
        failed = '<testcase classname="ArchitectureRulesTest"><failure/></testcase>'
        path.write_text(f'<testsuite name="{name}">{case}{failed}</testsuite>')
        with self.assertRaises(ValueError):
            vc.check_reports(before)

    def test_no_empty_stale_skipped_or_failed_test_evidence(self):
        report = self.root / 'report.xml'
        before = {(report, 'T'): None}
        with self.assertRaises(ValueError):
            vc.check_reports(before)
        for body in ['<skipped/>', '<error/>', '<failure/>']:
            report.write_text(f'<testsuite><testcase classname="T">{body}</testcase></testsuite>')
            with self.assertRaises(ValueError):
                vc.check_reports(before)
        report.write_text('<testsuite><testcase classname="T"/></testsuite>')
        vc.check_reports(before)
        with self.assertRaises(ValueError):
            vc.check_reports({(report, 'T'): vc.stamp(report)})

    def test_repeat_reuses_only_successful_checks_and_mandatory_checks_always_run(self):
        with patch.object(vc, 'git', return_value=b'head'), patch.object(vc, 'changed_paths', return_value={'scripts/check.py': 'M'}), \
                patch.object(vc, 'source_files', return_value=sorted(self.files)), patch.object(vc, 'invoke') as run, \
                patch.dict(os.environ, {'MAVEN_ARGS': '', 'JAVA_TOOL_OPTIONS': ''}), contextlib.redirect_stdout(io.StringIO()):
            vc.verify(self.root)
            self.assertEqual(4, run.call_count)
            vc.verify(self.root)
            self.assertEqual(7, run.call_count)
            (self.root / self.main).write_text('class Admission { int changed; }')
            vc.verify(self.root)
            self.assertEqual(11, run.call_count)
            vc.verify(self.root, fresh=True)
            self.assertEqual(15, run.call_count)
            run.side_effect = [None, None, None, subprocess.CalledProcessError(1, 'test')]
            with self.assertRaises(subprocess.CalledProcessError):
                vc.verify(self.root, fresh=True)
            run.side_effect = None
            vc.verify(self.root)
            self.assertEqual(23, run.call_count)
            with patch.dict(os.environ, {'MAVEN_ARGS': '-DskipTests'}):
                with self.assertRaises(ValueError):
                    vc.verify(self.root)

    def test_dynamic_scratch_does_not_invalidate_cache_but_other_options_do(self):
        def fingerprint(token, heap):
            root = 'R:/coupon-verify-' + token
            with patch.dict(os.environ, {'MALL_VERIFY_BUILD_ROOT': root,
                                         'MAVEN_ARGS': '-o -Dmall.build.root=' + root,
                                         'JAVA_TOOL_OPTIONS': heap + ' -Djava.io.tmpdir=' + root}):
                return vc.environment_fingerprint()
        self.assertEqual(fingerprint('abc12345', '-Xmx1g'), fingerprint('123_abcd', '-Xmx1g'))
        self.assertNotEqual(fingerprint('abc12345', '-Xmx1g'), fingerprint('123_abcd', '-Xmx2g'))
        self.assertNotEqual(fingerprint('other-folder', '-Xmx1g'), fingerprint('other-place', '-Xmx1g'))

    def test_receipt_retention_only_touches_generated_result_files(self):
        folder = self.root / 'target/change-verification'
        folder.mkdir(parents=True)
        unrelated = folder / 'keep.ok'
        unrelated.write_text('unrelated')
        for index in range(35):
            check = vc.Check('java', ('mvn', str(index)))
            vc.remember(vc.cache_path(self.root, check), 'a' * 64)
        self.assertEqual(32, len(list(folder.glob('java-*.ok'))))
        self.assertEqual('unrelated', unrelated.read_text())

    def test_input_drift_prevents_caching(self):
        def changing(_, cmd):
            if 'scripts.test_check' in cmd:
                (self.root / self.main).write_text('changed')
        with patch.object(vc, 'git', return_value=b'head'), patch.object(vc, 'changed_paths', return_value={'scripts/check.py': 'M'}), \
                patch.object(vc, 'source_files', return_value=sorted(self.files)), patch.object(vc, 'invoke', side_effect=changing), \
                contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, 'Inputs changed'):
            vc.verify(self.root)
        self.assertFalse((self.root / 'target').exists())

    def test_required_cloud_checks_and_shipping_contract(self):
        workflow = (vc.ROOT / '.github/workflows/ci.yml').read_text(encoding='utf8')
        ship = (vc.ROOT / 'scripts/ai-ship.ps1').read_text(encoding='utf8')
        for name in ('unit-and-static', 'integration-test', 'formal-tla', 'frontend-build', 'secret-scan'):
            self.assertIn('  ' + name + ':', workflow)
            self.assertIn("'" + name + "'", ship)
        self.assertIn("'high-risk-gate'", ship)
        self.assertIn('full', (vc.ROOT / 'AGENTS.md').read_text(encoding='utf8').lower())
        for check in ['test checkstyle:check spotbugs:check', '-Dskip.ut=true verify', 'verify-tla.sh',
                      'scripts.test_verify_changed', 'environment.test.ps1', 'npm ci && npm run build',
                      '--min-coverage 75', 'ci-smoke.ps1', 'run-order-shard-drill.ps1']:
            self.assertIn(check, workflow)
        for check in ['scripts/verify_changed.py', 'scripts/check_project_content.py --staged', 'git write-tree']:
            self.assertLess(ship.index(check), ship.index('git commit -m'))
        self.assertLess(ship.index('scripts/check_project_content.py --outgoing'), ship.index('git push -u'))

    def test_ship_requests_owner_auto_merge_and_clears_old_requests(self):
        ship = (vc.ROOT / 'scripts/ai-ship.ps1').read_text(encoding='utf8')
        self.assertIn('[switch]$AutoMerge,', ship)
        self.assertIn('if ($AutoMerge -and $NoAutoMerge)', ship)
        self.assertIn("if (-not $requestMerge) { $create += '--draft' }", ship)
        self.assertLess(ship.index('--disable-auto'), ship.index('git push -u'))
        self.assertLess(ship.index('gh pr list'), ship.index('git commit -m'))
        manual = ship.index('if (-not $requestMerge) {', ship.index('gh @create'))
        self.assertLess(ship.index('return', manual), ship.index('gh pr ready'))
        self.assertIn('gh pr merge $prUrl --auto --squash --match-head-commit $head', ship)
        self.assertEqual(1, ship.count('--auto --squash'))
        self.assertIn('$requestMerge = -not $NoAutoMerge', ship)
        for check in ('$publisherId -ne [string]$settings.owner.id', '!$settings.allow_auto_merge',
                      '!$settings.allow_squash_merge', '$existing[0].headRefOid -cne $reviewedHead'):
            self.assertLess(ship.index(check), ship.index('git commit -m'))
        for check in ('$published.headRefOid -cne $head', '$published.author.login -cne $settings.owner.login',
                      '$published.isCrossRepository', "$published.baseRefName -cne 'main'"):
            self.assertLess(ship.index(check), ship.index('gh pr ready'))
        self.assertNotIn('--admin', ship)
        self.assertNotIn('--add-label', ship)
