import unittest
from pathlib import Path

from scripts.check_tla_suites import verify


class TlaSuitesTest(unittest.TestCase):
    def setUp(self):
        self.sha = '7' * 40
        self.files = ['SeckillAdmission.cfg', 'CouponIssueCommit.cfg', 'Other.cfg']
        self.reports = {'admission': ('success', self.sha, self.files[0]),
                        'remaining': ('success', self.sha, ','.join(self.files[1:]))}

    def test_all_models_and_both_statuses_must_match_the_checkout(self):
        self.assertEqual(3, verify(self.files, self.sha, self.reports))
        for status in ('failure', 'cancelled', 'skipped', ''):
            for suite in self.reports:
                invalid = dict(self.reports)
                invalid[suite] = (status, self.sha, invalid[suite][2])
                with self.assertRaises(ValueError):
                    verify(self.files, self.sha, invalid)
        with self.assertRaises(ValueError):
            verify(self.files, '8' * 40, self.reports)
        with self.assertRaises(ValueError):
            verify(self.files, self.sha, {'admission': self.reports['admission']})

    def test_dropped_duplicate_extra_and_new_configs_are_detected(self):
        for manifest in ('', 'Other.cfg', 'Other.cfg,Other.cfg', ','.join(self.files),
                         'Other.cfg,CouponIssueCommit.cfg,Unknown.cfg'):
            reports = dict(self.reports, remaining=('success', self.sha, manifest))
            with self.assertRaises(ValueError):
                verify(self.files, self.sha, reports)
        with self.assertRaises(ValueError):
            verify(self.files + ['NewModel.cfg'], self.sha, self.reports)

    def test_required_job_fails_closed_and_the_local_default_still_checks_every_model(self):
        root = Path(__file__).resolve().parent.parent
        ci = (root / '.github/workflows/ci.yml').read_text(encoding='utf8')
        self.assertIn('needs: [tla-admission, tla-remaining]', ci)
        self.assertIn('python3 -B scripts/check_tla_suites.py', ci)
        for suite in self.reports:
            self.assertEqual(1, ci.count('verify-tla.sh --ci-suite ' + suite + ' '))
        local = (root / 'scripts/verify-all.sh').read_text(encoding='utf8')
        self.assertIn('verify-tla.sh', local)
        self.assertNotIn('--ci-suite', local)
