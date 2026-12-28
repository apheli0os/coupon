import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from scripts import check_project_content as policy


class ProjectContentTest(unittest.TestCase):
    def test_names_and_normalized_text(self):
        for file in ['study/resume.pdf', 'draft.private.md', 'my/CV.docx', 'docs/Interview.md', 'local-notes/a.png']:
            self.assertIsNotNone(policy.reason(file, b'\x00'))
        text = '面' + '试' + '准备'
        for encoding in ['utf-8', 'utf-16', 'gb18030']:
            self.assertIsNotNone(policy.reason('guide.md', text.encode(encoding)))
        self.assertIsNotNone(policy.reason('guide.md', ('面\u200b' + '经').encode()))
        self.assertIsNotNone(policy.reason('guide.md', ('Interview' + ' PREP').encode()))
        self.assertIsNotNone(policy.reason('result.json', ('C:' + r'\Users\developer\report').encode()))

    def test_engineering_examples_stay_available(self):
        for path in ['db/migration/V7__resume_legacy_admission_cutover.sql', 'docs/故障恢复.md', 'README.md']:
            self.assertIsNone(policy.reason(path, '消息待投递记录和分片重放'.encode()))

    def test_history_reuses_only_byte_identical_files_at_the_same_path_in_one_check(self):
        scan = policy.HistoryScan()
        good = b'normal'
        bad = ('面' + '试').encode()
        self.assertEqual(len(good), len(bad))
        with patch.object(policy, 'reason', wraps=policy.reason) as evaluate:
            self.assertIsNone(scan.inspect('notes.md', good))
            self.assertIsNone(scan.inspect('notes.md', bytes(bytearray(good))))
            self.assertEqual(1, evaluate.call_count)
            self.assertEqual('personal filename', scan.inspect('notes.private.md', good))
            self.assertEqual('personal content', scan.inspect('notes.md', bad))
            self.assertEqual('personal content', scan.inspect('notes.md', bad))
            self.assertEqual(3, evaluate.call_count)
            self.assertIsNone(scan.inspect('notes.md', good))
            self.assertIsNone(policy.HistoryScan().inspect('notes.md', good))
            self.assertEqual(5, evaluate.call_count)

    def test_history_limits_control_memory_without_changing_the_decision(self):
        scan = policy.HistoryScan(byte_limit=4, file_limit=1)
        for name, data in [('a', b'four'), ('b', b''), ('a', b'the entire file'),
                           ('b', b'ok'), ('b', ('面' + '试').encode()), ('b', b'')]:
            self.assertEqual(policy.reason(name, data), scan.inspect(name, data))
            self.assertLessEqual(len(scan.results), 1)
            self.assertEqual(scan.used, sum(len(row[0]) for row in scan.results.values()))
            self.assertLessEqual(scan.used, 4)

    def test_workspace_index_and_history_cannot_hide_an_earlier_blob(self):
        with tempfile.TemporaryDirectory() as local:
            root = Path(local)
            env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}

            def git(*args):
                return subprocess.check_output(['git', *args], cwd=root, env=env).strip()

            def run(*args, message=b''):
                return subprocess.run([sys.executable, '-B', policy.__file__, *args], cwd=root, env=env,
                                      capture_output=True, input=message, timeout=15)

            git('init', '--quiet', '-b', 'review')
            git('config', 'user.email', 'test@example.invalid')
            git('config', 'user.name', 'Content Test')
            note = root / 'guide.md'
            note.write_text('Operational instructions', 'utf-8')
            git('add', '.')
            git('commit', '-qm', 'baseline')
            git('update-ref', 'refs/remotes/origin/main', 'HEAD')
            self.assertEqual(0, run('--commit').returncode)
            self.assertEqual(0, run('--outgoing').returncode)
            sample = '简' + '历' + '-token-not-for-logs'
            note.write_text(sample, 'utf-8')
            self.assertEqual(1, run().returncode)
            self.assertEqual(1, run('--metadata', message=sample.encode()).returncode)
            git('add', '.')
            note.write_text('Operational instructions', 'utf-8')
            self.assertEqual(0, run().returncode)
            self.assertEqual(1, run('--staged').returncode)
            git('commit', '-qm', 'first')
            git('add', '.')
            git('commit', '-qm', 'second')
            self.assertEqual(0, run('--commit').returncode)
            result = run('--outgoing')
            self.assertEqual(1, result.returncode)
            self.assertNotIn(b'token-not-for-logs', result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main()
