import contextlib
import io
import unittest
from unittest.mock import MagicMock, Mock

from scripts.ci_maven import run


class MavenThrottleTest(unittest.TestCase):
    FAILURE = ("[ERROR] Could not transfer artifact group:plugin:pom:1 from/to central "
               "(https://repo.maven.apache.org/maven2): status code: 429, reason phrase: Too Many Requests (429)\n")

    def execute(self, lines, exit_code=1, next_code=0):
        pause = Mock()
        spawn = MagicMock()
        process = spawn.return_value.__enter__.return_value
        process.stdout = lines
        process.wait.side_effect = [exit_code, next_code]
        with contextlib.redirect_stdout(io.StringIO()):
            code = run(["-B", "verify"], spawn, pause)
        for call in spawn.call_args_list:
            self.assertEqual(call.args, (["mvn", "-B", "verify"],))
        return code, spawn.call_count, pause

    def test_single_retry_preserves_command_and_last_exit(self):
        for status in [0, 9]:
            code, calls, pause = self.execute([self.FAILURE], next_code=status)
            self.assertEqual((code, calls), (status, 2))
            pause.assert_called_once_with(45)

    def test_does_not_repeat_started_tests_user_traffic_or_other_failures(self):
        for lines in (["[INFO] Running service.Test", self.FAILURE], ["[INFO] Tests run: 3", self.FAILURE],
                      ["[ERROR] COMPILATION ERROR", self.FAILURE], ["HTTP 429"],
                      [self.FAILURE.replace("central (", "mirror (")], [self.FAILURE.replace("429", "401")]):
            code, calls, pause = self.execute(lines)
            self.assertEqual((code, calls), (1, 1))
            pause.assert_not_called()
        self.assertEqual(self.execute([self.FAILURE], exit_code=0)[:2], (0, 1))
