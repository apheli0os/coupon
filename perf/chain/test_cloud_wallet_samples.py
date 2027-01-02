import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import cloud_wallet_clock as clock


class CloudWalletSamplesTest(unittest.TestCase):
    valid = "\n".join([
        "0\tjava_total\tall\t5",
        "0\tjava_area\ttomcat\t3",
        "0\tjava_area\tother\t2",
        "0\tjava_jdbc\tremaining\t5",
        "0\tjava_leaf\tjava.lang.String.length\t5",
        "0\tjava_caller\torg.apache.coyote.Request.read\t5",
        "0\tjava_application\tframework\t5",
    ])

    def test_java_samples_accepts_valid_and_empty(self):
        self.assertEqual(clock.java_samples(""), {})
        self.assertEqual(clock.java_samples(self.valid), {
            "java_total": {"all": 5},
            "java_area": {"tomcat": 3, "other": 2},
            "java_jdbc": {"remaining": 5},
            "java_leaf": {"java.lang.String.length": 5},
            "java_caller": {"org.apache.coyote.Request.read": 5},
            "java_application": {"framework": 5},
        })

    def test_java_samples_rejects_invalid_inputs(self):
        for invalid in (
                self.valid + "\n0\tjava_area\ttomcat\t1",
                self.valid.replace("tomcat", "bad/label"),
                self.valid.replace("tomcat\t3", "tomcat\t-1"),
                self.valid.replace("tomcat\t3", "tomcat\t0"),
                self.valid.replace("0\tjava_total", "1\tjava_total"),
                self.valid.replace("java_leaf", "java_other"),
                self.valid.replace("all", "other"),
                self.valid.replace("tomcat\t3", "tomcat\t2"),
                self.valid.replace("remaining\t5", "remaining\t4"),
                self.valid.replace("framework\t5", "framework\t6"),
                self.valid.replace("framework\t5", "framework\t4")):
            with self.subTest(text=invalid), self.assertRaises(RuntimeError):
                clock.java_samples(invalid)

    def test_only_truncated_methods_can_have_less_weight(self):
        groups = clock.java_samples(self.valid)
        groups.update(java_total={"all": 21}, java_area={"tomcat": 21}, java_jdbc={"remaining": 21},
                      java_caller={"other": 21}, java_application={"framework": 21},
                      java_leaf={str(i): 1 for i in range(16)})
        clock.verify_samples(groups)
        groups["java_leaf"]["16"] = 1
        with self.assertRaises(RuntimeError):
            clock.verify_samples(groups)

    def test_scope_duration_and_empty_samples(self):
        row = dict(seconds=30, rate=600, qualified=True)
        profile = dict(duration_ms=30000, groups=clock.java_samples(self.valid))
        with patch.dict(clock.os.environ, WALLET_JAVA_SAMPLES="true", GITHUB_EVENT_NAME="workflow_dispatch",
                        SUITE="component-wallet-intake"):
            clock.verify_execution(dict(row, execution=profile))
            clock.verify_execution(dict(row, qualified=False, execution=dict(profile, groups={})))
            for change in ({}, dict(execution=dict(profile, groups={})), dict(execution=dict(profile, duration_ms=3))):
                with self.assertRaises(RuntimeError):
                    clock.verify_execution(row | change)
            for change in (dict(GITHUB_EVENT_NAME="pull_request"), dict(SUITE="component-wallet-restart"),
                           dict(WALLET_JAVA_SAMPLES="1")):
                with patch.dict(clock.os.environ, **change), self.assertRaises(RuntimeError):
                    clock.sampling()
        with patch.dict(clock.os.environ, WALLET_JAVA_SAMPLES="false"):
            clock.verify_execution(row)
            with self.assertRaises(RuntimeError):
                clock.verify_execution(dict(row, execution=profile))

    def test_sample_span_handles_full_late_and_window_end(self):
        self.assertEqual(clock.sample_span({"seconds": 30, "stop_at": None}), 30000)
        self.assertEqual(clock.sample_span({"seconds": 30, "stop_at": {"reason": "late", "observed_ms": 245.1}}), 246)
        self.assertEqual(clock.sample_span({"seconds": 30, "stop_at": {"reason": "window_end", "observed_ms": 30005.4}}), 30000)
        for invalid in (-1, True, float("inf")):
            with self.assertRaises(RuntimeError):
                clock.sample_span(dict(seconds=30, stop_at=dict(observed_ms=invalid)))

    def test_one_dump_for_both_readers_and_no_raw_recording(self):
        for policy in ("off", "on", "broken"):
            with self.subTest(policy=policy), TemporaryDirectory() as directory, patch.object(clock.lab, "check_host"), \
                    patch.dict(clock.os.environ, SUITE="component-wallet-intake", GITHUB_EVENT_NAME="workflow_dispatch",
                               WALLET_JAVA_SAMPLES="false" if policy == "off" else "true"), \
                    patch.object(clock.lab, "execute") as run:
                runner = SimpleNamespace(directory=Path(directory), redis_wallet=True, data={"arm": "intake2p"},
                                         apps={"coupon": SimpleNamespace(pid=17)})
                observer = clock.CommitClock(runner)
                settings = (observer.path / "commits.jfc").read_text(encoding="utf8")
                self.assertIn("mall.WalletCommitted", settings)
                self.assertEqual(policy != "off", "jdk.ExecutionSample" in settings)
                recording = observer.path / "commits.jfr"
                recording.touch()
                row = dict(seconds=30, stop_at={"observed_ms": 250.4})
                run.reset_mock()
                run.side_effect = ["", "13 6010", self.valid if policy == "on" else "invalid"]
                if policy == "broken":
                    with self.assertRaises(RuntimeError):
                        observer.read(120, row, 6000)
                else:
                    self.assertEqual(observer.read(120, row, 6000), {13: 6010})
                self.assertFalse(recording.exists())
                self.assertEqual(run.call_count, 2 if policy == "off" else 3)
                self.assertEqual("execution" in row, policy == "on")
                self.assertEqual(run.call_args_list[0].args[0][2], "JFR.dump")
                if policy == "on":
                    self.assertEqual(run.call_args.args[0][-4:], ["CheckoutProfile", str(recording), "6000", "6251"])
                    self.assertEqual(row["execution"]["duration_ms"], 251)

    def test_catchup_suites_and_arm_are_allowed_by_commit_clock_and_sampling(self):
        self.assertEqual(("component-wallet-catchup", "component-wallet-catchup-reverse"), clock.CATCHUP)
        self.assertEqual(("component-wallet-servlet", "component-wallet-servlet-reverse"), clock.SERVLET)
        for suite in clock.PRIMED:
            self.assertIn(suite, clock.TARGET)
            self.assertIn(suite, clock.SUITES)
            arms = ("catchup2p", "wide2p") if suite in clock.SERVLET else ("prime2p", "catchup2p")
            if suite in clock.LANES:
                arms = ("catchup2p", "lanes2p")
            if suite in clock.REUSE:
                arms = ("catchup2p", "reuse2p")
            if suite in clock.LADDERS:
                arms = ("catchup2p",)
            for arm in arms:
                with TemporaryDirectory() as directory, patch.object(clock.lab, "check_host"), \
                        patch.dict(clock.os.environ, SUITE=suite, GITHUB_EVENT_NAME="workflow_dispatch",
                                   WALLET_JAVA_SAMPLES="true"), \
                        patch.object(clock.lab, "execute"):
                    self.assertTrue(clock.sampling())
                    runner = SimpleNamespace(directory=Path(directory), redis_wallet=True, data={"arm": arm},
                                             apps={"coupon": SimpleNamespace(pid=17)})
                    observer = clock.CommitClock(runner)
                    self.assertEqual("17", observer.pid)
        with TemporaryDirectory() as directory, patch.object(clock.lab, "check_host"), \
                patch.dict(clock.os.environ, SUITE="component-wallet-catchup", GITHUB_EVENT_NAME="workflow_dispatch",
                           WALLET_JAVA_SAMPLES="false"):
            runner = SimpleNamespace(directory=Path(directory), redis_wallet=True, data={"arm": "other2p"},
                                     apps={"coupon": SimpleNamespace(pid=17)})
            with self.assertRaises(RuntimeError):
                clock.CommitClock(runner)


if __name__ == "__main__":
    unittest.main()
