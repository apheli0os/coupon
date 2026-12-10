import copy
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from high_risk_gate import (
    APPROVAL_LABEL,
    WORKFLOW_NAME,
    GateError,
    LabelApplication,
    changed_high_risk_paths,
    evaluate,
    has_recorded_approval,
    latest_owner_label,
)


BASE = "a" * 40
HEAD = "b" * 40
MERGE = "c" * 40
NEW_HEAD = "d" * 40
REPOSITORY_ID = 9
OWNER_ID = 17
PULL_NUMBER = 25
LABEL_ID = 27


def timestamp(second: int) -> str:
    return f"2026-12-10T15:10:{second:02}Z"


def issue_event(event: str, second: int, actor: int = OWNER_ID, label: str = APPROVAL_LABEL) -> dict:
    return {"id": second, "event": event, "created_at": timestamp(second), "actor": {"id": actor},
            "label": {"name": label}}


def pull_request(head: str = HEAD, base: str = BASE, labeled: bool = True, number: int = PULL_NUMBER) -> dict:
    return {
        "number": number,
        "state": "open",
        "mergeable": True,
        "merge_commit_sha": MERGE,
        "base": {"ref": "main", "sha": base, "repo": {"id": REPOSITORY_ID}},
        "head": {"sha": head, "repo": {"id": 1000}},
        "labels": [{"id": LABEL_ID, "name": APPROVAL_LABEL}] if labeled else [],
    }


def workflow_run(head: str = HEAD, actor: int = OWNER_ID, number: int = PULL_NUMBER, created: int = 12) -> dict:
    return {"event": "pull_request", "name": WORKFLOW_NAME,
            "display_title": f"High-Risk Gate approval {number}/{LABEL_ID}/{head}",
            "actor": {"id": actor}, "head_sha": head, "created_at": timestamp(created)}


class ChangedPathsTest(unittest.TestCase):
    def test_git_uses_actual_pr_paths_and_both_sides_of_renames(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)

            def git(*args: str) -> str:
                return subprocess.check_output(["git", "-C", str(directory), *args], text=True).strip()

            git("init", "--initial-branch=main", "--quiet")
            git("config", "user.name", "Gate Test")
            git("config", "user.email", "gate-test@example.invalid")
            git("config", "core.autocrlf", "false")
            (directory / "sql").mkdir()
            (directory / "sql" / "福.sql").write_bytes(b"select 1\n")
            (directory / "safe.sql").write_bytes(b"select 2\n")
            git("add", ".")
            git("commit", "--quiet", "-m", "base")
            git("switch", "--quiet", "-c", "proposal")
            git("mv", "sql/福.sql", "safe-copy.sql")
            git("mv", "safe.sql", "sql/new.sql")
            (directory / "odd-db" / "migration").mkdir(parents=True)
            (directory / "odd-db" / "migration" / "ordinary.sql").write_bytes(b"select 3\n")
            (directory / "db" / "migration").mkdir(parents=True)
            (directory / "db" / "migration" / "risky.sql").write_bytes(b"select 4\n")
            git("add", ".")
            git("commit", "--quiet", "-m", "proposal")
            head = git("rev-parse", "HEAD")
            git("switch", "--quiet", "main")
            (directory / "sql" / "base-only.sql").write_bytes(b"select 5\n")
            git("add", ".")
            git("commit", "--quiet", "-m", "base-only change")
            base = git("rev-parse", "HEAD")
            self.assertCountEqual(changed_high_risk_paths(directory, base, head),
                                  [b"db/migration/risky.sql", b"sql/new.sql", "sql/福.sql".encode()])


class ApprovalEventTest(unittest.TestCase):
    def test_latest_owner_label_ignores_unrelated_events(self) -> None:
        events = iter([issue_event("labeled", 12), issue_event("labeled", 13, label="documentation")])
        self.assertEqual(latest_owner_label(pull_request(), events, OWNER_ID),
                         LabelApplication(LABEL_ID, 12, timestamp(12)))

    def test_revocation_reopen_and_same_head_rollback_invalidate_the_record(self) -> None:
        for invalidator in ("unlabeled", "reopened", "head_ref_force_pushed", "head_ref_deleted",
                            "head_ref_restored", "base_ref_changed"):
            with self.subTest(invalidator=invalidator):
                events = [issue_event("labeled", 12), issue_event(invalidator, 13)]
                self.assertIsNone(latest_owner_label(pull_request(), iter(events), OWNER_ID))
                events.append(issue_event("labeled", 14))
                self.assertEqual(latest_owner_label(pull_request(), iter(events), OWNER_ID).event_id, 14)

    def test_missing_label_wrong_actor_and_ambiguous_order_fail_closed(self) -> None:
        self.assertIsNone(latest_owner_label(pull_request(labeled=False), iter([issue_event("labeled", 12)]), OWNER_ID))
        self.assertIsNone(latest_owner_label(pull_request(), iter([issue_event("labeled", 12, actor=2)]), OWNER_ID))
        events = [issue_event("labeled", 12), issue_event("unlabeled", 12)]
        self.assertIsNone(latest_owner_label(pull_request(), iter(events), OWNER_ID))

    def test_record_requires_original_actor_current_head_pr_and_recent_label(self) -> None:
        label = LabelApplication(LABEL_ID, 12, timestamp(12))
        for wrong in (workflow_run(head=NEW_HEAD), workflow_run(actor=22), workflow_run(number=28),
                      workflow_run(created=11), {**workflow_run(), "name": "High-Risk Gate"},
                      {**workflow_run(), "head_sha": NEW_HEAD}):
            with self.subTest(wrong=wrong):
                self.assertFalse(has_recorded_approval(iter([wrong]), PULL_NUMBER, HEAD, OWNER_ID, label))
        self.assertTrue(has_recorded_approval(iter([workflow_run()]), PULL_NUMBER, HEAD, OWNER_ID, label))


class GateTest(unittest.TestCase):
    def test_ordinary_fork_pr_passes_without_an_owner_label(self) -> None:
        github = Mock()
        github.get.return_value = pull_request(labeled=False)
        with patch("high_risk_gate.git", return_value=f"{BASE} {HEAD}".encode()), patch(
                "high_risk_gate.changed_high_risk_paths", return_value=[]):
            evaluate(github, Path(), PULL_NUMBER, 26, MERGE)
        github.get.assert_called_once_with(f"/pulls/{PULL_NUMBER}")
        github.pages.assert_not_called()

    def test_valid_original_owner_label_can_be_replayed_but_removal_during_check_blocks(self) -> None:
        github = Mock()
        initial = pull_request()
        empty = pull_request(labeled=False)
        owner = {"owner": {"id": OWNER_ID, "type": "User", "login": "owner"}}
        original_run = {**workflow_run(), "run_attempt": 2, "triggering_actor": {"id": 176}}
        github.pages.side_effect = lambda *args, **kwargs: iter([issue_event("labeled", 12)])
        with patch("high_risk_gate.git", return_value=f"{BASE} {HEAD}".encode()), patch(
                "high_risk_gate.changed_high_risk_paths", return_value=[b"sql/schema.sql"]):
            github.get.side_effect = [initial, owner, original_run, initial]
            evaluate(github, Path(), PULL_NUMBER, 26, MERGE)
            github.get.side_effect = [initial, owner, original_run, empty]
            with self.assertRaisesRegex(GateError, "changed during evaluation"):
                evaluate(github, Path(), PULL_NUMBER, 26, MERGE)

    def test_unrelated_event_recovers_record_but_new_head_cannot_reuse_approval(self) -> None:
        github = Mock()
        original = pull_request()
        pulls = {f"/pulls/{PULL_NUMBER}": original,
                 "": {"owner": {"id": OWNER_ID, "type": "User", "login": "owner"}},
                 "/actions/runs/26": {**workflow_run(), "display_title": "High-Risk Gate"}}
        github.get.side_effect = pulls.__getitem__
        github.pages.side_effect = lambda path, *args, **kwargs: iter(
            [workflow_run()] if path.startswith("/actions/") else [issue_event("labeled", 12)])

        with patch("high_risk_gate.git", return_value=f"{BASE} {HEAD}".encode()), patch(
                "high_risk_gate.changed_high_risk_paths", return_value=[b"sql/schema.sql"]):
            evaluate(github, Path(), PULL_NUMBER, 26, MERGE)
        changed = copy.deepcopy(original)
        changed["head"]["sha"] = NEW_HEAD
        pulls[f"/pulls/{PULL_NUMBER}"] = changed
        with patch("high_risk_gate.git", return_value=f"{BASE} {NEW_HEAD}".encode()), patch(
                "high_risk_gate.changed_high_risk_paths", return_value=[b"sql/schema.sql"]):
            with self.assertRaisesRegex(GateError, "reapply"):
                evaluate(github, Path(), PULL_NUMBER, 26, MERGE)


if __name__ == "__main__":
    unittest.main()
