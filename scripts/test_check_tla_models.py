import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("check_tla_models.py").resolve()
POLICY = "formal/model-paths.json"
CLAIM = "coupon/src/main/resources/lua/claim.lua"
SETTLEMENT = "coupon/src/main/java/service/consumer/PaymentConsumer.java"
RECOVERY = "order/src/main/java/service/job/RecoveryJob.java"
STATE_MACHINE = "seckill/src/main/java/service/Inventory.java"


class ModelSynchronizationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.git("init", "--initial-branch=main")
        self.git("config", "user.name", "CI test")
        self.git("config", "user.email", "ci@example.invalid")
        self.routes = {CLAIM: ["Claim"], SETTLEMENT: ["Settlement"], RECOVERY: ["Recovery"], STATE_MACHINE: ["Inventory"]}
        self.policy()
        for name in ("Claim", "Settlement", "Recovery", "Inventory", "Unrelated"):
            self.pair(name)
        self.write(CLAIM, "return 0\n")
        self.write(SETTLEMENT, "final class PaymentConsumer {}\n")
        self.write(RECOVERY, "final class RecoveryJob {}\n")
        self.write(STATE_MACHINE, "final class Inventory {}\n")
        self.commit()
        self.base = self.git("rev-parse", "HEAD").strip()

    def git(self, *args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=self.repo, check=True, capture_output=True, text=True
        ).stdout

    def write(self, path: str, content: str) -> None:
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    def policy(self) -> None:
        groups: dict[str, dict[str, list[str]]] = {}
        for path, names in self.routes.items():
            parent, file = path.rsplit("/", 1)
            groups.setdefault(parent, {})[file] = names
        self.write(POLICY, json.dumps(groups))

    def pair(self, name: str) -> None:
        self.write(f"formal/models/{name}.tla", f"---- MODULE {name} ----\n====\n")
        self.write(f"formal/models/{name}.cfg", "SPECIFICATION Spec\n")

    def update_model(self, name: str) -> None:
        self.write(f"formal/models/{name}.tla", f"---- MODULE {name} ----\nInit == TRUE\n====\n")

    def commit(self) -> None:
        self.git("add", ".")
        self.git("commit", "-m", "fixture")

    def check(self, code: int, *expected: str, committed: bool = False, base: str | None = None) -> None:
        args = ["--base", base] if base else []
        if committed:
            args += ["--committed"]
        result = subprocess.run(
            [sys.executable, "-B", str(SCRIPT), *args],
            cwd=self.repo,
            capture_output=True,
            text=True,
        )
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, code, output)
        for diagnostic in expected:
            self.assertIn(diagnostic, output)

    def test_bidirectional_pairing_and_nested_models(self) -> None:
        self.write("formal/models/New.tla", "module")
        self.write("formal/models/Other.cfg", "configuration")
        self.write("formal/models/nested/Ignored.tla", "module")
        self.check(1, "New.cfg", "Other.tla", "nested/Ignored.tla")
        for name in ("New.tla", "Other.cfg", "nested/Ignored.tla"):
            (self.repo / "formal/models" / name).unlink()
        self.pair("New")
        self.check(0)

    def test_each_business_area_requires_its_own_changed_specification(self) -> None:
        self.write(CLAIM, "return 1\n")
        self.write(SETTLEMENT, "final class PaymentConsumer { int flag; }\n")
        self.write(RECOVERY, "final class RecoveryJob { int flag; }\n")
        self.write(STATE_MACHINE, "final class Inventory { int revision; }\n")
        self.update_model("Claim")
        self.update_model("Unrelated")
        self.write("formal/models/Settlement.cfg", "SPECIFICATION Changed\n")
        self.check(1, f"{SETTLEMENT}: update", f"{RECOVERY}: update", f"{STATE_MACHINE}: update")
        for name in ("Settlement", "Recovery", "Inventory"):
            self.update_model(name)
        self.check(0)
        self.commit()
        self.check(0, committed=True, base=self.base)

    def test_unknown_untracked_lua_and_new_producer_class_need_mapping(self) -> None:
        new_script = "coupon/src/main/resources/lua/new-claim.lua"
        new_producer = "order/src/main/java/service/PendingPayments.java"
        self.write(new_script, "return 1\n")
        self.write(new_producer, "final class PendingPayments { KafkaTemplate kafka; }\n")
        self.update_model("Claim")
        self.check(1, f"{new_script}: add a business model mapping", f"{new_producer}: add a business model mapping")
        self.routes[new_script] = ["Claim"]
        self.routes[new_producer] = ["Settlement"]
        self.policy()
        self.check(1, f"{new_producer}: update")
        self.update_model("Settlement")
        self.check(0)

    def test_deleted_path_and_policy_must_update_its_prior_model(self) -> None:
        (self.repo / CLAIM).unlink()
        del self.routes[CLAIM]
        self.policy()
        self.git("add", "-A")
        self.check(1, f"{CLAIM}: update", "Claim.tla")
        self.update_model("Claim")
        self.check(0)

    def test_renamed_protocol_requires_mapping_for_new_path_and_update_for_old(self) -> None:
        new_path = "coupon/src/main/resources/lua/reserve.lua"
        self.git("mv", CLAIM, new_path)
        self.check(1, f"{CLAIM}: update", f"{new_path}: add a business model mapping")
        self.routes[new_path] = self.routes.pop(CLAIM)
        self.policy()
        self.update_model("Claim")
        self.check(0)

    def test_entire_unmapped_model_pair_can_be_deleted_or_renamed(self) -> None:
        self.git("mv", "formal/models/Unrelated.tla", "formal/models/Renamed.tla")
        self.check(1, "Renamed.cfg", "Unrelated.tla")
        self.git("mv", "formal/models/Unrelated.cfg", "formal/models/Renamed.cfg")
        self.pair("Renamed")
        self.check(0)
        self.commit()
        self.git("rm", "formal/models/Renamed.tla", "formal/models/Renamed.cfg")
        self.check(0)

    def test_protocol_can_retire_with_its_last_model_pair_and_mapping(self) -> None:
        self.git("rm", CLAIM, "formal/models/Claim.tla", "formal/models/Claim.cfg")
        del self.routes[CLAIM]
        self.policy()
        self.check(0)
        self.commit()
        self.check(0, committed=True, base=self.base)

    def test_unstaged_protocol_and_model_pair_rename_preserve_association(self) -> None:
        new_path = "coupon/src/main/resources/lua/reserve.lua"
        (self.repo / CLAIM).rename(self.repo / new_path)
        for suffix in ("tla", "cfg"):
            (self.repo / f"formal/models/Claim.{suffix}").unlink()
        self.pair("Reserve")
        del self.routes[CLAIM]
        self.routes[new_path] = ["Reserve"]
        self.policy()
        self.check(0)
        self.commit()
        self.check(0, committed=True, base=self.base)

    def test_edit_and_mapping_swap_cannot_pass_with_unrelated_model(self) -> None:
        self.write(CLAIM, "return 1\n")
        self.routes[CLAIM] = ["Unrelated"]
        self.policy()
        self.update_model("Unrelated")
        self.check(1, "preserve its existing TLA+ model association", "Claim.tla")

    def test_protocol_rename_cannot_switch_to_unrelated_model(self) -> None:
        new_path = "coupon/src/main/resources/lua/reserve.lua"
        self.git("mv", CLAIM, new_path)
        self.git("rm", "formal/models/Claim.tla", "formal/models/Claim.cfg")
        del self.routes[CLAIM]
        self.routes[new_path] = ["Unrelated"]
        self.policy()
        self.update_model("Unrelated")
        self.check(1, f"{new_path}: preserve its existing TLA+ model association")

    def test_first_push_and_fixed_event_base(self) -> None:
        self.check(0, committed=True, base="0" * 40)
        self.write(CLAIM, "return 1\n")
        self.check(0, committed=True, base=self.base)
        self.commit()
        self.check(1, f"{CLAIM}: update", committed=True, base=self.base)
        self.check(1, "Cannot verify TLA+ synchronization", committed=True, base="f" * 40)
        self.update_model("Claim")
        self.commit()
        self.check(0, committed=True, base=self.base)

    def test_local_feature_branch_includes_commits_and_working_tree(self) -> None:
        self.git("checkout", "-b", "feature")
        self.write(CLAIM, "return 1\n")
        self.commit()
        self.check(1, f"{CLAIM}: update")
        self.update_model("Claim")
        self.check(0)

    def test_mapping_cannot_be_removed_while_the_protocol_file_remains(self) -> None:
        del self.routes[STATE_MACHINE]
        self.policy()
        self.check(1, f"{STATE_MACHINE}: preserve its TLA+ mapping")


if __name__ == "__main__":
    unittest.main()
