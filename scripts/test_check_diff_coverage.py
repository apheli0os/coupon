import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

from scripts.check_diff_coverage import jdk_tool


SCRIPT = Path(__file__).with_name("check_diff_coverage.py").resolve()
SOURCE = "app/src/main/java/org/example/Example.java"
XML = "target/site/jacoco/jacoco.xml"


class DiffCoverageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.repo = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.git("init", "--initial-branch=main")
        self.git("config", "user.name", "CI test")
        self.git("config", "user.email", "ci@example.invalid")
        self.write("README", "baseline\n")
        self.commit()
        self.base = self.git("rev-parse", "HEAD").strip()

    def git(self, *args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=self.repo, check=True, capture_output=True, text=True
        ).stdout

    def write(self, path: str, content: str) -> None:
        file = self.repo / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content, encoding="utf-8")

    def commit(self) -> None:
        self.git("add", ".")
        self.git("commit", "-m", "fixture")

    def compile_source(self) -> None:
        subprocess.run(
            [jdk_tool("javac"), "-J-XX:-UsePerfData", "-d", "app/target/classes", SOURCE],
            cwd=self.repo,
            capture_output=True,
            check=True,
            timeout=20,
        )

    def report(self, files: dict[str, dict[int, bool]], module: str = "app", session: str = "current") -> None:
        root = ET.Element("report", name=module)
        ET.SubElement(root, "sessioninfo", id=session, start="0", dump="1")
        package = ET.SubElement(root, "package", name="org/example")
        for name, lines in files.items():
            source = ET.SubElement(package, "sourcefile", name=name)
            for number, covered in lines.items():
                ET.SubElement(source, "line", nr=str(number), ci=str(int(covered)), mi=str(int(not covered)))
            ET.SubElement(
                source, "counter", type="LINE", covered=str(sum(lines.values())), missed=str(len(lines) - sum(lines.values()))
            )
        self.write(f"{module}/{XML}", ET.tostring(root, encoding="unicode"))

    def check(self, code: int, diagnostic: str, base: str | None = None, session: str | None = None) -> None:
        options = ["--session", session] if session else []
        result = subprocess.run(
            [sys.executable, "-B", str(SCRIPT), "--base", base or self.base, *options],
            cwd=self.repo,
            capture_output=True,
            text=True,
        )
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, code, output)
        self.assertIn(diagnostic, output)

    def test_threshold_includes_only_changed_executable_lines(self) -> None:
        self.write(SOURCE, "package org.example;\n\npublic class Example {\n  private int a = 1;\n  private int b = 2;\n"
                           "  private int c = 3;\n  private int d = 4;\n}\n")
        self.commit()
        self.report({"Example.java": {4: True, 5: True, 6: True, 7: False}})
        self.check(0, "3/4 (75.00%)")
        self.report({"Example.java": {4: True, 5: True, 6: False, 7: False}})
        self.check(1, "Example.java:7")

    def test_missing_module_report_despite_other_and_nested_reports(self) -> None:
        self.write(SOURCE, "package org.example; public class Example {}\n")
        self.write(SOURCE.replace("app/", "existing/"), "package org.example; public class Example {}\n")
        self.commit()
        self.report({"Example.java": {1: True}}, module="existing")
        self.report({"Example.java": {1: True}}, module="stale/app")
        self.check(1, f"app/{XML}")

    def test_missing_executable_source_fails_and_declaration_without_bytecode_passes(self) -> None:
        self.write(SOURCE, "package org.example;\npublic class Example { public static int value() { return 1; } }\n")
        self.commit()
        self.report({"Other.java": {1: True}})
        self.check(1, "Missing JaCoCo source record for app/src/main/java/org/example/Example.java")
        self.git("reset", "--hard", self.base)
        self.write(SOURCE, "package org.example;\npublic interface Example { int value(); }\n")
        self.commit()
        self.compile_source()
        self.report({"Other.java": {1: True}})
        self.check(0, "No executable changed Java lines")

    def test_empty_record_cannot_hide_executable_source(self) -> None:
        self.write(SOURCE, "package org.example;\npublic class Example { public static int value() { return 1; } }\n")
        self.commit()
        self.compile_source()
        self.report({"Example.java": {}})
        self.check(1, "Missing JaCoCo source record")
        self.report({"Example.java": {2: True}})
        report = self.repo / "app" / XML
        report.write_text(report.read_text(encoding="utf-8").replace('covered="1"', 'covered="2"'), encoding="utf-8")
        self.check(1, "Incomplete JaCoCo line records")

    def test_blank_line_and_declaration_changes_use_real_line_entries(self) -> None:
        self.write(SOURCE, "package org.example;\npublic class Example {\n  int value() { return 1; }\n}\n")
        self.commit()
        base = self.git("rev-parse", "HEAD").strip()
        self.write(SOURCE, "package org.example;\npublic final class Example {\n\n  int value() { return 1; }\n}\n")
        self.commit()
        self.report({"Example.java": {4: False}})
        self.check(0, "No executable changed Java lines", base)

    def test_old_nonempty_report_cannot_hide_new_executable_method(self) -> None:
        original = "package org.example;\npublic class Example {\n  int existing() { return 1; }\n"
        self.write(SOURCE, original + "}\n")
        self.commit()
        base = self.git("rev-parse", "HEAD").strip()
        self.report({"Example.java": {3: True}}, session="previous")
        self.write(SOURCE, original + "  int added() { return 2; }\n}\n")
        self.commit()
        self.compile_source()
        self.check(1, "Stale JaCoCo report", base)
        self.check(1, "has no session for this build", base, "current")
        self.report({"Example.java": {3: True, 4: False}})
        self.check(1, "0/1 (0.00%)", base, "current")
        self.report({"Example.java": {3: False, 4: True}})
        self.check(0, "1/1 (100.00%)", base, "current")

    def test_event_base_is_compared_directly_and_unavailable_base_fails(self) -> None:
        self.write(SOURCE, "package org.example; public interface Example {}\n")
        self.commit()
        self.git("checkout", "-b", "newer-base")
        self.write(SOURCE, "package org.example; public interface Example { int value(); }\n")
        self.commit()
        base = self.git("rev-parse", "HEAD").strip()
        self.git("checkout", "main")
        self.check(1, "Cannot verify diff coverage", base)
        self.check(1, "Cannot verify diff coverage", "bad-reference")

    def test_renamed_source_only_measures_new_lines(self) -> None:
        self.write(SOURCE, "package org.example;\npublic class Example {\n  int value() { return 1; }\n}\n")
        self.commit()
        base = self.git("rev-parse", "HEAD").strip()
        destination = SOURCE.replace("app/", "moved/")
        (self.repo / destination).parent.mkdir(parents=True)
        self.git("mv", SOURCE, destination)
        self.commit()
        self.report({"Example.java": {3: False}}, module="moved")
        self.check(0, "No executable changed Java lines", base)

    def test_non_java_only_needs_no_reports(self) -> None:
        self.write("README", "updated\n")
        self.commit()
        self.check(0, "No executable changed Java lines")


if __name__ == "__main__":
    unittest.main()
