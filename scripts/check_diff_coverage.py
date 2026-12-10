#!/usr/bin/env python3
import argparse
import math
import os
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from functools import cache
from pathlib import Path


HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@", re.MULTILINE)
JAVA_SOURCE = ":(glob)**/src/main/java/**/*.java"


def changed_sources(base: str) -> dict[tuple[Path, str], set[int]]:
    base_commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", f"{base}^{{commit}}"],
        encoding="ascii",
    ).strip()
    diff = ["git", "diff", "--no-color", "--no-ext-diff", "--no-textconv", "--find-renames"]
    records = subprocess.check_output(
        diff + ["--name-status", "-z", "--diff-filter=AMRT", base_commit, "HEAD", "--", JAVA_SOURCE]
    )
    changed = {}
    entries = iter(records.decode("utf-8").rstrip("\0").split("\0") if records else ())
    for status in entries:
        before = next(entries)
        path = next(entries) if status.startswith("R") else before
        module, relative = ("/" + path).rsplit("/src/main/java/", 1)
        pathspecs = [f":(literal){name}" for name in dict.fromkeys((before, path))]
        patch = subprocess.check_output(diff + ["--text", "-U0", base_commit, "HEAD", "--", *pathspecs])
        numbers = set()
        for start, count in HUNK.findall(patch.decode("utf-8", errors="replace")):
            numbers.update(range(int(start), int(start) + int(count or "1")))
        changed[Path(module.lstrip("/")), relative] = numbers
    return changed


def report_lines(module: Path, session: str | None) -> tuple[int, dict[str, dict[int, bool]]]:
    path = module / "target/site/jacoco/jacoco.xml"
    if not path.is_file():
        raise ValueError(f"Missing JaCoCo report for {module}: {path.as_posix()}")
    report = ET.parse(path).getroot()
    if report.tag != "report" or not report.get("name"):
        raise ValueError(f"Invalid JaCoCo report: {path}")
    if session and not any(entry.get("id") == session for entry in report.findall("sessioninfo")):
        raise ValueError(f"JaCoCo report for {module} has no session for this build ({session}): {path.as_posix()}")
    result = {}
    for package in report.findall("package"):
        for source in package.findall("sourcefile"):
            relative = (Path(package.attrib["name"]) / source.attrib["name"]).as_posix()
            if relative in result:
                raise ValueError(f"Duplicate JaCoCo source record for {module}/{relative}")
            lines = {}
            for line in source.findall("line"):
                number, covered, missed = (int(line.attrib[key]) for key in ("nr", "ci", "mi"))
                if number < 1 or covered < 0 or missed < 0 or number in lines:
                    raise ValueError(f"Invalid JaCoCo line record for {module}/{relative}:{number}")
                if covered or missed:
                    lines[number] = covered > 0
            counter = source.find("counter[@type='LINE']")
            if counter is not None or lines:
                if (counter is None or int(counter.attrib["covered"]) != sum(lines.values())
                        or int(counter.attrib["missed"]) != len(lines) - sum(lines.values())):
                    raise ValueError(f"Incomplete JaCoCo line records for {module}/{relative}")
            result[relative] = lines
    return path.stat().st_mtime_ns, result


def jdk_tool(name: str) -> str:
    if java_home := os.environ.get("JAVA_HOME"):
        return shutil.which(name, path=str(Path(java_home) / "bin")) or name
    return name


@cache
def compiled_sources(directory: Path) -> dict[str, bool]:
    classes = sorted(directory.glob("*.class"))
    sources = {}
    for start in range(0, len(classes), 16):
        listing = subprocess.check_output(
            [jdk_tool("javap"), "-J-Duser.language=en", "-J-XX:-UsePerfData", "-p", "-c",
             *map(str, classes[start:start + 16])],
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
        for match in re.finditer(r'(?ms)^Compiled from "([^"\r\n]+)"\r?\n(.*?)(?=^Compiled from "|\Z)', listing):
            name, declaration = match.groups()
            sources[name] = sources.get(name, False) or bool(re.search(r"(?m)^\s+Code:", declaration))
    return sources


def verify_unreported_source(module: Path, relative: str) -> None:
    source = Path(relative)
    directory = module / "target/classes" / source.parent
    has_code = compiled_sources(directory).get(source.name)
    if has_code is False:
        return
    if source.name == "package-info.java" and has_code is None:
        return
    raise ValueError(f"Missing JaCoCo source record for {module}/src/main/java/{relative}")


@cache
def newest_class_time(directory: Path) -> int:
    return max((path.stat().st_mtime_ns for path in directory.glob("*.class")), default=0)


def check_coverage(changed: dict[tuple[Path, str], set[int]], minimum: float, session: str | None) -> bool:
    reports = {module: report_lines(module, session) for module in sorted({key[0] for key in changed})}
    covered = 0
    missed = []
    for (module, relative), numbers in sorted(changed.items()):
        report_time, file_coverage = reports[module]
        if report_time < newest_class_time(module / "target/classes" / Path(relative).parent):
            raise ValueError(f"Stale JaCoCo report for {module}: compiled classes are newer than the report")
        lines = file_coverage.get(relative)
        if not lines:
            verify_unreported_source(module, relative)
            continue
        for number in sorted(numbers.intersection(lines)):
            if lines[number]:
                covered += 1
            else:
                missed.append(f"{module}/src/main/java/{relative}:{number}")
    total = covered + len(missed)
    if not total:
        print("No executable changed Java lines.")
        return True
    percent = covered * 100.0 / total
    print(f"Diff coverage: {covered}/{total} ({percent:.2f}%), required >= {minimum:.2f}%")
    if percent < minimum:
        print("Uncovered changed lines:", *missed[:50], sep="\n")
        return False
    return True


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--min-coverage", type=float, default=75.0)
    parser.add_argument("--session")
    args = parser.parse_args()
    if not math.isfinite(args.min_coverage) or not 0 <= args.min_coverage <= 100:
        parser.error("--min-coverage must be between 0 and 100")
    if args.session == "":
        parser.error("--session must identify the current build")
    try:
        return 0 if check_coverage(changed_sources(args.base), args.min_coverage, args.session) else 1
    except (OSError, ValueError, KeyError, ET.ParseError, subprocess.SubprocessError) as error:
        print(f"Cannot verify diff coverage: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
