import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path

if __package__:
    from .check_tla_models import changed_paths, git, git_paths
else:
    from check_tla_models import changed_paths, git, git_paths


ROOT = Path(__file__).resolve().parents[1]
MODULES = ('mall-common', 'mall-coupon-service', 'mall-order-service', 'mall-seckill-service', 'mall-gateway')
TEST = re.compile(r'(?:[a-zA-Z_]\w*\.)*[a-zA-Z_]\w*Test', re.ASCII)
CONTAINER = re.compile(r'container-integration|org\.testcontainers|@Testcontainers\b')
OPT_IN = re.compile(r'@EnabledIfEnvironmentVariable\s*\(\s*named\s*=\s*"([A-Z0-9_]+)"')
ENV_KEYS = ('JAVA_HOME', 'JAVA_TOOL_OPTIONS', 'JDK_JAVA_OPTIONS', '_JAVA_OPTIONS', 'MAVEN_ARGS',
            'MAVEN_OPTS', 'NODE_OPTIONS', 'SPRING_PROFILES_ACTIVE')


@dataclass(frozen=True)
class Check:
    name: str
    command: tuple
    reports: tuple = ()


def source_files(root):
    return sorted(set(git_paths(git(root, 'ls-files', '--cached', '--others', '--exclude-standard', '-z'))))


def snapshot(root, names):
    digest = hashlib.sha256()
    for name in names:
        path = root / name
        if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):
            raise ValueError('Unexpected link in the candidate')
        if not path.exists():
            continue
        if not path.is_file():
            raise ValueError('Expected a regular project file')
        digest.update(name.encode('utf8') + b'\0')
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def java_plan(root, paths, names):
    modules = set()
    symbols = set()
    for name in paths:
        module, _, relative = name.partition('/')
        if name == 'pom.xml' or name.startswith(('.mvn/', 'config/')):
            modules.update(MODULES)
        elif module in MODULES and (relative.startswith('src/') or relative == 'pom.xml'):
            modules.add(module)
            if relative.endswith('.java'):
                symbols.add(Path(relative).stem)
            if module == 'mall-common' and not relative.startswith('src/test/'):
                modules.update(MODULES)
    if not modules:
        return
    selected = []
    for name in names:
        module, _, relative = name.partition('/')
        if module not in modules or not relative.startswith('src/test/java/') or not relative.endswith('Test.java'):
            continue
        path = root / name
        if not path.is_file():
            continue
        source = path.read_text(encoding='utf8')
        declaration = re.search(r'\bclass\s+' + re.escape(path.stem) + r'\b', source)
        if CONTAINER.search(source) or OPT_IN.search(source[:declaration.start()] if declaration else source):
            continue
        if (path.name != 'ArchitectureRulesTest.java' and name not in paths and path.stem[:-4] not in symbols
                and not symbols.intersection(re.findall(r'[A-Za-z_]\w*', source, re.ASCII))):
            continue
        qualified = relative[len('src/test/java/'):-5].replace('/', '.')
        if not TEST.fullmatch(qualified):
            raise ValueError('Unexpected Java test path')
        selected.append((module, qualified))
    base = ('mvn', '-B', '-o', '-ntp', '-pl', ','.join(sorted(modules)), '-am', '-Djacoco.skip=true')
    if not selected:
        yield Check('compile', base + ('test-compile',))
    while selected:
        batch, selected = selected[:45], selected[45:]
        tests = ','.join(name for _, name in batch)
        yield Check('java', base + ('test', '-Dtest=' + tests, '-Dsurefire.failIfNoSpecifiedTests=false'), tuple(batch))


def plan(root, paths, names):
    yield from java_plan(root, paths, names)
    if any(re.fullmatch(r'perf/chain/(?:(?:test_)?cloud_\w+|check_issuer_pair)\.py', name) for name in paths):
        yield Check('python', ('python', '-B', '-m', 'unittest', 'discover', '-s', 'perf/chain', '-p', 'test_cloud*.py'))
    if any(p.startswith('web/') for p in paths):
        yield Check('web-types', ('npm', '--offline', '--prefix', 'web', 'run', 'typecheck'))
        tests = [n for n in names if re.fullmatch(r'web/tests/[a-z0-9-]+\.mjs', n) and (root / n).is_file()]
        if tests:
            yield Check('web', ('node', '--test', '--test-concurrency=1', *tests))
    for name in names:
        if (re.fullmatch(r'sql/migration-v\d+-test\.py', name) and (root / name).is_file()
                and (name in paths or name.replace('-test.py', '.sql') in paths or 'sql/init.sql' in paths)):
            yield Check('migration', ('python', '-B', name))
        if (re.fullmatch(r'perf/chain/[\w-]+\.test\.cjs', name) and (root / name).is_file()
                and (name in paths or name.replace('.test.cjs', '.cjs') in paths)):
            yield Check('benchmark', ('node', '--test', name))
    for name in names:
        if name == 'scripts/test_verify_changed.py':
            continue
        if not re.fullmatch(r'scripts/test_\w+\.py', name) or not (root / name).is_file():
            continue
        if name in paths or name.replace('/test_', '/') in paths:
            yield Check('python', ('python', '-B', '-m', 'unittest', name[:-3].replace('/', '.')))


def test_results(root, check):
    for module, test in check.reports:
        override = os.getenv('MALL_VERIFY_BUILD_ROOT')
        folder = Path(override) / module / 'target' if override else root / module / 'target'
        yield folder / 'surefire-reports' / ('TEST-' + test + '.xml'), test


def stamp(path):
    if not path.is_file():
        return None
    stat = path.stat()
    return stat.st_mtime_ns, stat.st_size, stat.st_ino


def check_reports(before):
    for (path, test), previous in before.items():
        if stamp(path) in (None, previous):
            raise ValueError('Missing fresh report for ' + test)
        suite = ET.parse(path).getroot()
        names = {test}
        if test.endswith('.architecture.ArchitectureRulesTest') and suite.tag == 'testsuite' and suite.get('name') == test:
            names.add('ArchitectureRulesTest')
        cases = [c for c in suite.iter('testcase') if c.get('classname') in names]
        if not cases or any(c.find('error') is not None or c.find('failure') is not None for c in cases):
            raise ValueError('Test did not pass: ' + test)
        if not any(c.find('skipped') is None for c in cases):
            raise ValueError('All selected cases skipped: ' + test)


def executable(tool):
    if tool == 'python':
        return sys.executable
    result = shutil.which(tool)
    if not result:
        raise ValueError('Missing required tool ' + tool)
    return result


def invoke(root, command):
    env = os.environ.copy()
    if command[0] == 'mvn':
        for module in MODULES:
            for path in (root / module / 'src/test/java').rglob('*Test.java'):
                for key in OPT_IN.findall(path.read_text(encoding='utf8')):
                    env.pop(key, None)
    if (command[0] == 'mvn' and env.get('GITHUB_ACTIONS') == 'true'
            and env.get('RUNNER_ENVIRONMENT') == 'github-hosted' and env.get('RUNNER_OS') == 'Linux'):
        command = ('python', '-B', 'scripts/ci_maven.py', *(arg for arg in command[1:] if arg != '-o'))
    subprocess.run([executable(command[0]), *command[1:]], check=True, cwd=root, env=env)


def environment_fingerprint():
    flags = {k: os.getenv(k) for k in ENV_KEYS}
    scratch = os.getenv('MALL_VERIFY_BUILD_ROOT', '')
    if re.fullmatch(r'(?:[A-Za-z]:)?/[\w./-]*coupon-verify-[a-z0-9_]{8}', scratch, re.ASCII):
        for name, option in [('JAVA_TOOL_OPTIONS', '-Djava.io.tmpdir='), ('MAVEN_ARGS', '-Dmall.build.root=')]:
            value = flags[name]
            ending = option + scratch
            if value and (value == ending or value.endswith(' ' + ending)):
                flags[name] = value[:-len(scratch)] + '<temporary-output>'
    return flags


def cache_key(check, source, base):
    binary = Path(executable(check.command[0])).resolve()
    inputs = [source, base, check.command, str(binary), stamp(binary), sys.version, sys.platform,
              environment_fingerprint(), stamp(ROOT / 'web/node_modules/.package-lock.json')]
    if check.command[0] == 'mvn':
        java = Path(os.environ.get('JAVA_HOME', '')) / 'bin' / ('java.exe' if os.name == 'nt' else 'java')
        inputs.append(stamp(java if java.is_file() else Path(executable('java'))))
    if check.command[0] == 'npm':
        inputs.append(stamp(Path(executable('node'))))
    return hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()


def cache_path(root, check):
    folder = root / 'target' / 'change-verification'
    if folder.resolve() != root.resolve() / 'target' / 'change-verification':
        raise ValueError('Unexpected verification cache path')
    slug = hashlib.sha256(json.dumps(check.command).encode()).hexdigest()
    return folder / (check.name + '-' + slug + '.ok')


def remember(path, key):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode='w', encoding='ascii') as out:
        out.write(key)
    Path(out.name).replace(path)
    receipts = sorted((p for p in path.parent.glob('*.ok')
                       if re.fullmatch(r'[a-z-]+-[0-9a-f]{64}\.ok', p.name) and not p.is_symlink()
                       and p.is_file() and p.stat().st_size == 64), key=lambda p: p.stat().st_mtime_ns, reverse=True)
    for stale in receipts[32:]:
        stale.unlink(missing_ok=True)


def verify(root, preview=False, fresh=False, against_main=False):
    head = git(root, 'rev-parse', '--verify', 'HEAD').decode().strip()
    base = git(root, 'rev-parse', '--verify', 'refs/remotes/origin/main').decode().strip() if against_main else head
    paths = changed_paths(root, base, None)
    names = source_files(root)
    checks = list(plan(root, paths, names))
    if preview:
        print(json.dumps(dict(changed=len(paths), checks=[check.command for check in checks]), indent=2))
        return
    if not paths:
        raise ValueError('No changes to validate')
    source = snapshot(root, names)
    for name in ('MAVEN_ARGS', 'MAVEN_OPTS', 'JAVA_TOOL_OPTIONS', '_JAVA_OPTIONS', 'JDK_JAVA_OPTIONS'):
        if re.search(r'-D(?:maven\.test\.(?:skip|failure\.ignore)|skipTests|skip\.ut|test\b|groups\b|excludedGroups\b|surefire\.)',
                     os.getenv(name, ''), re.I):
            raise ValueError(name + ' can affect test selection')
    invoke(root, ('python', '-B', 'scripts/check_project_content.py'))
    invoke(root, ('python', '-B', 'scripts/check_tla_models.py', '--repo', '.', '--base', base))
    invoke(root, ('python', '-B', '-m', 'unittest', 'scripts.test_container_boundary', 'scripts.test_verify_changed'))
    try:
        git(root, 'diff', '--check', base, '--')
    except subprocess.CalledProcessError as failure:
        print((failure.stdout or b'').decode('utf8', 'replace'), file=sys.stderr)
        raise
    if any(c.name == 'web-types' for c in checks) and not (root / 'web/node_modules').is_dir():
        raise ValueError('Missing frontend dependencies. Restore the locked dependencies before local type checking.')
    for check in checks:
        path = cache_path(root, check)
        key = cache_key(check, source, base)
        if not fresh and not path.is_symlink() and path.is_file() and path.read_bytes() == key.encode():
            print('Reusing local check', check.name, key[:12], flush=True)
            continue
        if path.is_symlink():
            raise ValueError('Unexpected verification receipt link')
        if path.is_file():
            path.unlink()
        before = {(p, t): stamp(p) for p, t in test_results(root, check)}
        print('Checking', check.name, len(check.reports), flush=True)
        invoke(root, check.command)
        check_reports(before)
        if snapshot(root, source_files(root)) != source:
            raise ValueError('Inputs changed while checking ' + check.name)
        remember(path, key)
    if snapshot(root, source_files(root)) != source or git(root, 'rev-parse', 'HEAD').decode().strip() != head:
        raise ValueError('Candidate changed during verification')
    print('Local checks passed. Full CI remains required.')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--fingerprint', action='store_true')
    parser.add_argument('--plan', action='store_true')
    parser.add_argument('--fresh', action='store_true')
    parser.add_argument('--against-main', action='store_true')
    args = parser.parse_args()
    try:
        if args.fingerprint:
            print(snapshot(ROOT, source_files(ROOT)))
            return 0
        verify(ROOT, args.plan, args.fresh, args.against_main)
    except (ValueError, OSError, subprocess.CalledProcessError, ET.ParseError) as failure:
        print(f'Local verification failed: {failure}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
