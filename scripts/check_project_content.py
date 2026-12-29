import argparse
import os
import re
import subprocess
import sys
import unicodedata
from pathlib import Path

PERSONAL = re.compile(
    r"[面]试|[面]经|[备]考|[简]历|[求]职|[自]我介绍|[题]源核验|[岗]位投递|[应]聘记录|[牛]客网"
    r"|interview[\s_-]*(?:prep|questions?|answers?|transcript|coach|notes?)\b"
    r"|(?:personal|private)[\s_-]+(?:resume|study notes?|career plan)\b",
    re.I,
)
PERSONAL_FILE = re.compile(
    r"(?:^|/)(?:private-notes|local-notes|[i]nterview-prep|job-search)(?:/|$)"
    r"|\.private\.|(?:^|[/ ._-])(?:cv|resume|interview[^/]*)(?:[ ._-]|$).*(?:pdf|docx?|md|txt|rst|html?|pptx?|xlsx?|mp[34]|m4a|wav)$",
    re.I,
)
LOCAL_PATH = re.compile(r"(?:[A-Za-z]:[/\\]+Users[/\\]+|[/]Users/)(?!Public(?:[/\\]|$)|[<{$])[^/\\\s]{2,}[/\\]", re.I)
ZERO_WIDTH = re.compile(r"[\u200b-\u200f\u202a-\u202e\u2060\ufeff]")


def normalized(value):
    return ZERO_WIDTH.sub('', unicodedata.normalize('NFKC', value))


def reason(name, data):
    path = normalized(name)
    if PERSONAL.search(path) or PERSONAL_FILE.search(path):
        return 'personal filename'
    if data.startswith((b'\xff\xfe', b'\xfe\xff')):
        text = data.decode('utf-16', 'replace')
    elif b'\0' in data[:8192]:
        return None
    else:
        try:
            text = data.decode('utf-8-sig')
        except UnicodeDecodeError:
            text = data.decode('gb18030', 'replace')
    text = normalized(text)
    if path == '.gitignore':
        text = '\n'.join(line for line in text.splitlines() if not re.fullmatch(r"\*[^*/\s]{2,6}\*", line))
    if PERSONAL.search(text):
        return 'personal content'
    if LOCAL_PATH.search(text):
        return 'personal path'
    return None


def git(*args):
    return subprocess.check_output(['git', *args])


def names(*args):
    return [os.fsdecode(p) for p in git(*args).split(b'\0') if p]


def working_files():
    for name in names('ls-files', '-z', '--cached', '--others', '--exclude-standard', '--deduplicate'):
        path = Path(name)
        if path.is_symlink():
            yield name, os.fsencode(os.readlink(path))
        elif path.is_file():
            yield name, path.read_bytes()


def objects(ref):
    if ref == ':':
        listing = names('ls-files', '-sz')
    else:
        listing = names('ls-tree', '-rz', ref)
    with subprocess.Popen(['git', 'cat-file', '--batch'], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            for row in listing:
                header, name = row.split('\t', 1)
                mode, kind, oid = header.split()
                if ref == ':':
                    if oid != '0':
                        raise ValueError('Unresolved index entry')
                    oid = kind
                if mode == '160000':
                    continue
                proc.stdin.write(oid.encode('ascii') + b'\n')
                proc.stdin.flush()
                returned, kind, length = proc.stdout.readline().split()
                if returned.decode('ascii') != oid or kind != b'blob':
                    raise ValueError('Missing Git blob')
                data = proc.stdout.read(int(length))
                if len(data) != int(length) or proc.stdout.read(1) != b'\n':
                    raise ValueError('Incomplete Git object')
                yield name, data
        finally:
            proc.stdin.close()
    if proc.returncode:
        raise ValueError('Git object reader failed')


class HistoryScan:
    def __init__(self, byte_limit=32 * 1024 * 1024, file_limit=4096):
        self.byte_limit = byte_limit
        self.file_limit = file_limit
        self.used = 0
        self.results = {}

    def inspect(self, name, data):
        previous = self.results.get(name)
        if previous is not None and previous[0] == data:
            return previous[1]
        problem = reason(name, data)
        if previous is not None:
            self.used -= len(previous[0])
            del self.results[name]
        if len(self.results) < self.file_limit and self.used + len(data) <= self.byte_limit:
            self.results[name] = data, problem
            self.used += len(data)
        return problem


def check(files, scope, inspect=reason):
    count = 0
    for index, (name, data) in enumerate(files, 1):
        problem = inspect(name, data)
        if problem:
            count += 1
            hint = f'item {index}' if not sys.stderr.isatty() else ascii(name)
            print(f'Blocked {problem} in {scope} ({hint}). Keep personal material outside Git.', file=sys.stderr)
    return count


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--staged', action='store_true')
    modes.add_argument('--outgoing', action='store_true')
    modes.add_argument('--commit', action='store_true')
    modes.add_argument('--metadata', action='store_true')
    options = parser.parse_args()
    os.chdir(os.fsdecode(git('rev-parse', '--show-toplevel').rstrip(b'\r\n')))
    if options.metadata:
        count = check([('metadata', sys.stdin.buffer.read())], 'publication text')
    elif options.outgoing:
        base = git('rev-parse', '--verify', 'refs/remotes/origin/main^{commit}').strip().decode('ascii')
        revisions = git('rev-list', f'{base}..HEAD').splitlines()
        count = 0
        history = HistoryScan()
        for revision in revisions:
            sha = revision.decode('ascii')
            count += check(objects(sha), sha[:12], history.inspect)
            count += check([('message', git('log', '-1', '--format=%B', sha))], sha[:12])
    elif options.staged:
        count = check(objects(':'), 'index')
    elif options.commit:
        count = check(objects('HEAD'), 'HEAD')
        count += check([('message', git('log', '-1', '--format=%B', 'HEAD'))], 'HEAD')
    else:
        count = check(working_files(), 'workspace')
    if count:
        print(f'Project content check failed for {count} entries.', file=sys.stderr)
        return 1
    print('Project content check passed.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
