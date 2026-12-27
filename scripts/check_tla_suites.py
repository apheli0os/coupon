import os
from pathlib import Path
import re


def verify(configs, revision, reports):
    if not re.fullmatch('[0-9a-f]{40}', revision) or set(reports) != {'admission', 'remaining'}:
        raise ValueError('Missing revision or required TLA+ suite')
    expected = set(configs)
    if 'SeckillAdmission.cfg' not in expected or len(expected) < 2:
        raise ValueError('Incomplete TLA+ checkout')
    checked = set()
    for suite, (status, commit, manifest) in reports.items():
        if status != 'success' or commit != revision:
            raise ValueError('TLA+ job did not succeed on this revision')
        files = manifest.split(',')
        assigned = {'SeckillAdmission.cfg'} if suite == 'admission' else expected - {'SeckillAdmission.cfg'}
        if len(files) != len(assigned) or set(files) != assigned or checked.intersection(files):
            raise ValueError('Missing, duplicated or misplaced TLA+ model')
        checked.update(files)
    if checked != expected:
        raise ValueError('Incomplete TLA+ proof')
    return len(checked)


if __name__ == '__main__':
    root = Path(__file__).resolve().parent.parent
    reports = {name: tuple(os.environ.get(name.upper() + '_' + key, '') for key in ('STATUS', 'REVISION', 'FILES'))
               for name in ('admission', 'remaining')}
    count = verify([p.name for p in (root / 'formal/models').glob('*.cfg') if p.is_file()],
                   os.environ['GITHUB_SHA'], reports)
    print('All', count, 'TLA+ configurations verified at', os.environ['GITHUB_SHA'])
