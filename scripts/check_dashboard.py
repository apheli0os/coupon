import json
import re
from pathlib import Path


def rules_for_dashboard(dashboard):
    cells = set()
    ids = set()
    rules = []
    for panel in dashboard['panels']:
        key = panel['id']
        pos = panel['gridPos']
        x, y, width, height = (pos[n] for n in ('x', 'y', 'w', 'h'))
        if (type(key) is not int or key in ids or not panel['title'] or x < 0 or y < 0
                or width < 1 or height < 1 or x + width > 24 or y + height > 4096):
            raise ValueError('Invalid dashboard panel')
        ids.add(key)
        occupied = {(a, b) for a in range(x, x + width) for b in range(y, y + height)}
        if not cells.isdisjoint(occupied):
            raise ValueError('Overlapping dashboard panels')
        cells.update(occupied)
        refs = set()
        for target in panel['targets']:
            ref = target['refId']
            expression = target['expr'].replace('$__rate_interval', '5m')
            if ref in refs or not re.fullmatch('[A-Z]+', ref) or not expression.strip() or '$__' in expression:
                raise ValueError('Invalid dashboard query')
            refs.add(ref)
            rules.append({'record': f'checkout:panel_{key}:{ref}', 'expr': expression})
        if not refs:
            raise ValueError('Dashboard panel has no queries')
    if not rules:
        raise ValueError('Dashboard has no queries')
    return {'groups': [{'name': 'checkout_dashboard_validation', 'rules': rules}]}


if __name__ == '__main__':
    path = Path(__file__).resolve().parents[1] / 'monitoring/grafana/dashboards/mall-order-chain.json'
    print(json.dumps(rules_for_dashboard(json.loads(path.read_text(encoding='utf8')))))
