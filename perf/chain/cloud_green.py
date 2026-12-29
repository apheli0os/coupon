import json
import os
from contextlib import ExitStack

import cloud_checkout as lab
import cloud_claims
import cloud_paths
from cloud_checkout import require


LEVELS = (0, 1, 10, 30, 100)
EVENTS = ('receipt_hit', 'already_delivered', 'credited', 'replayed', 'leased', 'rejected', 'wait_deferred',
          'disabled', 'timeout', 'receipt_fallback', 'failed', 'quarantined')


def validate_mix(row, percent):
    usage = row['green']
    calls = row['requests'].get('expedite', 0)
    require(usage['percent'] == percent and 0 <= usage['throttled'] <= usage['used'] == calls
            <= usage['selected'] <= row['launched'], 'Invalid immediate-use cohort')
    if row['launched'] == row['planned'] and row['launched'] % 100 == 0:
        require(usage['selected'] * 100 == row['launched'] * percent, 'Wrong immediate-use ratio')
    if row.get('status') == 'completed':
        for name, count in [('immediate', usage['selected']), ('ordinary', row['launched'] - usage['selected'])]:
            for stage in ('ready', 'capture'):
                require(row['latency_ms'].get(name + '_' + stage, {}).get('count', 0) == count,
                        'Incomplete latency cohort')
    delta = row['delta']
    require(not any(delta['green_' + key] for key in ('disabled', 'failed', 'quarantined')),
            'Disabled or failed priority path')
    require(delta['green_credited'] + delta['green_replayed'] <= calls
            and delta['green_receipt_hit'] <= calls, 'Unmatched priority delivery')
    if not percent:
        require(not calls and not any(delta['green_' + key] for key in EVENTS), 'Control used priority work')


class GreenCheckout(cloud_paths.PathRunner):
    def __init__(self, stack):
        super().__init__(stack, 'direct')
        self.data.update(experiment='component-green', service_limits='sentinel-disabled-unreachable-rules',
                         direct_expedite=True, primary='buyer_capture', intended_mix=LEVELS)
        self.data.update(await_delivery=False, order_notification=True, first_coupon_read_ms=400,
                         variant='pending-first', mix_rate=10)
        self.percent = 0

    def save(self):
        lab.OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        lab.OUTPUT.write_text(json.dumps(self.data, allow_nan=False), encoding='utf8')

    def schedule(self):
        return [('single', 1, 1), ('warmup', 5, 20)] + [
            ('probe', self.data['mix_rate'], 30) for _ in LEVELS]

    def service_options(self, service, name, port):
        flags = super().service_options(service, name, port)
        unlimited = cloud_claims.UNREACHABLE_LIMIT
        flags += ['--spring.cloud.sentinel.enabled=false', '--spring.cloud.sentinel.filter.enabled=false']
        if service == 'coupon':
            flags += [f'--mall.sentinel.coupon-claim-max-concurrent={unlimited}',
                      f'--mall.coupon.issue.max-inflight={unlimited}', '--mall.coupon.issue.expedite.enabled=true']
        if service == 'seckill':
            flags += [f'--mall.sentinel.seckill-max-concurrent={unlimited}', '--mall.seckill.result.await-creation=true',
                      '--mall.seckill.result.extended-wait-percent=100']
        return flags

    def launch(self):
        super().launch()
        require(self.data['observed_limits'] == {k: dict(concurrency=cloud_claims.UNREACHABLE_LIMIT, qps=0)
                                                for k in ('claim', 'buy')}, 'Limiter still reachable')

    def observed_coupon_counters(self, payload):
        counts = super().observed_coupon_counters(payload)
        for key in EVENTS:
            value = lab.value(payload, 'mall_coupon_issue_expedite_operations_total', f'outcome="{key}"')
            require(value is not None and value >= 0 and value.is_integer(), 'Missing priority counter ' + key)
            counts['green_' + key] = int(value)
        return counts

    def driver_environment(self):
        return super().driver_environment() | dict(CHECKOUT_GREEN_PERCENT=str(self.percent), CHECKOUT_GREEN_NOTIFY='true')

    def measure_stage(self, index, kind, rate, seconds):
        self.percent = LEVELS[index - 2] if 2 <= index < 2 + len(LEVELS) else (30 if kind == 'probe' else 0)
        row = super().measure_stage(index, kind, rate, seconds)
        validate_mix(row, self.percent)
        probes = [x for x in self.data['stages'] if x['kind'] == 'probe' and x['rate'] == self.data['mix_rate']]
        self.data['completed_mixes'] = [x['green']['percent'] for x in probes if x['status'] == 'completed']
        self.save()
        return row


def main():
    lab.check_host()
    require(os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch' and not lab.SECOND_STACK and
            os.getenv('MODE') == os.getenv('SUITE') == 'component-green', 'Requires explicit isolated green test')
    with ExitStack() as stack:
        runner = GreenCheckout(stack)
        try:
            runner.run()
            probes = [row for row in runner.data['stages'] if row['kind'] == 'probe']
            runner.data['complete_comparison'] = (runner.data['completed_mixes'] == list(LEVELS)
                                                  and all(lab.eligible(row) for row in probes))
            runner.data['priority_exercised'] = (runner.data['complete_comparison']
                                                 and all(row['green']['used'] > 0 for row in probes[1:]))
            runner.save()
        except Exception:
            runner.data['passed'] = False
            runner.diagnostics()
            runner.save()
            raise


if __name__ == '__main__':
    main()
