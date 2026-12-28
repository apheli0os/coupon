import argparse
import os
import re
import select
import shutil
import subprocess
import sys
import zipfile
from contextlib import ExitStack

import cloud_checkout as lab
import cloud_expiry
from cloud_checkout import require


def path_schedule():
    return lab.boot_plan('target') + [('conditioning', 5, 20)] * 4 + [
        ('probe', rate, seconds) for rate in (5, 10, 20, 40, 60, 80, 120, 160, 200, 320, 500, 1000)
        for seconds in ((30,) if rate < 20 else (30, 60))]


def cold_canary_recovered(row):
    if (row['kind'] != 'single' or row['planned'] != 1 or row['paid'] != 1 or row['status'] != 'completed'
            or not row['audit_passed'] or not row['template_closed'] or row['failures'] or row['late']
            or row['dropped'] or row['missed_lag_samples'] or row['delivery_overdue_samples'] != 1):
        return False
    samples = row['admission_samples']
    if len(samples) < 4 or sum(sample['ready'] is False for sample in samples) != 1:
        return False
    if any(sample['orders'] < 0 or sample['sales'] < 0 or sample['orders'] + sample['sales'] > 1
           or not sample['covered'] for sample in samples):
        return False
    return all(sample['ready'] and sample['orders'] == sample['sales'] == 0 for sample in samples[-3:])


def parse_delivery(line):
    if line == 'unavailable':
        return None
    match = re.fullmatch(r'(-?\d+) (-?\d+) (true|false) (true|false)', line)
    require(match, 'Unexpected observer output')
    orders, sales = int(match[1]), int(match[2])
    if min(orders, sales) < 0 or match[3] != 'true':
        return None
    return dict(orders=orders, sales=sales, ready=match[4] == 'true')


def local_rule(payload, name, rate):
    limit = lab.value(payload, name + '_concurrency')
    qps = lab.value(payload, name + '_' + rate)
    require(all(v is not None and v >= 0 for v in (limit, qps)) and (limit > 0) != (qps > 0),
            'Ambiguous local admission limit')
    return dict(concurrency=limit, qps=qps)


def read_line(process, timeout):
    readable, _, _ = select.select([process.stdout], [], [], timeout)
    require(readable, 'Delivery observer timed out')
    line = process.stdout.readline()
    require(line, 'Delivery observer stopped')
    return line.strip()


def start_observer(runner):
    classes = lab.ROOT / 'mall-gateway' / 'target'
    directory = runner.directory / 'probe'
    directory.mkdir()
    with zipfile.ZipFile(classes / 'mall-gateway-1.0.0-SNAPSHOT.jar') as archive:
        for name in archive.namelist():
            if re.fullmatch(r'BOOT-INF/lib/[^/]+\.jar', name):
                with archive.open(name) as source, (directory / name.split('/')[-1]).open('xb') as dest:
                    shutil.copyfileobj(source, dest)
    cp = f"{directory}:{classes / 'classes'}:{directory}/*"
    lab.execute(['javac', '-proc:none', '-cp', cp, '-d', str(directory), 'perf/chain/CheckoutLagProbe.java'])
    probe = subprocess.Popen(['taskset', '-c', runner.servers, 'java', '-Xmx64m', '-XX:ActiveProcessorCount=1',
                              '-XX:TieredStopAtLevel=1', '-cp', cp, 'com.mall.gateway.filter.CheckoutLagProbe'],
                             cwd=directory, stdout=subprocess.PIPE, stdin=subprocess.PIPE,
                             stderr=subprocess.DEVNULL, text=True)
    runner.stack.callback(probe.stdout.close)
    runner.stack.callback(probe.stdin.close)
    runner.stack.callback(lab.stop_app, probe)
    require(read_line(probe, 20) == 'ready', 'Delivery observer did not start')
    runner.pids['observer'] = probe.pid
    return probe


class PathRunner(lab.Runner):
    def __init__(self, stack, route, experiment='checkout-paths'):
        require(experiment in ('checkout-paths', 'checkout-grace'), 'Unexpected path experiment')
        require(route in ('direct', 'gateway') and lab.SECOND_STACK == (route == 'gateway'), 'Unexpected path layout')
        super().__init__(stack, 1, 'target')
        self.direct = route == 'direct'
        self.data.update(route=route, lag_source='standalone' if self.direct else 'gateway',
                         experiment=experiment, coupon_trial=experiment == 'checkout-grace',
                         service_limits='unchanged', second_stack=lab.SECOND_STACK)
        if self.direct:
            self.ports = {k: v for k, v in lab.PORTS.items() if k != 'gateway'}
            self.data.update(identity_reuse=False, combined_quota=False, gateway_observation=False)
        self.data['services'] = sorted(self.ports)

    def schedule(self):
        return path_schedule()

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if self.data['coupon_trial'] and service == 'coupon':
            options.append('--mall.coupon.issue.delivery-grace-percent=50')
        return options

    def launch(self):
        if self.direct:
            self.phase('standalone delivery observer')
            self.observer = start_observer(self)
        super().launch()
        require(set(self.apps) == set(self.ports), 'Unexpected application set')
        seckill = lab.fetch(self.ports['seckill'], 'prometheus')
        coupon = lab.fetch(self.ports['coupon'], 'prometheus')
        self.data['observed_limits'] = {
            'buy': local_rule(seckill, 'mall_seckill_local', 'qps'),
            'claim': local_rule(coupon, 'mall_coupon_claim_local', 'limit')}
        if self.direct:
            lab.check_loopback(lab.PORTS['gateway'])

    def delivery(self):
        require(self.observer.poll() is None, 'Delivery observer exited')
        self.observer.stdin.write('read\n')
        self.observer.stdin.flush()
        return parse_delivery(read_line(self.observer, 5))

    def ready(self):
        if not self.direct:
            return super().ready()
        self.check_apps()
        require(set(self.apps) == {'order', 'coupon', 'seckill'}, 'Direct path requires exactly three applications')
        delivery = self.delivery()
        sale = lab.fetch(lab.PORTS['seckill'], 'prometheus')
        checks = dict(consumers=int(bool(delivery and delivery['ready'])),
                      healthy=lab.value(sale, 'mall_seckill_admission_backlog_healthy'),
                      protection=lab.value(sale, 'mall_seckill_kafka_durable_protection_healthy'))
        self.data['guards'] = checks
        return all(v == 1 for v in checks.values())

    def delivery_sample(self, elapsed=None):
        if not self.direct:
            gauge = lab.fetch(lab.PORTS['gateway'], 'prometheus')
            lag = lab.value(gauge, 'mall_gateway_adaptive_kafka_lag')
            sample = lab.sample_routes(gauge, elapsed) if elapsed is not None else {}
            readiness = [lab.value(gauge, 'mall_gateway_delivery_ready', f'group="{group}"')
                         for group in (lab.GROUP, 'seckill-sold-counter-group')]
            require(all(v in (0, 1) for v in readiness), 'Missing protected consumer observation')
            sales = lab.value(gauge, 'mall_gateway_delivery_lag', 'group="seckill-sold-counter-group"')
            covered = [lab.value(gauge, 'mall_gateway_delivery_covered', f'group="{group}"')
                       for group in (lab.GROUP, 'seckill-sold-counter-group')]
            require(all(v in (0, 1) for v in covered), 'Missing protected consumer coverage')
            if lag is None or lag < 0 or sales is None or sales < 0 or not all(covered):
                return None, dict(at=elapsed, covered=False)
            sample.update(ready=all(readiness), orders=lag, sales=sales, covered=True)
            return lag, sample
        metrics = self.delivery()
        if not metrics:
            return None, dict(at=elapsed, covered=False)
        return metrics['orders'], dict(at=elapsed, covered=True, **metrics)

    def gateway_counters(self):
        return {} if self.direct else super().gateway_counters()

    def driver_environment(self):
        env = super().driver_environment()
        env.update(CHECKOUT_COUPON_TRIAL=str(self.data['coupon_trial']).lower(),
                   CHECKOUT_ROUTE=self.data['route'], RUNNER_ENVIRONMENT=os.environ['RUNNER_ENVIRONMENT'],
                   RUNNER_OS=os.environ['RUNNER_OS'])
        return env

    def measure(self, index, kind, rate, seconds):
        row = self.measure_stage(index, kind, rate, seconds)
        if index != 0 or not cold_canary_recovered(row):
            return row
        self.data['cold_recheck'] = dict(original_first=row['first'], passed=False)
        self.phase('closing initial recovered canary')
        lab.until(lambda: self.closed(row), 155, 'Initial canary did not reconcile')
        row['expiry_confirmed'] = True
        require(row['verified_payments'] == 1 and row['recovery'] == dict(confirmed=1, reads=2, replay=True),
                'Missing canary payment replay')
        self.settle('recovered canary')
        repeat = self.measure_stage(len(self.schedule()), 'single', 1, 1)
        require(repeat['first'] != row['first'], 'Canary identity reused')
        self.data['cold_recheck'].update(repeated_first=repeat['first'],
                                         passed=repeat['status'] == 'completed' and not repeat['delivery_overdue_samples']
                                         and not repeat['missed_lag_samples'] and not repeat['late'] and not repeat['dropped'])
        self.save()
        return repeat

    def measure_stage(self, index, kind, rate, seconds):
        row = super().measure(index, kind, rate, seconds)
        require(set(row['mean_service_cores']) == set(self.ports), 'Unexpected measured services')
        require(row['admission_samples'], 'No delivery samples')
        row['delivery_overdue_samples'] = sum(sample.get('ready') is False for sample in row['admission_samples'])
        if self.direct:
            require('order-confirmed-pay_concurrency' not in row['delta'], 'Unexpected gateway measurement')
            lab.check_loopback(lab.PORTS['gateway'])
        return row

    def run(self):
        super().run()
        cloud_expiry.observe_returns(self)
        self.phase('checkout path reconciled')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--route', choices=('direct', 'gateway'), required=True)
    args = parser.parse_args()
    lab.check_host()
    require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch' and os.environ.get('MODE') == 'checkout-paths',
            'Requires an explicit hosted path comparison')
    with ExitStack() as stack:
        runner = PathRunner(stack, args.route, os.environ['SUITE'])
        try:
            runner.run()
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Stopped during', runner.data['phase'], type(error).__name__,
                  str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            lab.publish_summary(runner.data)


if __name__ == '__main__':
    main()
