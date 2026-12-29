import json
import os
import time
from contextlib import ExitStack
from pathlib import Path

import cloud_checkout as lab
import cloud_claims as claims
import cloud_issuer_threads as threads
from cloud_checkout import require


RATES = (100, 400, 1000, 1600, 2000, 2500, 3000, 4000)


def classify(row):
    complete = (row['audited'] and not row['failures'] and not row['stop']
                and row['planned'] == row['launched'] == row['accepted'] == row['delivered']
                and row['peak'] < row['client_limit'] and row['delay_ms'] <= 100)
    row['half_second'] = bool(complete and claims.burst_qualified(row))
    row['flow_complete'] = False
    if not complete:
        return False
    n = row['seconds']
    middle = [item for item in row['timeline'] if 5 <= item['second'] < n-1]
    require([item['second'] for item in middle] == list(range(5, n-1)), 'Incomplete confirmation timeline')
    admitted = sum(item['sent'] for item in middle)
    confirmed = sum(item['credited'] for item in middle)
    require(sum(x['sent'] for x in row['timeline']) == row['launched']
            and sum(x['credited'] for x in row['timeline']) == row['delivered']
            and confirmed == row['window_deliveries'], 'Inconsistent completion timeline')
    row['middle_sent'] = admitted
    streak = longest = 0
    for item in middle:
        streak = streak+1 if item['sent'] > item['credited'] else 0
        longest = max(streak, longest)
    net = admitted-confirmed
    row['net_increase'] = net
    row['growth_streak'] = longest
    row['flow_complete'] = not (net > 0 and (longest >= 3 or net > admitted * 0.05)) and row['tail_ms'] <= 1000
    return row['flow_complete']


def validate_pool(row, expected):
    pool = row['writes']['pool']
    require(pool['requested'] == expected and 0 <= pool['setup_ms'] <= 30000
            and all(type(pool[key]) is int and pool[key] >= 0 for key in
                    ('used', 'expired', 'unused', 'reused', 'cold', 'free')), 'Invalid connection evidence')
    require(pool['used'] + pool['unused'] + pool['expired'] == expected
            and pool['cold'] + pool['used'] == row['writes']['connections']['fresh']['count']
            and pool['reused'] == row['writes']['connections']['reused']['count']
            and pool['cold'] + pool['used'] + pool['reused'] == row['writes']['observed'],
            'Unexplained sockets in issuer measurement')


class Envelope(threads.ThreadExperiment):
    def driver_environment(self):
        env = super().driver_environment()
        if self.data.get('pool_pair'):
            env['CLAIM_PRELOAD_PAIR'] = 'true'
        if self.data.get('preload_ladder'):
            env['CLAIM_PRELOAD_LADDER'] = 'true'
        return env

    def stage(self, kind, rate, seconds):
        qualified = super().stage(kind, rate, seconds)
        if self.data.get('preload_ladder') and rate >= 1000:
            row = self.data['stages'][-1]
            validate_pool(row, 256)
            if qualified:
                require(row['writes']['pool']['used'] > 0, 'No preconnected socket used')
        return qualified

    def pool_comparison(self):
        self.stage('conditioning', 400, 30)
        control = self.data['stages'][-1]
        require(classify(control), 'Incomplete pool conditioning')
        planned = (0, 256, 256, 0)
        for reserve in planned:
            self.stage('probe', 1600, 30)
            row = self.data['stages'][-1]
            validate_pool(row, reserve)
            flow = classify(row)
            self.save()
            if not flow:
                break
        probes = self.data['stages'][2:]
        complete = len(probes) == len(planned) and all(r['flow_complete'] for r in probes)
        self.data['comparison_complete'] = complete
        self.capture_profiles()
        self.data['passed'] = complete and all(r['writes']['pool']['used'] > 0 for r in probes[1:3])
        self.phase('finished')
        require(self.data['passed'], 'Unfinished pool comparison')

    def save(self):
        lab.OUTPUT.parent.mkdir(exist_ok=True, parents=True)
        lab.OUTPUT.write_text(json.dumps(self.data, allow_nan=False), encoding='utf8')

    def probe(self, rate, seconds):
        kind = 'probe' if seconds == 30 else 'repeat'
        self.measure_direct(kind, rate, seconds)
        row = self.data['stages'][-1]
        result = classify(row)
        if result:
            claims.verify_lock_work(row, self.lock_plan, self.data['buckets'])
            require(row['delta']['fetch_batches'] > 0 and row['delta']['fetch_records'] >= row['delivered'],
                    'Missing verified consumer path')
        self.save()
        return result

    def run(self):
        lab.check_host()
        require(os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch'
                and os.environ.get('MODE') == 'component-issuer' and not lab.SECOND_STACK
                and os.environ.get('SUITE') in ('component-issuer', 'component-pools', 'component-preload'),
                'Direct hosted issuer only')
        ephemeral = tuple(map(int, Path('/proc/sys/net/ipv4/ip_local_port_range').read_text().split()))
        lab.check_lab_ports(lab.LAB_PORTS, ephemeral, lab.check_loopback)
        self.data['pool_pair'] = os.environ['SUITE'] == 'component-pools'
        self.data['preload_ladder'] = os.environ['SUITE'] == 'component-preload'
        self.dependencies()
        self.launch()
        self.stage('warmup', 10, 60)
        warm = self.data['stages'][0]
        require(warm['audited'] and not warm['stop'] and warm['planned'] == warm['delivered'], 'Warmup failed')
        if self.data['pool_pair']:
            self.pool_comparison()
            return
        self.data.update(flow_repeated=None, sla_repeated=None, flow_peak=None, sla_peak=None)
        self.data['steady_rechecks'] = 0
        for rate in RATES:
            qualified = self.probe(rate, 30)
            last = self.data['stages'][-1]
            if (not qualified and last['half_second'] and 0 < last['net_increase'] <= last['middle_sent'] * 0.05
                    and last['tail_ms'] <= 1000 and self.data['steady_rechecks'] < 2):
                self.data['steady_rechecks'] += 1
                time.sleep(6)
                qualified = self.probe(rate, 30)
            if not qualified:
                self.data['boundary'] = rate
                break
            self.data['flow_peak'] = rate
            meets = self.data['stages'][-1]['half_second']
            if meets:
                self.data['sla_peak'] = rate
            if rate in (2000, 3000, 4000):
                if not self.probe(rate, 60):
                    self.data['boundary'] = rate
                    break
                self.data['flow_repeated'] = rate
                if meets and self.data['stages'][-1]['half_second']:
                    self.data['sla_repeated'] = rate
        self.capture_profiles()
        self.data['passed'] = bool(self.data['flow_peak'])
        self.phase('finished')
        require(self.data['passed'], 'No complete flow window')


if __name__ == '__main__':
    with ExitStack() as stack:
        runner = Envelope(stack, 256, pacing='tick', fast_batch=64)
        threads.configure_target(runner, 4000, 12)
        runner.data.update(variant='issuer-envelope', scope='capacity-diagnostic')
        try:
            runner.run()
        except Exception:
            runner.data['passed'] = False
            runner.diagnostics()
            runner.save()
            raise
