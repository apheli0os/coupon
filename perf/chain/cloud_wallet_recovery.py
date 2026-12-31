import os
import re
import time
from contextlib import ExitStack, contextmanager

import cloud_checkout as lab
import cloud_direct_wallet as trial
from cloud_checkout import require


FIRST = 807000000
MODE = 'component-wallet-restart'


def private_container(name, suffix):
    lab.check_host()
    require(os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch' and os.getenv('SUITE') == MODE
            and re.fullmatch('checkout-[0-9a-f]{12}', name) and suffix in ('1', '2', '3', 'redis'),
            'Expected an isolated wallet drill')
    image = 'redis:7.2-alpine' if suffix == 'redis' else 'apache/kafka:3.7.2'
    fields = lab.execute(['docker', 'inspect', '--format', '{{.Id}} {{.HostConfig.NetworkMode}} {{.Config.Image}}',
                          name + '-' + suffix]).split()
    require(len(fields) == 3 and re.fullmatch('[0-9a-f]{64}', fields[0]) and fields[1:] == [name, image],
            'Unexpected recovery container')
    return fields[0]


@contextmanager
def broker_outage(name):
    with ExitStack() as stack:
        for node in ('1', '2', '3'):
            cid = private_container(name, node)
            lab.execute(['docker', 'pause', cid])
            stack.callback(lab.execute, ['docker', 'unpause', cid])
        yield


def redis_identity(cid):
    output = lab.execute(['docker', 'exec', cid, 'redis-cli', '--raw', 'INFO', 'server'])
    require('run_id:' in output, 'Missing Redis process evidence')
    return next(line[7:] for line in output.splitlines() if line.startswith('run_id:'))


def restart_redis(name):
    cid = private_container(name, 'redis')
    original = redis_identity(cid)
    lab.execute(['docker', 'restart', '--timeout', '10', cid], timeout=35)
    cli = ['docker', 'exec', cid, 'redis-cli', '--raw']
    lab.until(lambda: lab.execute([*cli, 'PING']) == 'PONG', 20, 'Redis did not resume')
    require(redis_identity(cid) != original and lab.execute([*cli, 'CONFIG', 'SET', 'appendfsync', 'always']) == 'OK'
            and lab.execute([*cli, 'CONFIG', 'GET', 'appendonly']).splitlines() == ['appendonly', 'yes'],
            'Redis was not restarted with the original AOF')


def check_receipt(receipt, state):
    require(receipt and receipt.get('state') == state and receipt.get('claimId') == receipt.get('userCouponId'),
            'Unexpected recovery receipt')
    return trial.identity(receipt['claimId'])


class RecoveryTrial(trial.WalletTrial):
    def client_environment(self):
        return super().client_environment() | {'WALLET_RESTART': 'true'}

    def read(self, template, buyer, expected):
        received = self.invoke('--recovery', 'read', buyer, template)
        require(check_receipt(received, 'DELIVERED') == expected, 'Recovery changed the granted ID')

    def submit(self, template, buyer):
        return self.invoke('--recovery', 'submit', buyer, template)

    def wait_for_wallet(self, template, count):
        query = f'SELECT COUNT(*) FROM mall_coupon.user_coupon WHERE template_id={template}'
        lab.until(lambda: self.sql(query) == str(count), 40, 'Wallet did not reach its expected balance')
        self.drain_redis_wallet(template)

    def run_drill(self):
        require(not lab.SECOND_STACK and os.getenv('CHECKOUT_SECOND_STACK') == 'false'
                and os.getenv('SUITE') == MODE and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch',
                'The recovery drill requires a new isolated stack')
        self.data['variant'] = 'wallet-restart'
        self.prepare_wallet()
        require(self.data['queue_assignment'] == [1, 1], 'Expected two wallet consumers')
        self.phase('committed voucher before outage')
        template = trial.identity(self.invoke('--recovery', 'create', FIRST)['template'])
        first = check_receipt(self.submit(template, FIRST), 'PENDING')
        self.wait_for_wallet(template, 1)
        self.read(template, FIRST, first)
        self.phase('brokers paused before allocation')
        with broker_outage(self.name):
            second = check_receipt(self.submit(template, FIRST + 1), 'PENDING')
            require(first != second, 'Duplicate grant ID')
            before = self.verify_redis_template(template, 3, {FIRST: first}, FIRST, 2)
            require(before['wallet_rows'] == 1 and before['pending_grants'] == 1 and before['redis_grants'] == 2,
                    'Did not intercept a grant before its wallet transaction')
            app = self.apps['coupon']
            require(app.poll() is None and app.pid == self.pids['coupon'], 'Expected the original isolated producer')
            app.kill()
            app.wait(timeout=10)
        self.phase('restart Redis and recover the unsent grant')
        restart_redis(self.name)
        self.directory = self.directory / 'restarted'
        self.directory.mkdir()
        start = time.monotonic()
        self.start_service('coupon', 'coupon', lab.PORTS['coupon'], [])
        healthy_ms = round((time.monotonic() - start) * 1000)
        lab.until(lambda: lab.assignments(lab.fetch(lab.PORTS['coupon'], 'prometheus'),
                                          'coupon-wallet-grant-v1-group') == [1, 1], 60, 'Wallet partitions not assigned')
        assigned_ms = round((time.monotonic() - start) * 1000)
        self.wait_for_wallet(template, 2)
        self.read(template, FIRST, first)
        self.read(template, FIRST + 1, second)
        resumed_ms = round((time.monotonic() - start) * 1000)
        lab.until(self.ready, 60, 'Restarted issuer not ready')
        all_ready_ms = round((time.monotonic() - start) * 1000)
        require(check_receipt(self.submit(template, FIRST + 1), 'DELIVERED') == second, 'Replay minted a new voucher')
        unknown = self.submit(template, FIRST + 2)
        require(unknown and unknown.get('state') == 'UNKNOWN' and unknown.get('claimId') is None
                and unknown.get('userCouponId') is None, 'Old activity granted stock after a process change')
        previous = self.verify_redis_template(template, 3, {FIRST: first, FIRST + 1: second}, FIRST, 2)
        counters = self.issuer_counters(lab.fetch(lab.PORTS['coupon'], 'prometheus'))
        require(previous['wallet_rows'] == 2 and previous['redis_remaining'] == 1 and previous['pending_grants'] == 0
                and counters['redis_kafka_redrive'] == counters['redis_kafka_fetched'] == 1
                and counters['redis_wallet_inserted_rows'] == 1, 'Inconsistent grant recovery')
        self.phase('new activity with new Redis identity')
        fresh = trial.identity(self.invoke('--recovery', 'create', FIRST + 3)['template'])
        third = check_receipt(self.submit(fresh, FIRST + 3), 'PENDING')
        self.wait_for_wallet(fresh, 1)
        self.read(fresh, FIRST + 3, third)
        current = self.verify_redis_template(fresh, 3, {FIRST + 3: third}, FIRST + 3, 1)
        require(current['wallet_rows'] == 1 and current['redis_remaining'] == 2 and not current['pending_grants'],
                'Fresh allocation did not reconcile')
        self.data.update(passed=True, recovered=1, preserved=1, frozen=1, fresh=1, pending=0, resume_ms=resumed_ms,
                         healthy_ms=healthy_ms, assigned_ms=assigned_ms, all_ready_ms=all_ready_ms,
                         redrives=counters['redis_kafka_redrive'])
        self.phase('finished')
        print('Wallet recovery verified', {k: self.data[k] for k in (
            'preserved', 'recovered', 'redrives', 'frozen', 'fresh', 'pending', 'healthy_ms', 'assigned_ms',
            'resume_ms', 'all_ready_ms')})


if __name__ == '__main__':
    lab.check_host()
    with ExitStack() as resources:
        RecoveryTrial(resources, 'kafka2p').run_drill()
