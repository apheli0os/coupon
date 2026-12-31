import os
from types import SimpleNamespace

import cloud_checkout as lab
import cloud_claims as claims
import cloud_direct_wallet as wallet
from cloud_checkout import require


SUITE = 'component-wallet-checkout'


def require_mode():
    lab.check_host()
    require(os.getenv('SUITE') == SUITE and os.getenv('GITHUB_EVENT_NAME') == 'workflow_dispatch'
            and os.getenv('CHECKOUT_SECOND_STACK') == 'false' and not lab.SECOND_STACK
            and not os.getenv('CLAIM_DIRECT') and not os.getenv('CHECKOUT_ROUTE'),
            'Protected Redis wallet checkout requires its own hosted smoke stack')


class WalletCheckout(lab.Runner):
    redis_issuance = True

    def __init__(self, stack, lanes, mode):
        require_mode()
        require(mode == 'smoke' and lanes == 1, 'Only the protected single-lane smoke schedule is supported')
        super().__init__(stack, lanes, mode)
        self.data.update(experiment=SUITE, await_delivery=True)

    def dependencies(self):
        super().dependencies()
        cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw', 'CONFIG']
        require(lab.execute([*cli, 'SET', 'appendfsync', 'always']) == 'OK'
                and lab.execute([*cli, 'GET', 'appendfsync']).splitlines() == ['appendfsync', 'always'],
                'Redis wallet requires synchronous AOF')
        self.data['durability']['redis'] = 'AOF always'
        self.sql((lab.ROOT / 'perf/chain/redis-wallet.sql').read_text(encoding='utf8'))

    def service_environment(self, service):
        env = super().service_environment(service)
        if service != 'coupon':
            return env
        return env | {k: os.environ[k] for k in ('GITHUB_ACTIONS', 'RUNNER_ENVIRONMENT')} | dict(KAFKA_CONCURRENCY='2')

    def service_options(self, service, name, port):
        options = super().service_options(service, name, port)
        if service == 'coupon':
            options[options.index('--spring.profiles.active=dev')] = '--spring.profiles.active=dev,redis-wallet-trial'
            options.extend(['--mall.coupon.redis-wallet.kafka=true', '--mall.coupon.redis-wallet.partitions=2'])
        return options

    def driver_environment(self):
        env = super().driver_environment()
        keys = ('SUITE', 'RUNNER_OS', 'RUNNER_ENVIRONMENT', 'GITHUB_EVENT_NAME')
        return env | {k: os.environ[k] for k in keys} | dict(CHECKOUT_REDIS_ISSUANCE='true')

    def ready(self):
        if not super().ready():
            return False
        payload = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        self.data['wallet_assignment'] = lab.assignments(payload, 'coupon-wallet-grant-v1-group')
        return self.data['wallet_assignment'] == [1, 1]

    def observed_coupon_counters(self, payload):
        return {'redis_' + k: lab.value(payload, 'mall_coupon_redis_wallet_total', f'operation="{k}"') or 0
                for k in wallet.QUEUE_METRICS}

    def check_wallet(self, row, receipts):
        total = row['planned']
        expected = {int(item[0]): int(item[2]) for item in receipts}
        require(len(receipts) == len(expected) == total, 'Missing original checkout identities')
        template = wallet.identity(row['template'])
        snapshot = claims.ClaimRunner.template_evidence(self, template)
        _, proof = wallet.redis_wallet_evidence(self, snapshot, template, total, expected,
                                               row['first'], total, checkout=True)
        require(proof['redis_grants'] == proof['wallet_rows'] == total and not proof['pending_grants']
                and not proof['redis_remaining'], 'Redis grants do not match the paid cohort')
        row.update(proof)

    def inventory(self, row, receipts):
        if not super().inventory(row, receipts):
            return False
        self.check_wallet(row, receipts)
        return True

    def measure(self, index, kind, rate, seconds):
        row = super().measure(index, kind, rate, seconds)
        require(row['audit_passed'] and row['template_closed'] and row['paid'] == row['planned'],
                'Unreconciled checkout for the Kafka wallet')
        wallet.verify_queue(row, True)
        require(row['delta']['redis_kafka_sent'] >= row['planned'], 'Missing wallet delivery messages')
        return row

    def closed(self, row):
        if not super().closed(row):
            return False
        self.check_wallet(row, self.expected_receipts[row['activity']])
        print('Wallet checkout verified', {key: row[key] for key in
              ('kind', 'planned', 'paid', 'verified_payments', 'redis_grants', 'wallet_rows', 'pending_grants',
               'redis_remaining', 'settlement_states', 'final_counts')}, flush=True)
        return True


if __name__ == '__main__':
    lab.run_checkout(SimpleNamespace(lanes=1, mode='smoke'), WalletCheckout)
