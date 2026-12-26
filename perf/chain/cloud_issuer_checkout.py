import argparse
import json
import sys
from contextlib import ExitStack

import cloud_checkout as lab
import cloud_claims as claims


def verify_writes(row):
    if row['audit_passed'] and row['paid']:
        lab.require(row['delta']['wallet_bound'] >= row['paid'] and row['delta']['ledger_inserts'] >= row['paid'],
                    'Paid cohort did not exercise both write paths')


class IssuerCheckout(lab.Runner):
    def __init__(self, stack, arm):
        super().__init__(stack, 8, 'warmed')
        self.data['issuer_sql'] = arm
        self.prepared = arm == 'prepared'

    def service_options(self, service, name, port):
        base = super().service_options(service, name, port)
        if service == 'coupon' and self.prepared:
            return base + ['--mall.coupon.issue.prepared-wallet=true', '--mall.coupon.issue.prepared-ledger=true']
        return base

    def counters(self):
        counts = super().counters()
        coupon = lab.fetch(lab.PORTS['coupon'], 'prometheus')
        claims.verify_admission_arm(coupon, False)
        bound = claims.verify_wallet_arm(coupon, self.prepared)
        counts.update(claims.ledger_measurements(coupon, self.data['issuer_sql']))
        if self.prepared:
            counts['wallet_bound'] = bound
        return counts

    def measure(self, index, kind, rate, seconds):
        row = super().measure(index, kind, rate, seconds)
        if self.prepared:
            verify_writes(row)
        return row

    def save(self):
        output = lab.OUTPUT.with_name('checkout-issuer-' + self.data['issuer_sql'] + '.json')
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(self.data, indent=2, allow_nan=False), encoding='utf8')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--arm', choices=('mapper', 'prepared'), required=True)
    args = parser.parse_args()
    lab.check_host()
    with ExitStack() as stack:
        runner = IssuerCheckout(stack, args.arm)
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
