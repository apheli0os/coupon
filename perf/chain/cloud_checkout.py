import argparse
import base64
import json
import math
import os
import platform
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from contextlib import ExitStack
from pathlib import Path

import cloud_profile as profile


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / 'target' / 'checkout-cloud.json'
TOPIC = 'seckill-kafka-durable-v1'
GROUP = 'order-kafka-durable-v1-group'
PORTS = {'order': 33183, 'seckill': 33182, 'coupon': 33181, 'gateway': 33180}
RATES = (5, 10, 20, 40, 80, 160, 320, 640)


def require(check, message):
    if not check:
        raise RuntimeError(message)


def execute(args, env=None, data=None, timeout=50):
    proc = subprocess.run(args, input=data, capture_output=True, env=env, text=True, timeout=timeout)
    if proc.returncode:
        hint = proc.stderr.strip()
        category = next((s for s in ('Too Many Requests', 'manifest unknown', 'connection refused',
                                     'out of memory', 'Access denied', 'Unknown column', 'doesn\'t exist',
                                     'not found', 'TimeoutException', 'UnknownTopicOrPartitionException') if s in hint), None)
        if args[0] in ('node', 'taskset') and re.fullmatch('[a-z0-9_]{1,64}', hint):
            category = hint
        match = re.search(r'ERROR [0-9]+ \([A-Z0-9]+\)', hint)
        if match:
            category = match.group()
        raise RuntimeError(f'{args[0]} {args[1]} exited {proc.returncode} ({category or "see phase"})')
    return proc.stdout.strip()


def until(check, timeout, description):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if check():
                return
        except (OSError, ValueError, subprocess.TimeoutExpired):
            pass
        time.sleep(1)
    raise RuntimeError(description)


def cpu_ticks():
    lines = Path('/proc/stat').read_text().splitlines()
    return {x.split()[0]: list(map(int, x.split()[1:9])) for x in lines if x.startswith('cpu')}


def busy_pct(before, after):
    loads = {}
    for cpu, a in before.items():
        b = after[cpu]
        delta = sum(b) - sum(a)
        if delta > 0:
            loads[cpu] = round(100 * (1 - (sum(b[3:5]) - sum(a[3:5])) / delta), 2)
    return loads


def broker_settings(name, node, cluster):
    return dict(CLUSTER_ID=cluster, KAFKA_NODE_ID=str(node), KAFKA_PROCESS_ROLES='broker,controller',
                KAFKA_CONTROLLER_QUORUM_VOTERS=','.join(f'{i}@{name}-{i}:9093' for i in (1, 2, 3)),
                KAFKA_LISTENERS='EXT://:9092,CONTROLLER://:9093,INTERNAL://:9094',
                KAFKA_ADVERTISED_LISTENERS=f'EXT://127.0.0.1:{33490 + node},INTERNAL://{name}-{node}:9094',
                KAFKA_LISTENER_SECURITY_PROTOCOL_MAP='EXT:PLAINTEXT,CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT',
                KAFKA_CONTROLLER_LISTENER_NAMES='CONTROLLER', KAFKA_INTER_BROKER_LISTENER_NAME='INTERNAL',
                KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR='3', KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS='8',
                KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR='3', KAFKA_TRANSACTION_STATE_LOG_MIN_ISR='2',
                KAFKA_MIN_INSYNC_REPLICAS='2', KAFKA_DEFAULT_REPLICATION_FACTOR='3', KAFKA_NUM_PARTITIONS='8',
                KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE='false', KAFKA_LOG_DIRS='/tmp/kraft-combined-logs',
                KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS='0', KAFKA_LOG_CLEANER_DEDUPE_BUFFER_SIZE='4194304',
                KAFKA_HEAP_OPTS='-Xms96m -Xmx320m -XX:ActiveProcessorCount=2', KAFKA_LOG_INDEX_SIZE_MAX_BYTES='1048576')


def stop_app(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def fetch(port, path):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}/actuator/{path}', timeout=3) as response:
        return response.read().decode()


def value(text, name, *tags):
    for line in text.splitlines():
        if line.startswith((name + '{', name + ' ')) and all(tag in line for tag in tags):
            result = float(line.split()[-1])
            return result if math.isfinite(result) else None
    return None


def compilation_flags(mode):
    require(mode in ('smoke', 'capacity', 'profile', 'payment'), 'Unexpected measurement mode')
    return ['-XX:TieredStopAtLevel=1', '-XX:CICompilerCount=1'] if mode == 'smoke' else []


def compiler_ticks(pid):
    ticks = {}
    for name in Path(f'/proc/{pid}/task').glob('*/comm'):
        try:
            if name.read_text().startswith(('C1 Compiler', 'C2 Compiler')):
                fields = name.with_name('stat').read_text().rsplit(')', 1)[1].split()
                ticks[name.parent.name] = int(fields[11]) + int(fields[12])
        except (FileNotFoundError, ProcessLookupError):
            continue
    return ticks


def flags(service, lanes):
    common = ['--spring.profiles.active=dev', '--server.address=127.0.0.1', f'--server.port={PORTS[service]}',
              '--spring.cloud.nacos.discovery.enabled=false', '--spring.cloud.nacos.config.enabled=false',
              '--spring.cloud.service-registry.auto-registration.enabled=false', '--spring.flyway.enabled=false',
              '--logging.level.root=WARN', '--mall.kafka.topic.replicas=3', '--spring.kafka.producer.acks=all',
              '--spring.kafka.producer.properties[enable.idempotence]=true',
              '--spring.datasource.hikari.minimum-idle=4',
              '--spring.datasource.hikari.maximum-pool-size=' + ('32' if service == 'order' else '16')]
    for peer in ('order', 'coupon', 'seckill'):
        common.append(f'--spring.cloud.discovery.client.simple.instances.mall-{peer}-service[0].uri=http://127.0.0.1:{PORTS[peer]}')
    if service in ('order', 'seckill'):
        common.append(f'--mall.seckill.kafka-durable.activity-partitions={lanes}')
    extra = {
        'order': ['--spring.kafka.listener.concurrency=8', '--mall.order.kafka-durable.batch-enabled=true',
                  '--mall.order.kafka-durable.batch-redis=true', '--mall.order.kafka-durable.segment-limit=16',
                  '--mall.order.payment.async-posting=true', '--mall.order.payment.merchant-batch-size=8',
                  '--mall.order.payment.merchant-bulk-sql=true', '--mall.order.payment.capture-linger-ms=1',
                  '--mall.order.payment.combined-read=true', '--mall.order.payment.combined-capture=true'],
        'coupon': [f'--mall.coupon.issue.bucket-count={lanes}'],
        'seckill': ['--mall.seckill.kafka-durable.share-queued-reads=true'],
        'gateway': ['--mall.gateway.adaptive.kafka.policy=progressive'],
    }
    return common + extra[service]


class Runner:
    def __init__(self, stack, lanes, mode):
        self.stack = stack
        self.name = 'checkout-' + secrets.token_hex(6)
        self.password = secrets.token_hex(24)
        self.data = dict(revision=os.environ['GITHUB_SHA'], cpus=os.cpu_count(), machine=platform.machine(),
                         mode='redis-kafka-durable', partitions=lanes, buckets=lanes, stages=[], passed=False)
        self.lanes = lanes
        cpus = sorted(os.sched_getaffinity(0))
        require(len(cpus) >= 3, 'Runner needs at least three logical CPUs')
        self.servers = ','.join(map(str, cpus[:-1]))
        self.client = str(cpus[-1])
        self.data['cpu_set'] = dict(client=self.client, services=self.servers)
        self.compilation = compilation_flags(mode)
        self.data.update(java='17', processors_per_service=2, workload=mode, application_compilation_flags=self.compilation)
        self.apps = {}
        self.profiling = mode in ('profile', 'payment')
        self.pids = {}
        self.sample_windows = []
        self.expected_receipts = {}
        self.directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))

    def phase(self, name):
        print(name, flush=True)
        self.data['phase'] = name
        self.save()

    def save(self):
        OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT.write_text(json.dumps(self.data, indent=2, allow_nan=False), encoding='utf8')

    def start(self, suffix, image, port, config, *args):
        alias = self.name + '-' + suffix
        env_args = [item for key in config for item in ('-e', key)]
        cmd = ['docker', 'run', '-d', '--rm', '--name', alias, '--network', self.name, '--cpuset-cpus', self.servers,
               '--log-opt', 'max-size=8m', '--log-opt', 'max-file=2', '-p', '127.0.0.1:' + port, *env_args, image, *args]
        cid = execute(cmd, os.environ | config, timeout=160)
        require(re.fullmatch('[0-9a-f]{64}', cid), 'Unexpected container identity')
        self.stack.callback(execute, ['docker', 'rm', '-f', cid])
        if self.profiling:
            self.pids[suffix] = int(execute(['docker', 'inspect', '--format', '{{.State.Pid}}', cid]))
        return alias

    def sql(self, query):
        return execute(['mysql', '--no-defaults', '--protocol=TCP', '--host=127.0.0.1', '--port=33406',
                        '--user=root', '--batch', '--skip-column-names', '--connect-timeout=4',
                        '--default-character-set=utf8mb4'], os.environ | {'MYSQL_PWD': self.password}, query)

    def dependencies(self):
        self.phase('isolated dependencies')
        execute(['docker', 'network', 'create', self.name])
        self.stack.callback(execute, ['docker', 'network', 'rm', self.name])
        self.mysql = self.start('mysql', 'mysql:8.0', '33406:3306',
                                dict(MYSQL_ROOT_PASSWORD=self.password, MYSQL_ROOT_HOST='%', TZ='Asia/Shanghai'),
                                '--default-time-zone=+08:00', '--innodb-buffer-pool-size=256M', '--sync-binlog=1',
                                '--innodb-flush-log-at-trx-commit=1', '--innodb-doublewrite=ON', '--log-bin=binlog')
        self.redis = self.start('redis', 'redis:7.2-alpine', '33479:6379', {}, 'redis-server', '--appendonly', 'yes',
                                '--appendfsync', 'everysec', '--maxmemory-policy', 'noeviction')
        cluster = base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip('=')
        for node in (1, 2, 3):
            self.start(str(node), 'apache/kafka:3.7.2', f'{33490 + node}:9092', broker_settings(self.name, node, cluster))
        self.phase('database initialization')
        def mysql_ready():
            try:
                return self.sql('SELECT 1') == '1'
            except RuntimeError:
                return False
        until(mysql_ready, 90, 'MySQL unavailable')
        self.sql((ROOT / 'sql/init.sql').read_text(encoding='utf8'))
        durability = self.sql('SELECT @@log_bin,@@sync_binlog,@@innodb_flush_log_at_trx_commit,@@innodb_doublewrite')
        require(durability in ('1\t1\t1\tON', '1\t1\t1\t1'), 'Unexpected MySQL durability')
        redis_info = execute(['docker', 'exec', self.redis, 'redis-cli', 'CONFIG', 'GET', 'appendonly', 'appendfsync']).splitlines()
        require(dict(zip(redis_info[::2], redis_info[1::2])) == {'appendonly': 'yes', 'appendfsync': 'everysec'}, 'AOF mismatch')
        self.data['durability'] = dict(mysql=durability.split(), redis='AOF everysec', acks='all', replicas=3, min_isr=2)
        self.phase('three brokers')
        def cluster_ready():
            try:
                status = execute(['docker', 'exec', self.name + '-1', '/opt/kafka/bin/kafka-broker-api-versions.sh',
                                  '--bootstrap-server', self.name + '-1:9094'], timeout=18)
                return len(re.findall(r'\(id: \d+ rack:', status)) == 3
            except RuntimeError:
                return False
        until(cluster_ready, 100, 'Kafka quorum unavailable')

    def launch(self):
        bootstrap = ','.join('127.0.0.1:' + str(port) for port in (33491, 33492, 33493))
        self.jwt = secrets.token_hex(48)
        env = dict(PATH=os.environ['PATH'], JAVA_HOME=os.environ['JAVA_HOME'], HOME=str(self.directory),
                   JWT_SECRET=self.jwt, MALL_INTERNAL_KEY=secrets.token_hex(32), MYSQL_PORT='33406', REDIS_PORT='33479',
                   DB_PASSWORD=self.password, KAFKA_BOOTSTRAP=bootstrap, SECKILL_ADMISSION_MODE=self.data['mode'],
                   GATEWAY_ADAPTIVE_KAFKA_ENABLED='true', GATEWAY_ADAPTIVE_ENABLED='true', GATEWAY_ADAPTIVE_MODE='enforce',
                   GATEWAY_ADAPTIVE_KAFKA_POLICY='progressive', GATEWAY_ADAPTIVE_KAFKA_TOPIC=TOPIC,
                   GATEWAY_ADAPTIVE_KAFKA_GROUP=GROUP)
        recording = []
        if self.profiling:
            settings = self.directory / 'checkout.jfc'
            settings.write_text(profile.PROFILE, encoding='utf8')
            recording = [f'-XX:StartFlightRecording=name=checkout,settings={settings},maxsize=64m']
        for service, port in PORTS.items():
            self.phase('starting ' + service)
            module = 'mall-gateway' if service == 'gateway' else f'mall-{service}-service'
            jar = ROOT / module / 'target' / (module + '-1.0.0-SNAPSHOT.jar')
            require(jar.is_file(), 'Missing application jar')
            work = self.directory / service
            work.mkdir()
            output = self.stack.enter_context((work / 'service.log').open('wb'))
            options = flags(service, self.lanes)
            if service == 'order' and self.profiling:
                options.append('--mall.order.db-observation.enabled=true')
            cmd = ['taskset', '-c', self.servers, 'java', *self.compilation, *recording, '-Xms128m', '-Xmx384m', '-Xss512k', '-XX:MaxDirectMemorySize=128m', '-XX:ActiveProcessorCount=2',
                   '-Duser.timezone=Asia/Shanghai', '-Dfile.encoding=UTF-8', '-Duser.home=' + str(work),
                   '-Dcsp.sentinel.log.dir=' + str(work), '-jar', str(jar), *options]
            app = subprocess.Popen(cmd, cwd=work, env=env, stdout=output, stderr=subprocess.STDOUT)
            self.apps[service] = app
            self.pids[service] = app.pid
            self.stack.callback(stop_app, app)
            def healthy():
                self.check_apps()
                return json.loads(fetch(port, 'health'))['status'] == 'UP'
            until(healthy, 100, 'Application not healthy')
        self.phase('gateway, delivery and replication guards')
        until(self.ready, 105, 'Application protection not ready')

    def check_apps(self):
        require(all(proc.poll() is None for proc in self.apps.values()), 'Application exited')

    def ready(self):
        self.check_apps()
        gw = fetch(33180, 'prometheus')
        sale = fetch(33182, 'prometheus')
        checks = dict(admitting=value(gw, 'mall_gateway_adaptive_kafka_admitting'),
                      order=value(gw, 'mall_gateway_delivery_ready', f'group="{GROUP}"'),
                      sales=value(gw, 'mall_gateway_delivery_ready', 'group="seckill-sold-counter-group"'),
                      adaptive=value(gw, 'mall_gateway_adaptive_enforcing', 'route="seckill-buy"'),
                      healthy=value(sale, 'mall_seckill_admission_backlog_healthy'),
                      protection=value(sale, 'mall_seckill_kafka_durable_protection_healthy'))
        self.data['guards'] = checks
        return all(n == 1 for n in checks.values())

    def diagnostics(self):
        errors = {}
        for file in self.directory.glob('*/service.log'):
            log = file.read_text(encoding='utf8', errors='replace')
            categories = ('Address already in use', 'already in use', 'OutOfMemoryError', 'Connection refused',
                          'unable to create native thread', 'Permission denied', 'No space left', 'port was already in use')
            errors[file.parent.name] = dict(types=list(dict.fromkeys(re.findall(r'\b[A-Za-z]+(?:Exception|Error)\b', log)))[-10:],
                                            signals=[tag for tag in categories if tag.lower() in log.lower()],
                                            exit_code=self.apps[file.parent.name].poll() if file.parent.name in self.apps else None)
        self.data['diagnostics'] = errors
        self.save()

    def counters(self):
        raw = self.sql("SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits','Innodb_row_lock_time','Innodb_data_written')")
        counts = {line.split()[0]: int(line.split()[1]) for line in raw.splitlines()}
        gateway = fetch(33180, 'prometheus')
        for route in ('seckill-buy', 'seckill-read', 'coupon-claim', 'order-confirmed-pay'):
            for reason in ('concurrency', 'backlog'):
                val = value(gateway, 'mall_gateway_adaptive_rejected_total', f'route="{route}"', f'reason="{reason}"')
                require(val is not None, 'Missing gateway rejection counter ' + route)
                counts[route + '_' + reason] = int(val)
        order = fetch(33183, 'prometheus')
        for key in ('posted', 'quarantined', 'invalid', 'failed', 'split', 'bulk_orders'):
            val = value(order, 'mall_order_payment_merchant_' + key + '_total')
            require(val is not None, 'Missing merchant counter ' + key)
            counts[key] = int(val)
        return counts

    def service_ticks(self):
        ticks = {}
        for service, process in self.apps.items():
            fields = Path(f'/proc/{process.pid}/stat').read_text().rsplit(')', 1)[1].split()
            ticks[service] = int(fields[11]) + int(fields[12])
        return ticks

    def read_timers(self):
        return {app: profile.timer_snapshot(fetch(port, 'prometheus')) for app, port in PORTS.items()}

    def driver_command(self, first, rate, seconds, step):
        return ['taskset', '-c', self.client, 'node', 'perf/chain/cloud-checkout.cjs', str(first), str(rate),
                str(seconds), step]

    def prep(self, index, first, rate, seconds):
        self.phase(f'preparing bound orders for {rate}/s')
        count = rate * seconds
        require(count <= 1600 and count % 5 == 0, 'Preparation cohort out of bounds')
        env = dict(GITHUB_ACTIONS='true', JWT_SECRET=self.jwt, PATH=os.environ['PATH'])
        prepared = json.loads(execute(self.driver_command(first, rate, seconds, 'prepare'), env, timeout=count // 5 + 110))
        require(len(prepared['rows']) == count and prepared['requests'].get('apply') == count
                and not set(prepared['requests']).intersection({'pay', 'payment_lookup'}), 'Incomplete preparation')
        self.data.setdefault('preparation', []).append(
            dict(index=index, rate=rate, prepared=count, seconds=prepared['elapsed'], requests=prepared['requests']))
        self.settle()
        activity = prepared['activity']
        require(re.fullmatch('[1-9][0-9]{0,18}', activity), 'Invalid activity')
        check = self.sql(f"""
            SELECT COUNT(*), COUNT(DISTINCT o.user_id), COUNT(DISTINCT o.coupon_id),
                IFNULL(SUM(c.order_id IS NOT NULL OR l.order_id IS NOT NULL),0)
            FROM mall_order.seckill_order o
            LEFT JOIN mall_order.local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id
            LEFT JOIN mall_order.order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id
            WHERE o.activity_id={activity} AND o.user_id BETWEEN {first} AND {first + count - 1}
                AND o.status=0 AND o.pay_amount=0.90 AND o.coupon_id IS NOT NULL
                AND o.create_time > NOW() - INTERVAL 12 MINUTE
        """)
        require(list(map(int, check.split())) == [count, count, count, 0], 'Incomplete or stale bound orders')
        return prepared

    def capture_profiles(self):
        if not self.profiling or not self.sample_windows:
            return
        source = ROOT / 'perf' / 'chain' / 'CheckoutProfile.java'
        execute(['javac', '-proc:none', '-d', str(self.directory), str(source)])
        for app, proc in self.apps.items():
            recording = self.directory / (app + '.jfr')
            execute(['jcmd', str(proc.pid), 'JFR.dump', 'name=checkout', 'filename=' + str(recording)])
            spans = [str(v) for pair in self.sample_windows for v in pair]
            output = execute(['java', '-Xmx160m', '-XX:ActiveProcessorCount=1', '-cp', str(self.directory),
                              'CheckoutProfile', str(recording), *spans], timeout=60)
            for line in output.splitlines():
                index, category, label, value = line.split('\t')
                sample = self.data['stages'][int(index)]
                sample.setdefault('jfr', {}).setdefault(app, {}).setdefault(category, {})[label] = int(value)
            self.save()

    def run_driver(self, first, rate, seconds, prepared=None):
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as payload:
            scope = 'bound-payment' if prepared is not None else 'journey'
            cmd = self.driver_command(first, rate, seconds, scope)
            if prepared is not None:
                payload.write(json.dumps(prepared).encode())
                payload.seek(0)
            if self.profiling:
                sql_before = profile.statement_snapshot(self.sql)
                timer_before = self.read_timers()
                sched_before = {app: profile.scheduler(proc.pid) for app, proc in self.apps.items()}
                core_before = profile.cpu_snapshot(self.pids)
            ticks = cpu_ticks()
            service_start = self.service_ticks()
            compilers = {k: compiler_ticks(app.pid) for k, app in self.apps.items()}
            peak_lag = 0
            unavailable = 0
            started = time.monotonic()
            env = dict(GITHUB_ACTIONS='true', JWT_SECRET=self.jwt, PATH=os.environ['PATH'])
            with subprocess.Popen(cmd, cwd=ROOT, env=env, stdin=payload, stdout=out, stderr=subprocess.PIPE, text=True) as job:
                try:
                    while job.poll() is None:
                        self.check_apps()
                        require(time.monotonic() - started < seconds + 125, 'Buyer deadline exceeded')
                        try:
                            lag = value(fetch(33180, 'prometheus'), 'mall_gateway_adaptive_kafka_lag')
                            if lag is None or lag < 0:
                                unavailable += 1
                            else:
                                peak_lag = max(peak_lag, int(lag))
                        except OSError:
                            unavailable += 1
                        time.sleep(1)
                    if job.returncode:
                        reason = job.stderr.read().strip()
                        raise RuntimeError('Driver ' + (reason if re.fullmatch('[a-z0-9_]{1,64}', reason) else 'exited'))
                finally:
                    stop_app(job)
            out.seek(0)
            result = json.load(out)
        elapsed = time.monotonic() - started
        end_ticks = cpu_ticks()
        end_services = self.service_ticks()
        end_compilers = {k: compiler_ticks(app.pid) for k, app in self.apps.items()}
        require(result['scope'] == scope and result['clock_ms'][1] > result['clock_ms'][0], 'Invalid scope or clock')
        if prepared is not None:
            require(result['activity'] == prepared['activity'] and result['template'] == prepared['template']
                    and set(result['requests']) <= {'pay', 'payment_lookup'}, 'Preparation leaked into payment window')
        if self.profiling:
            self.sample_windows.append(result.pop('clock_ms'))
            core_after = profile.cpu_snapshot(self.pids)
            result['cores'] = profile.core_delta(core_before, core_after)
            result['scheduler'] = {app: profile.schedule_delta(sched_before[app], profile.scheduler(proc.pid))
                                   for app, proc in self.apps.items()}
            timer_after = self.read_timers()
            result['timers'] = {app: profile.timer_delta(timer_before[app], timer_after[app]) for app in PORTS}
            result['sql_statements'] = profile.statement_delta(sql_before, profile.statement_snapshot(self.sql))
        result['host_cpu'] = profile.cpu_breakdown(ticks, end_ticks)
        result['mean_service_cores'] = {k: round((t - service_start[k]) / os.sysconf('SC_CLK_TCK') / elapsed, 3)
                                        for k, t in end_services.items()}
        result['observed_compiler_cpu_ms'] = {}
        for service, app in self.apps.items():
            current = end_compilers[service]
            earlier = compilers[service]
            ticks_used = sum(current[t] - earlier[t] for t in current.keys() & earlier.keys())
            result['observed_compiler_cpu_ms'][service] = (round(1000 * ticks_used / os.sysconf('SC_CLK_TCK'))
                                                           if current.keys() & earlier.keys() else None)
        result.update(lag_peak=peak_lag, missed_lag_samples=unavailable, cpu_busy_pct=busy_pct(ticks, end_ticks))
        return result

    def accounting(self, row):
        act, tpl, first, total = (row[k] for k in ('activity', 'template', 'first', 'planned'))
        require(all(re.fullmatch('[1-9][0-9]{0,18}', str(k)) for k in (act, tpl, first, total)), 'Invalid accounting identity')
        cohort = f'user_id BETWEEN {first} AND {first + total - 1}'
        fields = dict(orders=f'mall_order.seckill_order WHERE activity_id={act}',
                      charges=f'mall_order.local_channel_charge WHERE {cohort}',
                      postings=f'mall_order.order_payment_ledger WHERE {cohort}',
                      issues=f'mall_coupon.coupon_claim_issue WHERE template_id={tpl}',
                      wallet=f'mall_coupon.user_coupon WHERE template_id={tpl}',
                      settlements=f'mall_coupon.coupon_settlement WHERE template_id={tpl}',
                      records=f'mall_order.seckill_kafka_durable_record WHERE activity_id={act}')
        parts = [f'(SELECT COUNT(*) FROM {q})' for q in fields.values()]
        counts = self.sql(f"""
            SELECT {','.join(parts)}, a.sold_count, a.total_stock, t.received, t.total, t.status,
              (SELECT COALESCE(SUM(quantity),0) FROM mall_seckill.seckill_sold_contribution WHERE activity_id={act}),
              (SELECT COUNT(*) FROM mall_order.seckill_kafka_durable_quarantine)
            FROM mall_seckill.seckill_activity a JOIN mall_coupon.coupon_template t ON t.id={tpl} WHERE a.id={act}
        """)
        names = [*fields, 'sold', 'stock', 'received', 'quota', 'closed', 'contributions', 'quarantine']
        return dict(zip(names, map(int, counts.split()), strict=True))

    def audit(self, row, receipts):
        lanes, total = self.lanes, row['planned']
        expected = dict.fromkeys(('orders','charges','postings','issues','wallet','settlements','records',
                                  'sold','stock','received','quota','contributions'), total)
        expected.update(closed=2, quarantine=0)
        deadline = time.monotonic() + 35
        while True:
            counts = self.accounting(row)
            row['audit'] = counts
            if counts == expected:
                break
            if row['paid'] != total or time.monotonic() >= deadline:
                return False
            time.sleep(1)
        found = self.verified_payments(row)
        row['matched_receipts'] = len(found)
        if not match_receipts(found, receipts, total, row['first'], lanes):
            return False
        return self.inventory(row, receipts)

    def verified_payments(self, row):
        act, tpl, lanes = row['activity'], row['template'], self.lanes
        matches = self.sql(f"""
            SELECT o.user_id,o.order_id,o.coupon_id,r.kafka_partition,r.kafka_offset,
                   CONCAT(r.admission_epoch,':',r.allocation_slot,':',r.allocation_version)
            FROM mall_order.seckill_order o
            JOIN mall_order.local_channel_charge c ON c.user_id=o.user_id AND c.order_id=o.order_id
            JOIN mall_order.order_payment_ledger l ON l.user_id=o.user_id AND l.order_id=o.order_id
            JOIN mall_coupon.user_coupon w ON w.user_id=o.user_id AND w.id=o.coupon_id AND w.order_id=o.order_id
            JOIN mall_coupon.coupon_settlement s ON s.user_id=o.user_id AND s.user_coupon_id=w.id AND s.order_id=o.order_id
            JOIN mall_coupon.coupon_claim_issue i ON i.claim_id=w.id AND i.user_id=o.user_id AND i.template_id=w.template_id
            JOIN mall_order.seckill_kafka_durable_record r ON r.user_id=o.user_id AND r.order_id=o.order_id
            WHERE o.activity_id={act} AND r.activity_id=o.activity_id AND r.state='CREATED'
              AND r.request_key=i.request_key AND i.request_key=CONCAT('checkout-',{tpl},'-',o.user_id)
              AND MOD(o.user_id,{lanes})=MOD(r.allocation_slot-1,{lanes}) AND MOD(o.user_id,{lanes})=MOD(r.stock_bucket,{lanes})
              AND w.template_id={tpl} AND s.template_id={tpl} AND w.status=1 AND s.status=1
              AND o.status=1 AND o.stock_bucket=-3 AND o.event_flags=0 AND o.total_amount=1 AND o.pay_amount=0.90
              AND o.discount_amount=0.10 AND c.captured_amount=o.pay_amount AND l.captured_amount=o.pay_amount
              AND s.pay_amount=o.pay_amount AND s.discount_amount=o.discount_amount AND i.delivered_at IS NOT NULL
              AND c.next_attempt IS NULL AND c.refunded_at IS NULL AND l.refunded_at IS NULL AND l.refunded_amount=0
              AND l.state='PAID' AND l.reason='SETTLED' AND l.paid_at=c.captured_at AND o.pay_time=c.captured_at
        """)
        return [tuple(s.split('\t')) for s in matches.splitlines()]

    def inventory(self, row, receipts):
        act, tpl, lanes, total = row['activity'], row['template'], self.lanes, row['planned']
        if lanes > 1:
            rows = self.sql(f"""
                SELECT bucket_id,quota,issued,confirmed FROM mall_coupon.coupon_template_bucket
                WHERE template_id={tpl} ORDER BY bucket_id
            """)
            buckets = [list(map(int, line.split())) for line in rows.splitlines()]
            row['buckets'] = buckets
            demand = [0] * lanes
            for item in receipts:
                demand[item[0] % lanes] += 1
            if len(buckets) != lanes or sum(b[1] for b in buckets) != total or any(
                    b != [k, demand[k], demand[k], demand[k]] for k, b in enumerate(buckets)):
                return False
        prefix = 'seckill:{' + act + '}:'
        cli = ['docker', 'exec', self.redis, 'redis-cli', '--raw']
        owners = int(execute(cli + ['HLEN', prefix + 'kd:owners']))
        stock = execute(cli + ['MGET', *[prefix + 'stock:' + str(i) for i in range(16)]]).splitlines()
        row.update(owners=owners, redis_stock=stock)
        return owners == total and len(stock) == 16 and all(s == '0' for s in stock)

    def closed(self, row):
        act = row['activity']
        product = 'BENCH-' + str(row['first'])
        require(re.fullmatch(r'BENCH-5[0-9]{8}', product), 'Invalid product')
        state = self.sql(f"""
            SELECT a.status,a.sold_count,i.total_stock,i.available,q.quantity,q.closed
            FROM mall_seckill.seckill_activity a
            JOIN mall_seckill.sku_activity_allocation q ON q.activity_id=a.id
            JOIN mall_seckill.sku_inventory i ON i.product_code='{product}'
            WHERE a.id={act} AND BINARY a.product_code='{product}'
                AND BINARY q.product_code='{product}' AND BINARY i.product_code='{product}'
        """)
        row['closing_inventory'] = list(map(int, state.split()))
        if not row['closing_inventory'] or row['closing_inventory'][0] != 2:
            return False
        final = self.accounting(row)
        row['final_counts'] = final
        total, sold = row['planned'], final['sold']
        if row['closing_inventory'] != [2, sold, total, total - sold, total, 1]:
            return False
        if not (final['orders'] == final['records'] == final['contributions'] == sold <= total
                and final['received'] == final['wallet'] == final['issues'] <= total
                and final['quarantine'] == row['delta']['quarantined'] == row['delta']['invalid'] == 0):
            return False
        matched = self.verified_payments(row)
        row['verified_payments'] = len(matched)
        if not reconcile_postings(row, matched, self.expected_receipts[act]):
            return False
        return not row['audit_passed'] or final == row['audit']

    def measure(self, index, kind, rate, seconds):
        self.phase(f'{kind} {rate}/s for {seconds}s')
        until(self.ready, 30, 'Guards did not reopen')
        first_buyer = 510000000 + index * 100000
        payment_only = self.data['workload'] == 'payment' and kind == 'probe'
        prepared = self.prep(index, first_buyer, rate, seconds) if payment_only else None
        before = self.counters()
        row = self.run_driver(first_buyer, rate, seconds, prepared)
        receipts = row.pop('receipts')
        require(row['first'] == first_buyer and row['rate'] == rate and row['seconds'] == seconds
                and row['planned'] == rate * seconds, 'Unexpected buyer schedule')
        self.expected_receipts[row['activity']] = receipts
        row.update(kind=kind, audit_passed=False, expiry_confirmed=False)
        self.data['stages'].append(row)
        self.save()
        audited = self.audit(row, receipts)
        after = self.counters()
        delta = {k: after[k] - v for k, v in before.items()}
        row['delta'] = delta
        row['audit_passed'] = (audited and min(delta.values()) >= 0 and delta['posted'] == row['paid']
                               and not any(delta[k] for k in ('quarantined', 'invalid', 'failed', 'split')))
        row['status'] = 'completed' if row['audit_passed'] and not row['failures'] and row['paid'] == row['planned'] else 'incomplete'
        row['steady'] = json.loads(execute(['node', '-e',
            "const r=JSON.parse(require('node:fs').readFileSync(0));"
            "console.log(JSON.stringify(require('./perf/chain/steady-state.cjs').evaluateSteadyState(r.per_second,r)))"],
            data=json.dumps(row)))
        ss = row['steady']
        start, end = ss['from_second'], ss['to_second']
        bins = row['capture_bins']
        require(len(bins) == seconds and all(type(n) is int and n >= 0 for n in bins)
                and sum(bins) <= row['captured'] <= row['launched'], 'Capture timing mismatch')
        row['middle_captures'] = sum(bins[start:end]) if start is not None else None
        row['middle_capture_tps'] = (round(row['middle_captures'] / (end - start), 6)
                                     if start is not None and end > start else None)
        totals = row['per_second']['totals']
        require(row['paid'] == totals['total_paid'] and sum(row['requests'].values()) == totals['total_calls']
                and totals['total_arrivals'] == row['launched'] and totals['final_inflight'] == 0, 'Driver totals mismatch')
        row['including_tail_tps'] = round(row['paid'] / row['per_second']['total_seconds'], 3)
        row['window_tps'] = round(totals['window_paid'] / row['per_second']['window_seconds'], 3)
        row['window_http_qps'] = round(totals['window_calls'] / row['per_second']['window_seconds'], 3)
        print(json.dumps(dict(kind=kind, rate=rate, paid=row['paid'], failures=row['failures'], audit=row['audit'],
                              steady=row['steady'], delta=delta, lag_peak=row['lag_peak'])), flush=True)
        self.save()
        return row

    def settle(self):
        self.phase('warmup drain')
        deadline = time.monotonic() + 40
        samples = []
        consecutive = 0
        while time.monotonic() < deadline:
            before = cpu_ticks()
            time.sleep(2)
            after = cpu_ticks()
            gateway = fetch(33180, 'prometheus')
            lag = value(gateway, 'mall_gateway_adaptive_kafka_lag')
            busy = busy_pct(before, after)
            samples.append(dict(lag=lag, busy=busy))
            self.data['warmup_drain'] = samples
            consecutive = consecutive + 1 if lag == 0 and self.ready() else 0
            if consecutive >= 3:
                return
        raise RuntimeError('Warmup did not drain')

    def run(self):
        mode = self.data['workload']
        self.dependencies()
        self.launch()
        schedule = [('single', 1, 1), ('warmup', 5, 20)]
        schedule += probe_plan(mode)
        for index, step in enumerate(schedule):
            row = self.measure(index, *step)
            if row['status'] != 'completed' or row['late'] or row['dropped'] or row['missed_lag_samples']:
                break
            if row['kind'] == 'probe' and not row['steady']['eligible']:
                break
            if row['kind'] == 'warmup':
                self.settle()
        self.phase('expiry reconciliation')
        self.capture_profiles()
        verified = self.data['stages']
        deadline = time.monotonic() + 160
        while any(not row['expiry_confirmed'] for row in verified):
            self.check_apps()
            for row in verified:
                if not row['expiry_confirmed']:
                    row['expiry_confirmed'] = self.closed(row)
            self.save()
            require(time.monotonic() < deadline, 'Closed activity accounting failed')
            if not all(row['expiry_confirmed'] for row in verified):
                time.sleep(5)
        accepted = [r for r in verified if eligible(r)]
        self.data['highest_clean_input'] = max((r['rate'] for r in accepted), default=None)
        for row in verified:
            require(row['audit_passed'] or row['paid'] < row['planned'], 'Unresolved full-cohort accounting')
        self.data['passed'] = bool(accepted)
        self.save()
        require(accepted, 'No verified measurement')


def probe_plan(mode):
    if mode == 'smoke':
        return [('probe', 10, 20)]
    if mode == 'payment':
        return [('probe', n, 20) for n in (10, 20, 40, 80)]
    require(mode in ('profile', 'capacity'), 'Unknown probe mode')
    return [('probe', n, 30) for n in RATES]


def reconcile_postings(row, matched, receipts):
    final = row['final_counts']
    expected = {tuple(map(str, record)) for record in receipts}
    if not (len(expected) == len(receipts) == row['paid'] <= row['captured'] <= len(matched)
            and len(matched) == final['charges'] == final['postings'] <= final['orders']
            and len(set(matched)) == len(matched) and expected.issubset(set(matched))
            and all(len({v[i] for v in matched}) == len(matched) for i in (0, 1, 2))
            and all(row['first'] <= int(v[0]) < row['first'] + row['planned'] for v in matched)):
        return False
    row['posted_without_client_confirmation'] = len(matched) - row['paid']
    return True


def eligible(row):
    return (row['kind'] == 'probe' and row['status'] == 'completed' and row['steady']['eligible']
            and row['expiry_confirmed'] and row['audit_passed'] and row['template_closed']
            and not row['missed_lag_samples'] and row['paid'] == row['planned'] == row['verified_payments']
            and row['steady']['effective_inflight'] is not None)


def match_receipts(found, receipts, total, first, lanes):
    expected = {tuple(map(str, row)) for row in receipts}
    return (len(found) == len(expected) == len(receipts) == total and set(found) == expected
            and {int(r[0]) for r in found} == set(range(first, first + total))
            and all(len({r[i] for r in found}) == total for i in (1, 2))
            and len({(r[3], r[4]) for r in found}) == total
            and len({int(r[3]) for r in found}) == min(lanes, total)
            and len({(int(r[3]) - int(r[0]) % lanes) % 8 for r in found}) == 1)


def stage_summary(row):
    steady = row.get('steady', {})
    return dict(kind=row['kind'], scope=row.get('scope'), input=row['rate'], planned=row['planned'], launched=row['launched'],
                captured_tps=row.get('middle_capture_tps'), journey_ms=row.get('journey_ms'),
                late=row['late'], dropped=row['dropped'], posted=row.get('verified_payments'),
                paid=row['paid'], expired=row.get('expiry_confirmed', False),
                posted_without_confirmation=row.get('posted_without_client_confirmation'),
                seconds=steady.get('steady_seconds'), calls=steady.get('http_calls'), completions=steady.get('paid'),
                http_qps=steady.get('http_qps'), paid_tps=steady.get('paid_tps'),
                net=steady.get('net_backlog'), inflight=steady.get('effective_inflight'),
                p99_ms=row.get('latency_ms', {}).get('checkout', {}).get('p99'),
                cpu=row.get('cpu_busy_pct'), lag_peak=row['lag_peak'], audit=row.get('audit_passed', False),
                accepted=bool(row.get('expiry_confirmed') and 'steady' in row and eligible(row)))


def publish_summary(data):
    rows = [stage_summary(row) for row in data['stages']]
    header = ['input', 'planned', 'launched', 'paid', 'posted', 'seconds', 'http_qps', 'paid_tps', 'p99_ms', 'net', 'accepted']
    lines = ['### Checkout stages', '', '| Stage | ' + ' | '.join(header) + ' |', '| --- |' + ' ---: |' * len(header)]
    for row in rows:
        print('Checkout summary ' + json.dumps(row, allow_nan=False))
        cells = [str(row[key]) if row[key] is not None else 'n/a' for key in header]
        lines.append('| ' + row['kind'] + ' | ' + ' | '.join(cells) + ' |')
    lines += ['', 'Only reconciled probes qualify. Rates exclude the first five and last one seconds.',
              'Posted includes verified late postings. Paid counts client-confirmed orders only.']
    if os.getenv('GITHUB_STEP_SUMMARY'):
        with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a', encoding='utf8') as output:
            output.write('\n'.join(lines) + '\n')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--lanes', type=int, choices=(1, 8), required=True)
    parser.add_argument('--mode', choices=('smoke', 'capacity', 'profile', 'payment'), required=True)
    args = parser.parse_args()
    require(os.getenv('GITHUB_ACTIONS') == 'true' and os.getenv('RUNNER_OS') == 'Linux'
            and os.getenv('RUNNER_ENVIRONMENT') == 'github-hosted' and Path.cwd() == ROOT
            and not os.getenv('DOCKER_HOST'), 'Requires an isolated GitHub-hosted Ubuntu runner')
    require(shutil.which('mysql') and shutil.which('taskset'), 'Runner lacks mysql or taskset')
    require(shutil.disk_usage(ROOT).free >= 8 * 1024**3, 'Insufficient runner disk')
    with ExitStack() as stack:
        runner = Runner(stack, args.lanes, args.mode)
        try:
            runner.run()
        except Exception as error:
            runner.data['passed'] = False
            runner.diagnostics()
            print('Failure during', runner.data['phase'], type(error).__name__, str(error)[:140] if isinstance(error, RuntimeError) else '')
            sys.exit(1)
        finally:
            publish_summary(runner.data)


if __name__ == '__main__':
    main()
