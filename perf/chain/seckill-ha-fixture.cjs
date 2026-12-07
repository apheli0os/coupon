const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { createHash, createHmac, randomBytes } = require('node:crypto');
const fs = require('node:fs');
const { join, resolve } = require('node:path');
const { availableParallelism, totalmem } = require('node:os');
const { redisConfig } = require('./seckill-ha-score.cjs');
const { portConflict, windowsListenerPids } = require('./seckill-ha-ports.cjs');
const { orderSchema, javaExecutable, javaScratchOptions, isolatedJavaEnvironment, stopChild } = require('./mysql-ha-http.cjs');

const repo = resolve(__dirname, '../..');
const logging = ['--log-driver=local', '--log-opt', 'max-size=256k', '--log-opt', 'max-file=1', '--log-opt', 'compress=false'];
const durableTopic = 'seckill-admission-v2';
const createdTopic = 'seckill-created-v2';
const dlqTopic = durableTopic + '.DLQ';
const durableGroup = 'order-admission-v2-group';

function fixtureToken(secret, runId, user, role, now = Math.floor(Date.now() / 1000)) {
  const encode = value => Buffer.from(JSON.stringify(value)).toString('base64url');
  const pieces = encode({ alg: 'HS512' }) + '.' + encode({
    sub: String(user), userId: user, username: 'w2-buyer', role, iat: now, exp: now + 3600, jti: `${runId}-${user}-${role}`
  });
  return pieces + '.' + createHmac('sha512', secret).update(pieces).digest('base64url');
}

function fixture(options, state) {
  const { id, label, scratch, ports, releasePort, sql, routerPort, poll, docker, run, signal, env, redact, phase, saveVolume } = options;
  const [redisPort, kafkaPort, orderPort, seckillA, seckillB, gatewayA, gatewayB] = ports;
  const [redis, kafka] = ['redis', 'kafka'].map(name => id + '-' + name);
  const mysqlSocketMs = Number(env.BENCH_W2_MYSQL_SOCKET_MS || 2400);
  assert.ok(Number.isInteger(mysqlSocketMs) && mysqlSocketMs >= 500 && mysqlSocketMs <= 10000, 'Invalid W2 JDBC socket timeout');
  const secret = randomBytes(48).toString('hex');
  const internal = randomBytes(32).toString('hex');
  const workers = [];
  const kafkaCommand = (tool, ...args) => docker(['exec', '-e', 'KAFKA_HEAP_OPTS=-Xmx96m', kafka,
    '/opt/kafka/bin/kafka-' + tool + '.sh', ...args], { timeout: 12000 });
  const kafkaBroker = ['--bootstrap-server', '127.0.0.1:' + kafkaPort];
  const redisCommand = (...args) => docker(['exec', redis, 'sh', '-c',
    'REDISCLI_AUTH="$REDIS_PASSWORD" exec redis-cli "$@"', 'redis-cli', ...args]);
  const overrides = ['--spring.cloud.nacos.discovery.enabled=false', '--spring.cloud.nacos.config.enabled=false',
    '--spring.cloud.service-registry.auto-registration.enabled=false', '--spring.main.banner-mode=off',
    '--logging.level.root=WARN', '--logging.level.org.apache.kafka=ERROR',
    '--spring.cloud.discovery.client.simple.instances.mall-order-service[0].uri=http://127.0.0.1:' + orderPort];

  async function call(method, path, { target = 'A', user, key, body, admin = false, port, timeout = 3200, nonce } = {}) {
    const headers = { authorization: 'Bearer ' + fixtureToken(secret, id, user, admin ? 'ADMIN' : 'USER') };
    if (key) headers['Idempotency-Key'] = key;
    if (nonce) headers['X-W2-Fault-Nonce'] = nonce;
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    const url = 'http://127.0.0.1:' + (port ?? (target === 'A' ? gatewayA : gatewayB)) + path;
    const reply = await fetch(url, { method, headers, body: body === undefined ? undefined : JSON.stringify(body),
      redirect: 'error', signal: AbortSignal.any([signal, AbortSignal.timeout(timeout)]) });
    const json = await reply.json().catch(() => null);
    return { http: reply.status, code: json?.code ?? null, data: json?.data ?? null };
  }

  async function infrastructure() {
    for (const [name, image, path, args] of [
      [redis, 'redis:7.2-alpine', '/data', [
        '-p', '127.0.0.1:' + redisPort + ':6379', '--memory=80m', '--memory-swap=80m', '--cpus=0.5',
        '-e', 'REDIS_PASSWORD', 'redis:7.2-alpine', 'sh', '-c',
        'umask 077; printf "requirepass %s\\n" "$REDIS_PASSWORD" > /tmp/drill.conf && ' +
        'exec redis-server /tmp/drill.conf --save "300 100" --appendonly yes --appendfsync everysec ' +
        '--auto-aof-rewrite-min-size 16mb --auto-aof-rewrite-percentage 100 --maxmemory 32mb --maxmemory-policy noeviction']],
      [kafka, 'apache/kafka:3.7.2', '/tmp/kraft-combined-logs', [
        '-p', '127.0.0.1:' + kafkaPort + ':' + kafkaPort, '--memory=760m', '--memory-swap=760m', '--cpus=2', '--user=0:0',
        ...Object.entries({
          KAFKA_NODE_ID: 1, KAFKA_PROCESS_ROLES: 'broker,controller', KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:9093',
          KAFKA_LISTENERS: 'PLAINTEXT://:' + kafkaPort + ',CONTROLLER://:9093', KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://127.0.0.1:' + kafkaPort,
          KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER', KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs',
          KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1, KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1, KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1,
          KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0, KAFKA_HEAP_OPTS: '-Xms128m -Xmx288m', KAFKA_LOG_RETENTION_BYTES: 4194304,
          KAFKA_LOG_SEGMENT_BYTES: 4194304, KAFKA_LOG_RETENTION_HOURS: 1
        }).flatMap(([key, value]) => ['-e', key + '=' + value]), 'apache/kafka:3.7.2']]
    ]) {
      const imageId = await docker(['image', 'inspect', '-f', '{{.Id}}', image]);
      const container = await docker(['create', '--pull=never', '--name', name, '--label', label, '--restart=no',
        '--pids-limit=180', '--mount', 'type=volume,target=' + path, ...logging, ...args]);
      assert.match(container, /^[a-f0-9]{64}$/);
      const mounts = JSON.parse(await docker(['inspect', '-f', '{{json .Mounts}}', container]));
      const volume = mounts.find(m => m.Destination === path);
      assert.ok(volume?.Type === 'volume' && volume.RW);
      assert.match(volume.Name, /^[a-f0-9]{64}$/);
      saveVolume(name, volume.Name);
      state.storage[name === redis ? 'redis' : 'kafka'] = { image, imageId, volume: volume.Name, path, peakKiB: 0 };
      await releasePort(name === redis ? redisPort : kafkaPort);
      await docker(['start', container]);
    }
    await poll(() => redisCommand('PING').then(v => v === 'PONG'), 25, 'Redis');
    state.storage.redis.config = JSON.parse(await redisCommand('--json', 'CONFIG', 'GET', ...Object.keys(redisConfig)));
    assert.deepEqual(state.storage.redis.config, redisConfig);
    await poll(async () => (await kafkaCommand('broker-api-versions', ...kafkaBroker)).includes('id: 1'), 55, 'Kafka broker');
  }

  async function sampleStorage() {
    for (const [key, name, limit] of [['redis', redis, 48 * 1024], ['kafka', kafka, 160 * 1024]]) {
      const storage = state.storage[key];
      const size = Number((await docker(['exec', name, 'du', '-sk', storage.path])).split(/\s+/)[0]);
      assert.ok(Number.isSafeInteger(size) && size > 0 && size < limit, key + ' volume exceeded its budget');
      storage.peakKiB = Math.max(storage.peakKiB, size);
    }
    for (const worker of workers) assert.ok(fs.fstatSync(worker.log).size <= 4 * 1024 * 1024, worker.name + ' log budget');
  }

  async function schema(port) {
    const source = fs.readFileSync(join(repo, 'sql/init.sql'), 'utf8');
    const seckill = source.match(/^CREATE TABLE IF NOT EXISTS mall_seckill\.\w+\s*\([\s\S]*?^\) ENGINE=[^\n;]+;/gm);
    assert.ok(seckill?.some(row => row.includes('.seckill_admission_receipt')));
    assert.ok(seckill.some(row => row.includes('.seckill_admission_inventory')));
    const grant = user => "CREATE USER '" + user + "'@'%' IDENTIFIED BY '" + env.MYSQL_PWD + "'; ";
    const privileges = 'GRANT SELECT,INSERT,UPDATE,DELETE ON ';
    await sql(port, orderSchema(source) + '\nCREATE DATABASE mall_seckill CHARACTER SET utf8mb4;\n' + seckill.join('\n') +
      '\nINSERT INTO mall_order.coupon_experiment_slot(slot_id) VALUES(1); ' +
      grant('w2_seckill_a') + privileges + "mall_seckill.* TO 'w2_seckill_a'@'%'; " +
      grant('w2_seckill_b') + privileges + "mall_seckill.* TO 'w2_seckill_b'@'%'; " +
      grant('w2_order') + privileges + "mall_order.* TO 'w2_order'@'%'", 'root', 25000);
  }

  async function launch(name, module, port, db, options) {
    const home = join(scratch, name);
    fs.mkdirSync(home);
    const jar = join(repo, module, 'target', module + '-1.0.0-SNAPSHOT.jar');
    if (!state.artifacts[module]) {
      const hash = createHash('sha256');
      for await (const chunk of fs.createReadStream(jar)) hash.update(chunk);
      state.artifacts[module] = hash.digest('hex');
    }
    const appEnv = { ...isolatedJavaEnvironment(env, home), JWT_SECRET: secret, MALL_INTERNAL_KEY: internal,
      REDIS_HOST: '127.0.0.1', REDIS_PORT: String(redisPort), KAFKA_BOOTSTRAP: '127.0.0.1:' + kafkaPort, FLYWAY_ENABLED: 'false',
      MALL_ORDER_EXPORT_DIRECTORY: join(home, 'exports'), GATEWAY_ADAPTIVE_ENABLED: 'true', GATEWAY_ADAPTIVE_KAFKA_ENABLED: 'true',
      GATEWAY_ADAPTIVE_KAFKA_TOPIC: durableTopic, GATEWAY_ADAPTIVE_KAFKA_GROUP: durableGroup,
      ...(db ? { DB_USER: db.user, DB_PASSWORD: env.MYSQL_PWD,
        DB_URL: 'jdbc:mysql://127.0.0.1:' + routerPort + '/' + db.schema +
          '?serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false&connectTimeout=900&socketTimeout=' + mysqlSocketMs } : {})
    };
    const log = fs.openSync(join(home, 'service.log'), 'ax');
    await releasePort(port);
    const child = spawn(javaExecutable(env), ['-Xms32m', '-Xmx192m', '-XX:MaxMetaspaceSize=160m', '-XX:ActiveProcessorCount=2',
      '-Dio.netty.eventLoopThreads=2', '-Dreactor.netty.ioWorkerCount=2', '-Duser.timezone=Asia/Shanghai', ...javaScratchOptions(home),
      '-Dcsp.sentinel.log.dir=' + home, '-jar', jar, '--server.address=127.0.0.1', '--server.port=' + port, ...overrides, ...options],
    { cwd: home, windowsHide: true, env: appEnv, stdio: ['ignore', log, log] });
    const worker = { name, port, child, log, home };
    workers.push(worker);
    child.on('error', error => { worker.error = error; });
  }

  function checkWorkers() {
    for (const w of workers) {
      if (w.error || w.child.exitCode !== null || w.child.signalCode !== null) {
        const log = fs.readFileSync(join(w.home, 'service.log'), 'utf8');
        const error = portConflict(log) ? new Error(w.name + ' port ' + w.port + ' already in use') :
          new Error(w.name + ' exited: ' + (w.error ?? w.child.exitCode ?? w.child.signalCode));
        error.nonRetryable = true;
        throw error;
      }
    }
  }

  async function ready(port, name) {
    await poll(async () => {
      checkWorkers();
      const r = await fetch('http://127.0.0.1:' + port + '/actuator/health', { signal: AbortSignal.any([signal, AbortSignal.timeout(800)]) });
      return r.ok && (await r.json()).status === 'UP';
    }, 95, name + ' health');
    if (process.platform === 'win32') {
      const worker = workers.find(item => item.port === port);
      const listeners = windowsListenerPids(await run('netstat', ['-ano'], { maxText: 256 * 1024 }), port);
      if (listeners.length && !listeners.includes(worker.child.pid)) {
        throw new Error(name + ' port ' + port + ' already in use by another process');
      }
      assert.ok(listeners.length, name + ' health response was not backed by a loopback listener');
    }
  }

  async function gatewayGuard(port) {
    return poll(async () => {
      const url = 'http://127.0.0.1:' + port + '/actuator/metrics/mall.gateway.adaptive.kafka.admitting';
      const reply = await fetch(url, { signal: AbortSignal.any([signal, AbortSignal.timeout(900)]) });
      if (!reply.ok) return false;
      const body = await reply.json();
      return body.measurements?.some(row => row.statistic === 'VALUE' && row.value === 1) && body;
    }, 25, 'Active gateway Kafka admission guard');
  }

  function effectivePoolSettings() {
    return Object.fromEntries(workers.filter(w => ['seckill-a', 'seckill-b', 'order'].includes(w.name)).map(w => {
      const log = fs.readFileSync(join(w.home, 'service.log'), 'utf8');
      const get = property => log.match(new RegExp(`\\b${property}\\.+(\\S+)`))?.[1];
      const url = get('jdbcUrl');
      const observed = { acquireMs: Number(get('connectionTimeout')), validationMs: Number(get('validationTimeout')),
        maxPool: Number(get('maximumPoolSize')), connectMs: Number(url?.match(/[?&]connectTimeout=(\d+)/)?.[1]),
        socketMs: Number(url?.match(/[?&]socketTimeout=(\d+)/)?.[1]) };
      assert.deepEqual(observed, { acquireMs: 1650, validationMs: 500, maxPool: 7, connectMs: 900, socketMs: mysqlSocketMs },
        w.name + ' effective Hikari/Connector-J startup settings');
      return [w.name, observed];
    }));
  }

  async function prepare(port) {
    state.java = await run(javaExecutable(env), ['-version'], { combine: true });
    assert.match(state.java, /version "17(?:\.|")/);
    state.git = await run('git', ['-C', repo, 'rev-parse', 'HEAD']);
    state.host = { node: process.version, logicalCpuAvailable: availableParallelism(), systemMemoryGiB: totalmem() / 2 ** 30,
      faultDomains: 1, loopbackOnly: true, tls: false };
    state.sqlSeedSha256 = createHash('sha256').update(fs.readFileSync(join(repo, 'sql/init.sql'))).digest('hex');
    state.drillFiles = Object.fromEntries(['mysql-ha.cjs', 'seckill-ha.cjs', 'seckill-ha-fixture.cjs', 'seckill-ha-ports.cjs', 'seckill-ha-score.cjs', 'seckill-ha.ps1']
      .map(name => [name, createHash('sha256').update(fs.readFileSync(join(__dirname, name))).digest('hex')]));
    phase('provisioning persistent Redis and Kafka');
    await infrastructure();
    await schema(port);
    const db = ['--spring.datasource.hikari.connection-timeout=1650', '--spring.datasource.hikari.validation-timeout=500',
      '--spring.datasource.hikari.maximum-pool-size=7', '--spring.datasource.hikari.minimum-idle=2',
      '--logging.level.com.zaxxer.hikari.HikariConfig=DEBUG',
      '--spring.kafka.listener.concurrency=2', '--mall.kafka.topic.partitions=4', '--server.tomcat.threads.max=20',
      '--server.tomcat.threads.min-spare=2'];
    const seckill = [...db, '--mall.seckill.admission.mode=sql-durable'];
    phase('starting real order, two seckill and two gateway JVMs');
    await launch('order', 'mall-order-service', orderPort, { user: 'w2_order', schema: 'mall_order' }, [
      ...db, '--spring.cloud.discovery.client.simple.instances.mall-seckill-service[0].uri=http://127.0.0.1:' + seckillA,
      '--spring.cloud.discovery.client.simple.instances.mall-seckill-service[1].uri=http://127.0.0.1:' + seckillB
    ]);
    await launch('seckill-a', 'mall-seckill-service', seckillA, { user: 'w2_seckill_a', schema: 'mall_seckill' },
      [...seckill, '--mall.worker-id=2']);
    await launch('seckill-b', 'mall-seckill-service', seckillB, { user: 'w2_seckill_b', schema: 'mall_seckill' },
      [...seckill, '--mall.worker-id=6']);
    await Promise.all([ready(orderPort, 'order'), ready(seckillA, 'seckill-a'), ready(seckillB, 'seckill-b')]);
    state.effectivePoolSettings = effectivePoolSettings();
    for (const [name, gateway, app] of [['gateway-a', gatewayA, seckillA], ['gateway-b', gatewayB, seckillB]]) {
      await launch(name, 'mall-gateway', gateway, null, [
        '--spring.cloud.discovery.client.simple.instances.mall-seckill-service[0].uri=http://127.0.0.1:' + app,
        '--mall.gateway.adaptive.kafka.enabled=true', '--mall.gateway.adaptive.kafka.topic=' + durableTopic,
        '--mall.gateway.adaptive.kafka.group=' + durableGroup
      ]);
    }
    await Promise.all([ready(gatewayA, 'gateway-a'), ready(gatewayB, 'gateway-b')]);
    state.topology = { mysql: 3, kafkaBrokers: 1, redisNodes: 1, gateways: { A: gatewayA, B: gatewayB },
      seckill: { A: { port: seckillA, sqlUser: 'w2_seckill_a' }, B: { port: seckillB, sqlUser: 'w2_seckill_b' } },
      orderPort, orderAdmissionCallbackPorts: [seckillA, seckillB] };
    state.serviceLimits = { jvmHeapMiB: 192, hikariPool: 7, hikariAcquireMs: 1650, mysqlConnectMs: 900, mysqlSocketMs };
    state.gatewayFlowControl = { adaptiveAdmission: true, kafkaBacklogGuard: true, kafkaTopic: durableTopic,
      consumerGroup: durableGroup, redisRateLimiter: 'application default', circuitBreaker: 'application default' };
    state.gatewayFlowControl.initialGuardSamples = await Promise.all([gatewayGuard(gatewayA), gatewayGuard(gatewayB)]);
    state.kafkaTopics = await kafkaCommand('topics', ...kafkaBroker, '--describe', '--topic', 'seckill-(admission|created)-v2(\\.DLQ)?');
    for (const topic of [durableTopic, createdTopic, dlqTopic]) assert.ok(state.kafkaTopics.includes(topic));
    await sampleStorage();
  }

  async function createActivity(name, stock, quotaShards, { startSeconds = -60, endSeconds = 7200, publish = true } = {}) {
    const stamp = (seconds) => new Date(Date.now() + (8 * 3600 + seconds) * 1000).toISOString().slice(0, 19).replace('T', ' ');
    const user = name === 'load' ? 500002 : 500001;
    const productCode = 'W2-' + name;
    const created = await call('POST', '/api/seckill/activities', { user, admin: true,
      body: { name: 'W2 ' + name, productCode, productName: 'W2 item', seckillPrice: 1,
        originalPrice: 10, totalStock: stock, startTime: stamp(startSeconds), endTime: stamp(endSeconds),
        ...(quotaShards === undefined ? {} : { quotaShards }) } });
    assert.equal(created.code, 0, 'Create activity ' + JSON.stringify(created));
    const id = String(created.data);
    assert.match(id, /^\d{1,19}$/);
    if (publish) {
      const published = await call('POST', '/api/seckill/activities/' + id + '/publish', { user, admin: true, body: {} });
      assert.equal(published.code, 0, 'Publish activity ' + JSON.stringify(published));
    }
    return { id, name, stock, productCode };
  }

  async function kafkaEvidence() {
    const endOffsets = await kafkaCommand('get-offsets', ...kafkaBroker, '--topic', 'seckill-(admission|created)-v2(\\.DLQ)?');
    const rows = endOffsets.split(/\r?\n/).map(line => line.split(':')).filter(row => row.length === 3);
    const offsets = topic => rows.filter(row => row[0] === topic);
    for (const topic of [durableTopic, createdTopic, dlqTopic]) {
      assert.equal(offsets(topic).length, 4, 'Missing Kafka partition offsets for ' + topic);
      assert.ok(offsets(topic).every(row => /^\d+$/.test(row[2])));
    }
    const totals = Object.fromEntries([durableTopic, createdTopic, dlqTopic].map(topic =>
      [topic, offsets(topic).reduce((sum, row) => sum + Number(row[2]), 0)]));
    return { rows, totals };
  }

  async function poolEvidence() {
    const workersWithSql = [['order', orderPort], ['seckill-a', seckillA], ['seckill-b', seckillB]];
    const metrics = ['hikaricp.connections.timeout', 'hikaricp.connections.pending'];
    const readings = await Promise.all(workersWithSql.flatMap(([service, port]) => metrics.map(async metric => {
      try {
        const reply = await fetch(`http://127.0.0.1:${port}/actuator/metrics/${metric}`, {
          signal: AbortSignal.any([signal, AbortSignal.timeout(750)])
        });
        return { service, metric, http: reply.status, measurements: reply.ok ? (await reply.json()).measurements : null };
      } catch (error) { return { service, metric, error: error.cause?.code ?? error.name }; }
    })));
    return readings;
  }

  function diagnostics() {
    return Object.fromEntries(workers.map(({ name, home }) => {
      const path = join(home, 'service.log');
      const fd = fs.openSync(path, 'r');
      try {
        const size = fs.fstatSync(fd).size;
        const tail = Buffer.alloc(Math.min(size, 7000));
        fs.readSync(fd, tail, 0, tail.length, size - tail.length);
        return [name, redact(tail.toString('utf8')).replaceAll(secret, '[redacted]').replaceAll(internal, '[redacted]')];
      } finally { fs.closeSync(fd); }
    }));
  }

  async function stop() {
    const outcomes = await Promise.allSettled(workers.map(w => stopChild(w.child).finally(() => fs.closeSync(w.log))));
    const failures = outcomes.filter(row => row.status === 'rejected');
    if (failures.length) throw new AggregateError(failures.map(row => row.reason), 'Could not stop all JVMs');
  }

  return { prepare, call, createActivity, sampleStorage, kafkaEvidence, poolEvidence, checkWorkers, diagnostics, stop, gatewayA, redisCommand, routerPort };
}

module.exports = { fixture, fixtureToken, durableTopic, createdTopic, dlqTopic };
