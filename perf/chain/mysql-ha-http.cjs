const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { createHash, createHmac, randomBytes, randomUUID } = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const { performance } = require('node:perf_hooks');
const { setTimeout: delay } = require('node:timers/promises');

const user = 734121;
const fixtures = [
  { id: 'ha-http-before-a', amount: '19.27' },
  { id: 'ha-http-before-b', amount: '24.81' },
  { id: 'ha-http-retry', amount: '37.45' }
];
const repo = path.resolve(__dirname, '../..');

function orderSchema(source) {
  const statements = source.match(/^CREATE TABLE IF NOT EXISTS mall_order\.\w+\s*\([\s\S]*?^\) ENGINE=[^\n;]+;/gm) || [];
  const names = statements.map(s => s.match(/^CREATE TABLE IF NOT EXISTS mall_order\.(\w+)/)[1]);
  for (const name of ['seckill_order', 'local_channel_charge', 'order_payment_ledger', 'seckill_release_receipt']) {
    assert.ok(names.includes(name), 'Missing order schema ' + name);
  }
  return 'CREATE DATABASE mall_order CHARACTER SET utf8mb4;\n' + statements.join('\n');
}

function token(secret, owner) {
  const encode = v => Buffer.from(JSON.stringify(v)).toString('base64url');
  const now = Math.floor(Date.now() / 1000);
  const signed = encode({ alg: 'HS512', typ: 'JWT' }) + '.' + encode({ sub: String(owner), userId: owner, role: 'USER',
    username: 'ha-client', iat: now, exp: now + 900, jti: randomUUID() });
  return signed + '.' + createHmac('sha512', secret).update(signed).digest('base64url');
}

async function sha256(file) {
  const hash = createHash('sha256');
  for await (const chunk of fs.createReadStream(file)) hash.update(chunk);
  return hash.digest('hex');
}

function businessResponse(method, status, body) {
  if (status !== 200 || body?.code !== 0) throw new Error(method + ' HTTP=' + status + ' business=' + (body?.code ?? 'missing'));
  return body.data;
}

function javaExecutable(env) {
  return env.BENCH_JAVA || (env.JAVA_HOME ? path.join(env.JAVA_HOME, 'bin', 'java') : 'java');
}

function isolatedJavaEnvironment(env, scratch, { keepMysqlPassword = false } = {}) {
  return { ...Object.fromEntries(Object.entries(env).filter(([name]) =>
    !/^SPRING_|^(JDK_JAVA_OPTIONS|JAVA_TOOL_OPTIONS|_JAVA_OPTIONS|MYSQL_ROOT_PASSWORD)$/i.test(name)
    && (keepMysqlPassword || name.toUpperCase() !== 'MYSQL_PWD'))),
    TMP: scratch, TEMP: scratch, TMPDIR: scratch };
}

function javaScratchOptions(scratch) {
  return ['-Duser.home=' + scratch, '-Djava.io.tmpdir=' + scratch];
}

function stopChild(child, graceMs = 1000) {
  if (!child?.pid || child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const finish = error => {
      clearTimeout(force);
      clearTimeout(deadline);
      child.removeListener('close', closed);
      if (error) reject(error); else resolve();
    };
    const closed = () => finish();
    const force = setTimeout(() => child.kill('SIGKILL'), graceMs);
    const deadline = setTimeout(() => finish(new Error('Child ' + child.pid + ' did not stop')), graceMs * 3);
    child.once('close', closed);
    child.kill();
  });
}

function verifyBusiness(order, ledger, fixture) {
  assert.equal(order.orderId, fixture.id);
  assert.equal(Number(order.userId), user);
  assert.equal(Number(order.status), 1);
  assert.ok(order.payTime);
  assert.equal(Number(order.totalAmount), Number(fixture.amount));
  assert.equal(ledger.orderId, fixture.id);
  assert.equal(ledger.state, 'PAID');
  assert.equal(ledger.reason, 'SETTLED');
  assert.equal(Number(ledger.capturedAmount), Number(fixture.amount));
  assert.ok(ledger.refundedAmount != null);
  assert.equal(Number(ledger.refundedAmount), 0);
  assert.ok(ledger.paidAt);
}

function businessClient(options) {
  const { scratch, redisPort, orderPort, gatewayPort, kafkaPort, routerPort, signal, poll, sql, env } = options;
  const secret = randomBytes(48).toString('hex'), credential = token(secret, user);
  const dbPassword = randomBytes(24).toString('hex'), internalKey = randomBytes(32).toString('hex');
  const state = { route: 'POST /api/orders/{orderId}/pay then GET detail/payment via the original gateway',
    owner: user, backend: 'MySQL Router read-write endpoint', kafkaConsumersEnabled: false,
    attempts: [], rows: [], artifacts: {}, jvmMaxHeapMiB: { order: 160, gateway: 144 } };
  const children = [];
  let primaryPort;

  function launch(module, port, settings) {
    const home = path.join(scratch, module);
    fs.mkdirSync(home);
    const log = fs.openSync(path.join(home, 'service.log'), 'w');
    const jar = path.join(repo, module, 'target', module + '-1.0.0-SNAPSHOT.jar');
    const heap = module === 'mall-order-service' ? state.jvmMaxHeapMiB.order : state.jvmMaxHeapMiB.gateway;
    const appEnv = { ...isolatedJavaEnvironment(env, home), SERVER_ADDRESS: '127.0.0.1', MYSQL_HOST: '127.0.0.1',
      DB_URL: 'jdbc:mysql://127.0.0.1:' + routerPort + '/mall_order?useUnicode=true&characterEncoding=utf8&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&useSSL=false',
      DB_USER: 'ha_order_app', DB_PASSWORD: dbPassword, JWT_SECRET: secret, MALL_INTERNAL_KEY: internalKey,
      REDIS_HOST: '127.0.0.1', REDIS_PORT: String(redisPort), KAFKA_BOOTSTRAP: '127.0.0.1:' + kafkaPort,
      MALL_ORDER_EXPORT_DIRECTORY: path.join(home, 'exports'), GATEWAY_ADAPTIVE_KAFKA_ENABLED: 'false', FLYWAY_ENABLED: 'false' };
    try {
      const child = spawn(javaExecutable(env), ['-Xms24m', '-Xmx' + heap + 'm', '-XX:MaxMetaspaceSize=136m', '-XX:ActiveProcessorCount=2',
        '-Dio.netty.eventLoopThreads=2', '-Dreactor.netty.ioWorkerCount=2', '-Duser.timezone=Asia/Shanghai',
        ...javaScratchOptions(home), '-Dcsp.sentinel.log.dir=' + home, '-jar', jar, '--server.port=' + port,
        '--spring.cloud.nacos.discovery.enabled=false', '--spring.cloud.nacos.config.enabled=false',
        '--spring.cloud.service-registry.auto-registration.enabled=false', '--spring.main.banner-mode=off',
        '--spring.cloud.discovery.client.simple.instances.mall-order-service[0].uri=http://127.0.0.1:' + orderPort,
        '--logging.level.root=WARN', '--logging.level.org.apache.kafka=ERROR', ...settings],
      { cwd: home, windowsHide: true, env: appEnv, stdio: ['ignore', log, log] });
      const tracked = { child, module, failure: null };
      child.once('error', error => { tracked.failure = error.message; });
      children.push(tracked);
    } finally { fs.closeSync(log); }
  }

  function checkChildren() {
    for (const p of children) {
      if (p.failure || p.child.exitCode !== null || p.child.signalCode !== null) {
        const error = new Error(p.module + ' exited ' + (p.failure || p.child.exitCode || p.child.signalCode));
        error.nonRetryable = true;
        throw error;
      }
    }
  }

  async function call(method, endpoint, port = gatewayPort, auth = credential, timeout = 3200) {
    checkChildren();
    const r = await fetch('http://127.0.0.1:' + port + endpoint, { method,
      headers: { authorization: 'Bearer ' + auth }, redirect: 'error', signal: AbortSignal.any([signal, AbortSignal.timeout(timeout)]) });
    const body = await r.json().catch(() => ({}));
    return businessResponse(method, r.status, body);
  }

  async function audit(fixture, dbPort) {
    const id = fixture.id;
    const columns = 'o.order_id,o.user_id,o.status,o.total_amount,c.captured_amount,l.captured_amount,l.refunded_amount,l.state,l.reason,'
      + 'o.pay_time IS NOT NULL,l.paid_at IS NOT NULL,c.refunded_at IS NULL';
    const data = await sql(dbPort, 'SELECT ' + columns + ' FROM mall_order.seckill_order o '
      + 'JOIN mall_order.local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id '
      + 'JOIN mall_order.order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id '
      + "WHERE o.order_id='" + id + "'", 'root', 2500);
    const expected = [id, String(user), '1', fixture.amount, fixture.amount, fixture.amount, '0.00', 'PAID', 'SETTLED', '1', '1', '1'];
    assert.deepEqual(data.split('\t'), expected);
    return { id, amount: fixture.amount, orderState: 'PAID', channelRows: 1, ledgerRows: 1 };
  }

  async function checkHttp(fixture) {
    const base = '/api/orders/' + fixture.id;
    const [order, ledger] = await Promise.all([call('GET', base), call('GET', base + '/payment')]);
    verifyBusiness(order, ledger, fixture);
  }

  async function prepare(dbPort) {
    primaryPort = dbPort;
    await sql(dbPort, orderSchema(fs.readFileSync(path.join(repo, 'sql/init.sql'), 'utf8'))
      + "\nCREATE USER 'ha_order_app'@'%' IDENTIFIED BY '" + dbPassword + "';"
      + "GRANT SELECT,INSERT,UPDATE,DELETE ON mall_order.* TO 'ha_order_app'@'%'", 'root', 15000);
    for (const fixture of fixtures) {
      await sql(dbPort, 'INSERT INTO mall_order.seckill_order(order_id,user_id,product_code,product_name,seckill_price,quantity,total_amount,stock_bucket,status,create_time) '
        + "VALUES('" + fixture.id + "'," + user + ",'ha-sku','HA purchase'," + fixture.amount + ',1,' + fixture.amount + ',-2,0,NOW())');
    }
    for (const module of ['mall-order-service', 'mall-gateway']) {
      state.artifacts[module] = await sha256(path.join(repo, module, 'target', module + '-1.0.0-SNAPSHOT.jar'));
    }
    launch('mall-order-service', orderPort, ['--spring.kafka.listener.auto-startup=false', '--spring.kafka.admin.auto-create=false',
      '--spring.kafka.admin.operation-timeout=2s', '--spring.kafka.admin.close-timeout=2s',
      '--spring.kafka.producer.properties[max.block.ms]=300', '--spring.kafka.producer.properties[request.timeout.ms]=500',
      '--spring.kafka.producer.properties[delivery.timeout.ms]=1000', '--mall.order.outbox-poll-ms=600000',
      '--spring.datasource.hikari.maximum-pool-size=4', '--spring.datasource.hikari.minimum-idle=2',
      '--server.tomcat.threads.max=10', '--server.tomcat.threads.min-spare=1']);
    const path0 = '/api/orders/' + fixtures[0].id;
    await poll(async () => (await call('GET', path0, orderPort)).orderId === fixtures[0].id, 95, 'Order HTTP startup');
    launch('mall-gateway', gatewayPort, []);
    await poll(async () => (await call('GET', path0)).orderId === fixtures[0].id, 75, 'Gateway order route');
    for (const fixture of fixtures.slice(0, 2)) {
      await call('POST', '/api/orders/' + fixture.id + '/pay');
      await checkHttp(fixture);
      await audit(fixture, dbPort);
    }
    assert.equal(Number((await call('GET', '/api/orders/' + fixtures[2].id)).status), 0);
    state.preFaultConfirmed = 2;
    return state;
  }

  async function recover(start, originalUuid) {
    const fixture = fixtures[2], endpoint = '/api/orders/' + fixture.id + '/pay';
    while (performance.now() - start < 90000) {
      signal.throwIfAborted();
      checkChildren();
      try {
        await call('POST', endpoint);
        const ack = Math.round(performance.now() - start);
        state.firstAcknowledgedPostMs ??= ack;
        await checkHttp(fixture);
        const http = Math.round(performance.now() - start);
        const uuid = await sql(routerPort, 'SELECT @@server_uuid');
        assert.notEqual(uuid, originalUuid);
        await audit(fixture, routerPort);
        state.verifiedAttemptPostMs = ack;
        state.verifiedHttpReadMs = http;
        state.firstVerifiedBusinessMs = Math.round(performance.now() - start);
        state.recoveredUuid = uuid;
        return uuid;
      } catch (error) {
        if (error instanceof assert.AssertionError) throw error;
        state.attempts.push({ ms: Math.round(performance.now() - start), result: error.message.slice(0, 140) });
        await delay(220, undefined, { signal });
      }
    }
    throw new Error('Business HTTP did not recover through the original gateway');
  }

  async function verify(newPrimary) {
    assert.notEqual(newPrimary, primaryPort);
    await call('POST', '/api/orders/' + fixtures[2].id + '/pay');
    for (const f of fixtures) {
      await checkHttp(f);
      state.rows.push(await audit(f, newPrimary));
    }
    state.repeatedPostMatched = true;
    const exact = await sql(newPrimary, 'SELECT (SELECT COUNT(*) FROM mall_order.seckill_order),'
      + '(SELECT COUNT(*) FROM mall_order.local_channel_charge),(SELECT COUNT(*) FROM mall_order.order_payment_ledger)');
    assert.equal(exact, '3\t3\t3');
    state.orderChannelLedgerCounts = [3, 3, 3];
  }

  async function stop() {
    const stopped = await Promise.allSettled(children.map(({ child }) => stopChild(child)));
    const failures = stopped.filter(result => result.status === 'rejected').map(result => result.reason.message);
    if (failures.length) throw new Error(failures.join(' | '));
  }

  function diagnostics() {
    const tails = {};
    for (const { module } of children) {
      const logfile = path.join(scratch, module, 'service.log');
      const fd = fs.openSync(logfile, 'r');
      try {
        const size = fs.fstatSync(fd).size, length = Math.min(size, 10000);
        const tail = Buffer.alloc(length);
        fs.readSync(fd, tail, 0, length, size - length);
        let text = tail.toString('utf8');
        for (const value of [env.MYSQL_PWD, env.REDIS_PASSWORD, secret, credential, dbPassword, internalKey]) {
          if (value) text = text.replaceAll(value, '[redacted]');
        }
        tails[module] = text;
      } finally { fs.closeSync(fd); }
    }
    return tails;
  }

  return { prepare, recover, verify, stop, diagnostics, state };
}

module.exports = { businessClient, businessResponse, orderSchema, verifyBusiness, javaExecutable, javaScratchOptions,
  isolatedJavaEnvironment, stopChild, fixtures };
