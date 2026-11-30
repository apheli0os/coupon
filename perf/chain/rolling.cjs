const { spawn, execFile } = require('node:child_process');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const { basename, dirname, join, resolve } = require('node:path');
const { freemem } = require('node:os');
const { promisify } = require('node:util');
const { setTimeout: delay } = require('node:timers/promises');
const { stockActivity, credential, query, closeClients, gatewayRequest, state } = require('./capacity.cjs');

const run = promisify(execFile);
const root = resolve(__dirname, '../..');
const baseline = join(state, 'rolling-baseline');
const floor = Number(process.env.BENCH_FREE_GIB || 4.5);
const jdk = process.env.JAVA_HOME && join(process.env.JAVA_HOME, 'bin/java.exe');
const evidence = { started_at: new Date().toISOString(), passed: false };
const children = new Set();
const handles = [];
const done = [];
const abort = new AbortController();
let scratch;

async function until(read, test, timeout = 30000) {
  const deadline = Date.now() + timeout;
  do {
    abort.signal.throwIfAborted();
    const value = await read();
    if (test(value)) return value;
    await delay(250);
  } while (Date.now() < deadline);
  throw new Error('Rolling drill observation timed out');
}

async function digest(file) {
  const hash = createHash('sha256');
  for await (const chunk of fs.createReadStream(file)) hash.update(chunk);
  return hash.digest('hex');
}

function memory(headroom = 0) {
  const free = freemem() / 1024 ** 3;
  evidence.minimum_free_gib = Math.min(evidence.minimum_free_gib ?? free, free);
  if (free < floor + headroom) {
    abort.abort(new Error('Host RAM reserve reached'));
    for (const child of children) child.kill();
    throw abort.signal.reason;
  }
}

async function startLegacy(service, port, secrets) {
  memory(0.7);
  const out = fs.openSync(join(scratch, service + '.log'), 'a');
  handles.push(out);
  const jar = join(baseline, service + '.jar');
  const argumentsList = ['-Xms64m','-Xmx160m','-XX:MaxDirectMemorySize=48m','-XX:ActiveProcessorCount=2','-XX:+UseSerialGC',
    '-Duser.timezone=Asia/Shanghai','-Duser.home=' + scratch,'-Djava.io.tmpdir=' + scratch,'-Dcsp.sentinel.log.dir=' + scratch,
    '-jar',jar,'--server.address=127.0.0.1','--server.port=' + port,'--spring.profiles.active=dev',
    '--spring.cloud.nacos.discovery.enabled=false','--spring.cloud.nacos.config.enabled=false','--spring.cloud.service-registry.auto-registration.enabled=false',
    '--spring.cloud.discovery.client.simple.instances.mall-order-service[0].uri=http://127.0.0.1:33183',
    '--spring.cloud.discovery.client.simple.instances.mall-seckill-service[0].uri=http://127.0.0.1:33182',
    '--spring.kafka.listener.concurrency=1','--mall.worker-id=7','--logging.level.com.mall=warn','--spring.flyway.enabled=false'];
  if (service === 'seckill') argumentsList.push('--spring.kafka.listener.auto-startup=false');
  const child = spawn(jdk, argumentsList, { cwd: scratch, stdio: ['ignore',out,out], windowsHide: true,
    env: { ...process.env, _JAVA_OPTIONS: '', DB_PASSWORD: secrets.BENCH_DB_PASSWORD, JWT_SECRET: secrets.BENCH_JWT_SECRET,
      MALL_INTERNAL_KEY: secrets.BENCH_INTERNAL_KEY, MYSQL_PORT: '33406', REDIS_PORT: '33479', KAFKA_BOOTSTRAP: '127.0.0.1:33492' } });
  children.add(child);
  const completed = new Promise((resolve, reject) => {
    child.once('exit', resolve);
    child.once('error', reject);
  });
  done.push(completed);
  await until(async () => {
    if (child.exitCode !== null) throw new Error('Legacy ' + service + ' exited before readiness');
    return fetch('http://127.0.0.1:' + port + '/actuator/health', { signal: AbortSignal.timeout(1800) })
      .then(response => response.json()).catch(() => null);
  }, result => result?.status === 'UP', 90000);
  return async () => { child.kill(); await completed; children.delete(child); };
}

async function oldRequest(path, user, body, admin = false) {
  const response = await fetch('http://127.0.0.1:33282' + path, { method: 'POST',
    headers: { Authorization: 'Bearer ' + credential(user, admin ? 'ADMIN' : 'USER'), 'Content-Type': 'application/json' },
    body: body === null ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(12000) });
  return response.json();
}

function identity(value) {
  if (typeof value !== 'string' || !/^[1-9][0-9]{0,18}$/.test(value)) throw new Error('Expected a decimal identity string');
  return value;
}

async function replay(partition, offset, order, execute) {
  memory(0.22);
  const jar = join(root,'mall-order-service/target/mall-order-service-1.0.0-SNAPSHOT.jar');
  const args = ['-Xmx80m','-XX:+UseSerialGC','-XX:ActiveProcessorCount=2','-Dloader.main=com.mall.ops.SeckillDlqReplay',
    '-cp',jar,'org.springframework.boot.loader.launch.PropertiesLauncher','--durable',join(scratch,'client.properties'),
    partition,offset];
  if (execute) args.push('--execute',order);
  const result = await run(jdk,args,{windowsHide:true,timeout:35000,maxBuffer:1024*1024,signal:abort.signal,
    cwd:scratch,env:{ ...process.env, _JAVA_OPTIONS: '' }});
  if (!result.stdout.includes('PREVIEW') || execute !== result.stdout.includes('BROKER_ACK')) throw new Error('Unexpected replay outcome');
  return result.stdout.match(/target=([^\s]+)/)?.[1] || 'preview-only';
}

async function drill() {
  if (!jdk || !fs.existsSync(jdk) || !Number.isFinite(floor) || floor < 4.5) throw new Error('JDK and 4.5 GiB protected RAM required');
  const file = JSON.parse(fs.readFileSync(join(baseline,'manifest.json'),'utf8'));
  if (file.commit !== '83488c360776a90b3bc4730761559edb8211a335') throw new Error('Unexpected baseline');
  for (const service of ['order','seckill']) {
    if (await digest(join(baseline,service + '.jar')) !== file.sha256[service]) throw new Error('Baseline artifact hash mismatch');
  }
  evidence.baseline = file;
  const secrets = Object.fromEntries(fs.readFileSync(join(state,'local.env'),'ascii').trim().split(/\r?\n/).map(v => v.split('=')));
  if (!secrets.BENCH_RUN_ID || !secrets.BENCH_DB_PASSWORD) throw new Error('Isolated benchmark credentials required');
  scratch = fs.mkdtempSync(join(state,'rolling-'));
  fs.writeFileSync(join(scratch,'client.properties'),'bootstrap.servers=127.0.0.1:33492\n',{flag:'wx'});
  const current = identity(await stockActivity(3));
  const user = 8100000000 + Date.now() % 100000000;
  const oldProducer = await startLegacy('seckill',33282,secrets);
  const localTime = delta => new Date(Date.now() + (8 * 3600 + delta) * 1000).toISOString().slice(0,19).replace('T',' ');
  const code = 'ROLL-' + Date.now();
  const create = await oldRequest('/api/seckill/activities',user,{name:code,productCode:code,productName:'Legacy',
    seckillPrice:1,originalPrice:2,totalStock:3,startTime:localTime(-120),endTime:localTime(3600)},true);
  const legacy = identity(create.data);
  if ((await oldRequest('/api/seckill/activities/' + legacy + '/publish',user,{},true)).code !== 0) throw new Error('Old publish failed');
  const accepted = await oldRequest('/api/seckill/' + legacy + '/buy',user,null);
  const oldOrder = identity(accepted.data);
  const count = (a,o) => query("SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=" + a + " AND order_id='" + o + "'");
  await until(() => count(legacy,oldOrder), n => n === '1');
  const blocked = await oldRequest('/api/seckill/' + current + '/buy',user,null);
  if (blocked.code !== 2002) throw new Error('Unexpected legacy response for managed inventory: ' + blocked.code);
  evidence.legacy_producer = { activity:legacy, order:oldOrder, current_order_rows:1, durable_activity_rejection:blocked.code };
  await oldProducer();
  const oldConsumer = await startLegacy('order',33283,secrets);
  const oldAssignment = await until(async () => {
    const response = await fetch('http://127.0.0.1:33283/actuator/prometheus',{signal:AbortSignal.timeout(2500)});
    const lines = (await response.text()).split('\n').filter(line => line.startsWith('kafka_consumer_coordinator_assigned_partitions{'));
    const count = regex => lines.filter(line => regex.test(line)).reduce((sum,line) => sum + Number(line.split(' ').at(-1)),0);
    return { legacy:count(/client_id="consumer-order-seckill-consumer-group-\d+"/), durable:count(/client_id="consumer-order-admission-v2-group-\d+"/) };
  }, assignment => assignment.legacy > 0 && assignment.durable === 0,60000);
  evidence.legacy_consumer = oldAssignment;
  const trigger = 'rolling_failure_' + current;
  const key = 'rolling-' + current;
  let order;
  try {
    await query('USE mall_order; CREATE TRIGGER ' + trigger + ' BEFORE INSERT ON seckill_order FOR EACH ROW '
      + 'SET NEW.seckill_price=IF(NEW.activity_id=' + current + ',NULL,NEW.seckill_price)');
    const reply = await gatewayRequest('/api/seckill/' + current + '/buy', credential(user + 1),'POST',key);
    order = identity(reply.json.data);
    const log = join(state,'order.log');
    const pattern = new RegExp('DLQ-ALERT.*topic=seckill-admission-v2\\.DLQ partition=(\\d+) offset=(\\d+) orderId=' + order + '(?:\\s|$)');
    const match = await until(() => fs.readFileSync(log,'utf8').match(pattern), Boolean, 45000);
    await oldConsumer();
    await query("UPDATE mall_seckill.seckill_admission_receipt SET retry_at=TIMESTAMPADD(MINUTE,5,NOW(3)) WHERE order_id='" + order + "' AND active=1");
    await query('UPDATE mall_seckill.seckill_admission_inventory SET frozen=1 WHERE activity_id=' + current);
    await until(() => gatewayRequest('/api/seckill/' + current + '/receipt',credential(user + 1),'GET',key),
      answer => String(answer.json.data) === order, 12000);
    if (await count(current,order) !== '0') throw new Error('Frozen retry materialized an order while injection was active');
    await query('DROP TRIGGER mall_order.' + trigger);
    const preview = await replay(match[1],match[2],order,false);
    if (await count(current,order) !== '0') throw new Error('Preview changed business state');
    const first = await replay(match[1],match[2],order,true);
    const second = await replay(match[1],match[2],order,true);
    if (first === second) throw new Error('Expected two different broker offsets');
    const final = await until(() => query("SELECT (SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=" + current
      + " AND order_id='" + order + "'),i.remaining,i.frozen,r.active,(r.retry_at IS NULL),a.sold_count "
      + 'FROM mall_seckill.seckill_admission_inventory i JOIN mall_seckill.seckill_activity a ON a.id=i.activity_id '
      + "JOIN mall_seckill.seckill_admission_receipt r ON r.activity_id=i.activity_id WHERE r.order_id='" + order + "'"),
    row => row.trim().split(/\s+/).join(',') === '1,2,1,1,1,1');
    evidence.duplicate_replay = { activity:current,order,source_partition:match[1],source_offset:match[2],preview,first,second,
      final_row_stock_frozen_held_materialized_sold:final.trim().split(/\s+/).map(Number) };
    const rollback = await startLegacy('seckill',33282,secrets);
    const refused = await oldRequest('/api/seckill/' + current + '/buy',user + 2,null);
    if (refused.code !== 2002) throw new Error('Unexpected rollback response for managed inventory: ' + refused.code);
    const during = await gatewayRequest('/api/seckill/' + current + '/receipt',credential(user + 1),'GET',key);
    if (String(during.json.data) !== order) throw new Error('Original receipt unavailable during rollback');
    const legacySale = await oldRequest('/api/seckill/' + legacy + '/buy',user + 2,null);
    const legacyNumber = identity(legacySale.data);
    await until(() => count(legacy,legacyNumber), n => n === '1');
    await rollback();
    const reopen = await gatewayRequest('/api/seckill/admissions/' + current + '/recover',credential(user,'ADMIN'),'POST');
    if (reopen.json.code !== 0) throw new Error('Current release did not reopen managed inventory');
    const next = await gatewayRequest('/api/seckill/' + current + '/buy',credential(user + 2),'POST',key + '-post');
    const nextNumber = identity(next.json.data);
    await until(() => count(current,nextNumber), n => n === '1');
    const restored = await until(() => query('SELECT i.remaining,i.frozen,a.sold_count FROM mall_seckill.seckill_admission_inventory i '
      + 'JOIN mall_seckill.seckill_activity a ON a.id=i.activity_id WHERE i.activity_id=' + current),
    row => row.trim().split(/\s+/).join(',') === '1,0,2');
    evidence.rollback = {old_sale_on_legacy:legacyNumber,old_sale_on_managed_code:refused.code,current_read:order,
      current_sale_after_reopen:nextNumber,final_remaining_frozen_sold:restored.trim().split(/\s+/).map(Number)};
    await until(() => query('SELECT sold_count FROM mall_seckill.seckill_activity WHERE id=' + legacy), n => n === '2');
    const migrated = await gatewayRequest('/api/seckill/admissions/' + legacy + '/migrate',credential(user,'ADMIN'),'POST');
    if (migrated.json.code !== 0) throw new Error('Original activity owners were not migrated: ' + migrated.json.code);
    const sqlState = () => query('SELECT i.remaining, i.cutover_pending, i.frozen, a.sold_count, r.active, o.status, '
      + 'o.stock_restored, o.stock_bucket, EXISTS (SELECT 1 FROM mall_seckill.seckill_admission_receipt other '
      + 'JOIN mall_order.seckill_order kept ON kept.order_id=other.order_id AND kept.user_id=other.user_id AND kept.activity_id=other.activity_id '
      + 'WHERE other.activity_id=i.activity_id AND other.active=1 AND kept.status=0 AND kept.stock_restored=0 '
      + "AND other.user_id=" + (user + 2) + " AND other.order_id='" + legacyNumber + "') FROM mall_seckill.seckill_admission_inventory i "
      + 'JOIN mall_seckill.seckill_activity a ON a.id=i.activity_id '
      + 'JOIN mall_seckill.seckill_admission_receipt r ON r.activity_id=i.activity_id '
      + 'JOIN mall_order.seckill_order o ON o.order_id=r.order_id AND o.user_id=r.user_id AND o.activity_id=r.activity_id '
      + "WHERE i.activity_id=" + legacy + " AND r.order_id='" + oldOrder + "' AND r.user_id=" + user);
    const before = (await sqlState()).split(/\s+/).map(Number);
    if (before.length !== 9 || before.slice(0,7).join(',') !== '1,0,0,2,1,0,0' || before[8] !== 1
        || !Number.isInteger(before[7]) || before[7] < 0 || before[7] > 15) {
      throw new Error('Original legacy bucket, second owner or imported receipts did not reconcile');
    }
    const cancel = () => gatewayRequest('/api/orders/' + oldOrder + '/cancel',credential(user),'POST');
    if ((await cancel()).json.code !== 0) throw new Error('Original legacy order failed to cancel after migration');
    const after = await until(async () => (await sqlState()).split(/\s+/).map(Number),
      row => row.length === 9 && row.slice(0,7).join(',') === '2,0,0,1,0,2,1' && row[7] === before[7] && row[8] === 1);
    const retry = await cancel();
    if (retry.json.code !== 3003 || (await sqlState()).split(/\s+/).map(Number).join(',') !== after.join(',')) {
      throw new Error('A repeated cancellation changed an imported reservation');
    }
    evidence.migrated_legacy_cancellation = {activity:legacy, user, order:oldOrder, legacy_bucket:before[7],
      remaining_before:before[0], remaining_after:after[0], active_after:after[4],
      cancelled_status:after[5], stock_restored:after[6], replay_code:retry.json.code, final_sold:after[3],
      other_active_order:legacyNumber, other_user:user + 2};

  } finally {
    await query('DROP TRIGGER IF EXISTS mall_order.' + trigger);
    if (order) await query("UPDATE mall_seckill.seckill_admission_receipt SET retry_at=CURRENT_TIMESTAMP(3) WHERE order_id='" + order + "' AND retry_at IS NOT NULL");
  }
  evidence.passed = true;
}

const monitor = setInterval(() => { try { memory(); } catch { clearInterval(monitor); } },350);
drill().catch(error => { evidence.failure=error.message; process.exitCode=1; }).finally(async () => {
  clearInterval(monitor);
  for (const child of children) child.kill();
  await Promise.allSettled(done);
  for (const fd of handles) fs.closeSync(fd);
  closeClients();
  evidence.finished_at = new Date().toISOString();
  const report = join(state,process.env.BENCH_RUN_KEY ? 'rolling-result.json' : 'rolling-' + Date.now() + '.json');
  fs.writeFileSync(report,JSON.stringify(evidence,null,2),{flag:'wx'});
  if (scratch) {
    const target = fs.realpathSync(scratch);
    if (dirname(target) !== fs.realpathSync(state) || !/^rolling-[a-zA-Z0-9]+$/.test(basename(target))) {
      throw new Error('Unexpected rolling scratch directory');
    }
    fs.rmSync(target,{recursive:true,force:true});
  }
  console.log(report);
  console.log(JSON.stringify(evidence));
});
