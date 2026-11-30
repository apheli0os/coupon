const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { readFileSync, writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { join, resolve } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { promisify } = require('node:util');
const { stockActivity, credential, query, closeClients, gatewayRequest, state } = require('./capacity.cjs');

const run = promisify(execFile);
const token = randomUUID();
const replica = 'mall-durable-replica-' + token;
const primary = 'mall-chain-bench-redis-1';
const evidence = { started_at: new Date().toISOString(), passed: false };
const floor = Number(process.env.BENCH_FREE_GIB || 4.5);
const options = { windowsHide: true, timeout: 20000, maxBuffer: 2 ** 20 };
let created = false;
let rerouted = false;
let activity;
const ephemeral = process.argv.includes('--ephemeral');

function memory() {
  const free = freemem() / 1024 ** 3;
  evidence.minimum_free_gib = Math.min(evidence.minimum_free_gib ?? free, free);
  if (!Number.isFinite(floor) || floor < 4.5 || evidence.minimum_free_gib < floor) throw new Error('Host RAM reserve reached');
}

async function docker(...args) {
  return (await run('docker', args, options)).stdout.trim();
}

const cli = (node, ...args) => docker('exec', node, 'redis-cli', '--raw', ...args);

async function wait(read, test, name, timeout = 30000) {
  const end = Date.now() + timeout;
  do {
    memory();
    const sample = await read();
    if (test(sample)) return sample;
    await delay(250);
  } while (Date.now() < end);
  throw new Error('Timed out waiting for ' + name);
}

function app(action, port) {
  const env = { ...process.env };
  delete env.BENCH_SECKILL_REDIS_PORT;
  if (port) env.BENCH_SECKILL_REDIS_PORT = String(port);
  return run('powershell', ['-NoProfile','-ExecutionPolicy','Bypass','-File',
    join(__dirname,action + '-apps.ps1'),'seckill'], { ...options, env });
}

async function ready() {
  await wait(() => fetch('http://127.0.0.1:33182/actuator/health',{signal:AbortSignal.timeout(1000)})
    .then(r => r.json()).catch(() => null), v => v?.status === 'UP','seckill on promoted primary',90000);
}

async function drill() {
  memory();
  assert.ok(freemem() / 1024 ** 3 > floor + 0.4);
  const labels = JSON.parse(await docker('inspect','-f','{{json .Config.Labels}}',primary));
  assert.equal(labels['com.docker.compose.project'],'mall-chain-bench');
  const settings = Object.fromEntries(readFileSync(join(state,'local.env'),'ascii').trim().split(/\r?\n/).map(line => line.split('=')));
  if (settings.BENCH_COMPOSE_OWNER || labels['io.mall.chain.owner']) {
    assert.ok(settings.BENCH_COMPOSE_OWNER && settings.BENCH_COMPOSE_RUN);
    assert.equal(labels['io.mall.chain.owner'],settings.BENCH_COMPOSE_OWNER);
    assert.equal(labels['io.mall.chain.run'],settings.BENCH_COMPOSE_RUN);
  } else {
    assert.equal(resolve(labels['com.docker.compose.project.working_dir']),resolve(__dirname));
    const databaseEnv = JSON.parse(await docker('inspect','-f','{{json .Config.Env}}','mall-chain-bench-mysql-1'));
    assert.ok(settings.BENCH_DB_PASSWORD && databaseEnv.includes('MYSQL_ROOT_PASSWORD=' + settings.BENCH_DB_PASSWORD));
  }
  if (ephemeral) assert.equal(settings.BENCH_RUN_ID.replaceAll('-',''),process.env.BENCH_RUN_KEY);
  activity = String(await stockActivity(4));
  assert.match(activity,/^[1-9]\d*$/);
  const tag = 'seckill:{' + activity + '}:';
  const status = node => cli(node,'GET',tag + 'status');
  const before = await status(primary);
  assert.equal(before,'D:0:4');
  await docker('run','--pull=never','-d','--name',replica,'--label','mall.drill=' + token,
    '--network','mall-chain-bench_default','--publish','127.0.0.1::6379','--pids-limit','64','--cpus','0.5',
    '--memory','96m','--memory-swap','96m','--tmpfs','/data:rw,nosuid,nodev,size=16m,mode=1777',
    'redis:7.2-alpine','redis-server','--save','','--appendonly','no','--maxmemory','48mb',
    '--replicaof',primary,'6379');
  created = true;
  const portLine = await docker('port',replica,'6379/tcp');
  const port = Number(portLine.match(/^127\.0\.0\.1:(\d+)$/)?.[1]);
  assert.ok(Number.isInteger(port) && port > 1023 && port < 65536);
  await wait(() => status(replica),v => v === before,'initial replication');
  const user = 8500000000 + Date.now() % 100000000;
  const key = 'promotion-' + activity;
  const buy = (n,key) => gatewayRequest('/api/seckill/' + activity + '/buy',credential(n),'POST',key);
  const buyOrder = async (buyer, requestKey) => {
    const response = await buy(buyer,requestKey);
    assert.equal(response.http,200);
    assert.equal(response.json.code,0);
    assert.match(response.json.data,/^[1-9]\d{0,18}$/);
    return response.json.data;
  };
  const readReceipt = async (buyer, requestKey) => {
    const response = await gatewayRequest('/api/seckill/' + activity + '/receipt',credential(buyer),'GET',requestKey);
    assert.equal(response.http,200);
    assert.equal(response.json.code,0);
    return response.json.data;
  };
  const snapshot = () => query('SELECT i.remaining,i.revision,i.frozen,'
    + '(SELECT COUNT(*) FROM mall_seckill.seckill_admission_receipt r WHERE r.activity_id=i.activity_id AND r.active=1),'
    + '(SELECT COUNT(*) FROM mall_order.seckill_order o WHERE o.activity_id=i.activity_id),a.sold_count '
    + 'FROM mall_seckill.seckill_admission_inventory i JOIN mall_seckill.seckill_activity a ON a.id=i.activity_id WHERE i.activity_id='
    + activity).then(v => v.split(/\s+/).map(Number));
  const check = expected => value => value.join(',') === expected;
  const copiedKey = key + '-copied';
  const copied = await buyOrder(user-1,copiedKey);
  const buckets = async node => (await cli(node,'MGET',...Array.from({length:16},(_,i)=>tag+'stock:'+i))).split(/\s+/).map(Number);
  await wait(() => status(replica),value => value === 'D:1:3','first accepted projection replicated');
  const copiedBuckets = await buckets(replica);
  assert.deepEqual(copiedBuckets,await buckets(primary));
  assert.equal(copiedBuckets.length,16);
  assert.equal(copiedBuckets.reduce((sum,stock) => sum + stock,0),3);
  evidence.replicated = {activity,user:user-1,key:copiedKey,order:copied,replica:await status(replica),stock_buckets:copiedBuckets,
    sql_remaining_revision_frozen_active_orders_sold:await wait(snapshot,check('3,1,0,1,1,1'),'replicated purchase')};
  assert.equal(await cli(replica,'REPLICAOF','127.0.0.1','1'),'OK');
  await wait(() => cli(replica,'INFO','replication'),v => v.includes('master_link_status:down'),'replica link down');
  const order = await buyOrder(user,key);
  assert.notEqual(order,copied);
  evidence.before_promotion = {activity,order,primary:await status(primary),replica:await status(replica),
    sql_remaining_revision_frozen_active_orders_sold:await wait(snapshot,check('2,2,0,2,2,2'),'unreplicated purchase')};
  assert.equal(evidence.before_promotion.primary,'D:2:2');
  assert.equal(evidence.before_promotion.replica,'D:1:3');
  const fenceTime = performance.now();
  rerouted = true;
  await app('stop');
  assert.equal(await cli(replica,'REPLICAOF','NO','ONE'),'OK');
  assert.match(await cli(replica,'ROLE'),/^master/);
  await app('start',port);
  await ready();
  const copiedReceipt = await readReceipt(user-1,copiedKey);
  const recovered = await readReceipt(user,key);
  assert.equal(copiedReceipt,copied);
  assert.equal(recovered,order);
  const secondKey = key + '-next';
  const denied = await buy(user+1,secondKey);
  assert.equal(denied.json.code,2006);
  assert.equal(await buyOrder(user-1,copiedKey),copied);
  assert.equal(await buyOrder(user,key),order);
  evidence.frozen = { replicated_receipt:copiedReceipt,original_receipt:recovered,new_request_code:denied.json.code,
    sql_remaining_revision_frozen_active_orders_sold:await wait(snapshot,check('2,2,1,2,2,2'),'fail closed'),
    manual_route_restart_and_probe_ms:Math.round(performance.now()-fenceTime) };
  const repairStart = performance.now();
  const repair = await gatewayRequest('/api/seckill/admissions/' + activity + '/recover',credential(user,'ADMIN'),'POST');
  assert.equal(repair.json.code,0);
  assert.equal(await status(replica),'D:3:2');
  const next = await buyOrder(user+1,secondKey);
  const repeated = await buyOrder(user+1,secondKey);
  assert.equal(repeated,next);
  assert.equal(new Set([copied,order,next]).size,3);
  evidence.repaired = { new_order:next,reissued_order:repeated,
    stock_state:await status(replica),sql_remaining_revision_frozen_active_orders_sold:
      await wait(snapshot,check('1,4,0,3,3,3'),'recovered orders and stock'),
    stock_buckets:await buckets(replica),repair_through_new_order_visible_ms:Math.round(performance.now()-repairStart) };
  assert.equal(evidence.repaired.stock_state,'D:4:1');
  assert.deepEqual(evidence.repaired.stock_buckets,[1,...Array(15).fill(0)]);
  const orders = await query('SELECT r.user_id,CONVERT(r.request_key USING ascii),r.order_id,o.order_id,r.active '
    + 'FROM mall_seckill.seckill_admission_receipt r LEFT JOIN mall_order.seckill_order o '
    + 'ON o.order_id=r.order_id AND o.user_id=r.user_id AND o.activity_id=r.activity_id '
    + 'WHERE r.activity_id=' + activity + ' ORDER BY r.user_id');
  const matches = orders.trim().split(/\r?\n/).map(line => line.split('\t'));
  assert.deepEqual(matches,[[String(user-1),copiedKey,copied,copied,'1'],[String(user),key,order,order,'1'],
    [String(user+1),secondKey,next,next,'1']]);
  evidence.repaired.orders = matches.map(([buyer,requestKey,receiptId,orderId]) => ({user:buyer,key:requestKey,receipt:receiptId,order:orderId}));
  evidence.passed=true;
}

const monitor=setInterval(() => { const free=freemem()/1024**3;
  evidence.minimum_free_gib=Math.min(evidence.minimum_free_gib ?? free,free); },250);
drill().catch(error=>{evidence.failure=error.message; process.exitCode=1;}).finally(async()=>{
  try {
    if (rerouted && !ephemeral) {
      await app('stop');
      await app('start');
      await ready();
      if (activity) {
        const repair=await gatewayRequest('/api/seckill/admissions/'+activity+'/recover',credential(123456,'ADMIN'),'POST');
        assert.equal(repair.json.code,0);
      }
    }
  } catch (e) {evidence.restore_error=e.message; evidence.passed=false; process.exitCode=1;}
  try {
    if (created) {
      assert.equal(await docker('inspect','-f','{{ index .Config.Labels "mall.drill" }}',replica),token);
      await docker('rm','-f','-v',replica);
    }
  } catch (e) {evidence.cleanup_error=e.message; evidence.passed=false; process.exitCode=1;}
  clearInterval(monitor);
  closeClients();
  evidence.finished_at=new Date().toISOString();
  const reportName = ephemeral ? 'promotion-result.json' : 'durable-promotion-'+Date.now()+'.json';
  writeFileSync(join(state,reportName),JSON.stringify(evidence,null,2),{flag:'wx'});
  console.log(JSON.stringify(evidence));
});
