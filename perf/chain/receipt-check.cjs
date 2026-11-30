const fs = require('node:fs');
const { execFileSync, spawnSync } = require('node:child_process');
const { resolve } = require('node:path');
const { audit, readJournal, maximum } = require('./receipt-audit.cjs');

const redisRead = `
local prefix = KEYS[1]
local max = tonumber(ARGV[1])
if redis.call('SCARD', prefix..'users') > max or redis.call('HLEN', prefix..'reservation:owners') > max
    or redis.call('ZCARD', prefix..'reservations:due') > max then return redis.error_reply('Oversized drill activity') end
local due = redis.call('ZRANGE', prefix..'reservations:due', 0, -1)
local reservations = {}
for i, orderId in ipairs(due) do
  reservations[i] = redis.call('HMGET', prefix..'reservation:'..orderId, 'state', 'user', 'bucket')
end
local receipts = {}
for i, request in ipairs(cjson.decode(ARGV[2])) do
  receipts[i] = redis.call('GET', prefix..'request:'..request[1]..':'..request[2])
end
local buckets = {}
for n=0,15 do buckets[n+1] = redis.call('GET', prefix..'stock:'..n) end
return {buckets, redis.call('SMEMBERS', prefix..'users'), redis.call('HGETALL', prefix..'reservation:owners'),
    due, reservations, receipts, redis.call('GET', prefix..'status')}`;

function capture(journal) {
  const state = require('./state-path.cjs');
  const config = fs.readFileSync(resolve(state, 'local.env'), 'ascii').split(/\r?\n/);
  const secret = config.find(line => line.startsWith('BENCH_DB_PASSWORD='));
  if (!secret) throw new Error('Missing isolated benchmark database credential');
  const options = { timeout: 15000, windowsHide: true, encoding: 'utf8', maxBuffer: 4 * 1024 ** 2 };
  const activityId = journal.activityId;
  const limit = maximum + 1;
  const startedAt = new Date().toISOString();
  function mysql(sql) {
    return execFileSync(process.env.BENCH_MYSQL_CLI || 'mysql', ['--host=127.0.0.1', '--port=33406', '--user=root',
      '--batch', '--skip-column-names', '--connect-timeout=2', '-e', sql], { ...options,
      env: { ...process.env, MYSQL_PWD: secret.slice('BENCH_DB_PASSWORD='.length) } });
  }
  const ledgerExists = mysql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='mall_seckill' "
    + "AND table_name IN ('seckill_admission_inventory','seckill_admission_receipt')").trim() === '2';
  const ledgerSql = "; SELECT 'inventory',remaining,revision,frozen FROM mall_seckill.seckill_admission_inventory WHERE activity_id=" + activityId
    + "; SELECT 'receipt',order_id,user_id,HEX(request_key),active,(retry_at IS NOT NULL) "
    + 'FROM mall_seckill.seckill_admission_receipt WHERE activity_id=' + activityId + ' LIMIT ' + limit;
  const sql = 'SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ; START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY; '
    + "SELECT 'activity', total_stock FROM mall_seckill.seckill_activity WHERE id=" + activityId
    + "; SELECT 'order',order_id,user_id,status,quantity,stock_restored,stock_bucket FROM mall_order.seckill_order WHERE activity_id="
    + activityId + ' LIMIT ' + limit + "; SELECT 'release',order_id,user_id,reason FROM mall_order.seckill_release_receipt WHERE activity_id="
    + activityId + ' LIMIT ' + limit + (ledgerExists ? ledgerSql : '') + '; COMMIT';
  const output = mysql(sql);
  const orders = [];
  const releases = [];
  const ledger = [];
  let inventory;
  let stock;
  for (const row of output.trim().split(/\r?\n/)) {
    const [type, ...fields] = row.split('\t');
    if (type === 'activity') stock = Number(fields[0]);
    else if (type === 'release') releases.push(fields);
    else if (type === 'order') orders.push([...fields.slice(0, 2), ...fields.slice(2).map(Number)]);
    else if (type === 'inventory') inventory = { remaining: Number(fields[0]), revision: fields[1], frozen: fields[2] === '1' };
    else if (type === 'receipt') ledger.push({ orderId: fields[0], userId: fields[1],
      requestKey: fields[2] === 'NULL' ? null : Buffer.from(fields[2], 'hex').toString('ascii'),
      active: fields[3] === '1', pending: fields[4] === '1' });
    else throw new Error('Unexpected database row');
  }
  if (stock !== journal.stock || [orders, releases, ledger].some(rows => rows.length > maximum)) throw new Error('Invalid or oversized drill database cohort');
  return { activityId, stock, startedAt, orders, releases, inventory, ledger, ...captureRedis('mall-chain-bench-redis-1', journal),
    finishedAt: new Date().toISOString() };
}

function captureRedis(container, journal) {
  const activityId = journal.activityId;
  const response = spawnSync('docker', ['exec', '-i', container, 'redis-cli',
    '-2', '--json', '-x', 'EVAL_RO', redisRead, '1', 'seckill:{' + activityId + '}:', String(maximum)],
    { timeout: 15000, windowsHide: true, encoding: 'utf8', maxBuffer: 4 * 1024 ** 2,
      input: JSON.stringify(journal.attempts.map(a => [a.userId, a.requestId])) });
  if (response.error) throw response.error;
  if (response.status !== 0) throw new Error('Redis drill read failed: ' + response.stderr.trim().slice(0, 300));
  const reply = JSON.parse(response.stdout);
  if (!Array.isArray(reply) || reply.length !== 7) throw new Error('Redis rejected read-only drill snapshot');
  const [buckets, users, ownerPairs, due, reservations, receipts, projection] = reply;
  if (receipts.length !== journal.attempts.length || reservations.length !== due.length || ownerPairs.length % 2) throw new Error('Incomplete Redis snapshot');
  const owners = {};
  for (let i = 0; i < ownerPairs.length; i += 2) owners[ownerPairs[i]] = ownerPairs[i + 1];
  return { buckets: buckets.map(value => value != null && /^\d+$/.test(value) ? Number(value) : null), users, owners, due, projection,
    reservations: Object.fromEntries(due.map((orderId, n) => [orderId, reservations[n]])),
    receipts: Object.fromEntries(journal.attempts.map((attempt, n) => [attempt.requestId, receipts[n]])) };
}

module.exports = { capture, captureRedis };

if (require.main === module) {
  try {
    const args = process.argv.slice(2);
    const live = args.length === 3 && args[1] === '--capture';
    if (!live && (args.length !== 2 || args[1].startsWith('--'))) throw new Error('Usage: node receipt-check.cjs JOURNAL [--capture] SNAPSHOT.json');
    const journal = readJournal(args[0]);
    const file = args.at(-1);
    let snapshot;
    if (live) {
      snapshot = capture(journal);
      fs.writeFileSync(file, JSON.stringify(snapshot, null, 2), { flag: 'wx' });
    } else {
      if (fs.statSync(file).size > 4 * 1024 ** 2) throw new Error('Oversized snapshot');
      snapshot = JSON.parse(fs.readFileSync(file, 'utf8'));
    }
    const report = audit(journal, snapshot);
    console.log(JSON.stringify(report, null, 2));
    if (report.findings.length) process.exitCode = 2;
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
