const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { createHash, randomBytes } = require('node:crypto');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const state = require('./state-path.cjs');

const activity = process.argv[2];
const run = process.env.BENCH_RUN_KEY;
assert.match(activity ?? '', /^[1-9]\d{0,18}$/);
assert.match(run ?? '', /^[0-9a-f]{32}$/);
const settings = Object.fromEntries(readFileSync(join(state, 'local.env'), 'ascii').trim().split(/\r?\n/)
  .map(line => line.split('=')));
assert.equal(settings.BENCH_RUN_ID.replaceAll('-', ''), run);
const rootPassword = settings.BENCH_DB_PASSWORD;
const appPassword = randomBytes(24).toString('hex');
const app = 'bench_proc_' + run.slice(0, 12);
const account = "'" + app + "'@'%'";
const routine = 'mall_stage_seckill_admission_v1';
const digest = text => createHash('sha256').update(text).digest('hex');

function sql(input, user = 'root', expectedError) {
  const result = spawnSync(process.env.BENCH_MYSQL_CLI ?? 'mysql',
    ['--no-defaults', '--host=127.0.0.1', '--port=33406', '--database=mall_seckill', '--user=' + user,
      '--batch', '--raw', '--skip-column-names', '--default-character-set=utf8mb4', '--connect-timeout=3'],
    { input, encoding: 'utf8', windowsHide: true, timeout: 12000,
      env: { ...process.env, MYSQL_PWD: user === 'root' ? rootPassword : appPassword } });
  if (result.error) throw result.error;
  const error = result.stderr.replaceAll(appPassword, '[redacted]').replaceAll(rootPassword, '[redacted]');
  if (expectedError) {
    assert.notEqual(result.status, 0);
    assert.match(error, expectedError);
    return Number(error.match(/ERROR (\d+)/)[1]);
  }
  if (result.status !== 0) throw new Error('Temporary database verification failed: ' + error);
  return result.stdout.trim();
}

function snapshot() {
  return digest(sql('SELECT * FROM seckill_admission_inventory WHERE activity_id=' + activity + ';'
    + 'SELECT * FROM seckill_activity WHERE id=' + activity + ';'
    + 'SELECT s.* FROM sku_inventory s WHERE s.product_code=' + code + ';'
    + 'SELECT * FROM seckill_admission_receipt WHERE activity_id=' + activity + ' ORDER BY order_id;'));
}

function lookupTable(node) {
  if (!node || typeof node !== 'object') return;
  if (node.table_name === 's') return node;
  return Object.values(node).map(lookupTable).find(Boolean);
}

const [version, databaseCollation, serverCollation] = sql('SELECT VERSION(),@@collation_database,@@collation_server;').split('\t');
const columnCollations = Object.fromEntries(sql("SELECT TABLE_NAME,COLLATION_NAME FROM information_schema.columns "
  + "WHERE TABLE_SCHEMA='mall_seckill' AND TABLE_NAME IN ('sku_inventory','seckill_activity') AND COLUMN_NAME='product_code';")
  .split(/\r?\n/).map(line => line.split('\t')));
assert.equal(Object.keys(columnCollations).length, 2);
const [charset, parameterCollation] = sql("SELECT CHARACTER_SET_NAME,COLLATION_NAME FROM information_schema.parameters "
  + "WHERE SPECIFIC_SCHEMA='mall_seckill' AND SPECIFIC_NAME='" + routine + "' AND PARAMETER_NAME='p_code';").split('\t');
assert.match(charset, /^[a-z0-9_]+$/i);
assert.match(parameterCollation, /^[a-z0-9_]+$/i);
const security = sql("SELECT SECURITY_TYPE FROM information_schema.routines WHERE ROUTINE_SCHEMA='mall_seckill' AND ROUTINE_NAME='" + routine + "';");
assert.equal(security, 'INVOKER');
const [remaining, revision, codeHex] = sql('SELECT i.remaining,i.revision,HEX(a.product_code) FROM seckill_admission_inventory i '
  + 'JOIN seckill_activity a ON a.id=i.activity_id WHERE i.activity_id=' + activity + ';').split('\t');
assert.match(codeHex, /^(?:[0-9A-F]{2})+$/);
assert.ok(Number(remaining) > 0);
const code = "CONVERT(X'" + codeHex + "' USING " + charset + ') COLLATE ' + parameterCollation;
const plan = lookupTable(JSON.parse(sql('EXPLAIN FORMAT=JSON SELECT s.merchant_id,s.verified FROM sku_inventory s WHERE s.product_code=' + code + ';')));
assert.equal(plan?.key, 'PRIMARY', 'Expected a PRIMARY lookup for the SKU predicate');
const before = snapshot();
const definition = digest(sql('SHOW CREATE PROCEDURE ' + routine + ';'));
const migration = readFileSync(join(__dirname, '../../mall-seckill-service/src/main/resources/db/migration/V8__stage_seckill_admission_v1.sql'), 'utf8');
sql(migration);
assert.equal(digest(sql('SHOW CREATE PROCEDURE ' + routine + ';')), definition);
assert.equal(snapshot(), before);

const order = '8' + Date.now() + '001';
const userId = '8' + Date.now() + '002';
const call = 'CALL ' + routine + '(' + activity + ',' + userId + ",'probe','" + order + "'," + code + ",'{}');";
sql('CREATE USER ' + account + " IDENTIFIED BY '" + appPassword + "';");
try {
  const permissions = {};
  sql('GRANT SELECT ON mall_seckill.sku_inventory TO ' + account + ';');
  permissions.before_execute = sql('START TRANSACTION;' + call + 'ROLLBACK;', app, /ERROR 1370\b/);
  sql('GRANT EXECUTE ON PROCEDURE mall_seckill.' + routine + ' TO ' + account + ';'
    + 'REVOKE SELECT ON mall_seckill.sku_inventory FROM ' + account + ';');
  permissions.execute_only = sql('START TRANSACTION;' + call + 'ROLLBACK;', app, /ERROR (1142|1143)\b/);
  sql('GRANT SELECT,UPDATE(remaining,revision) ON mall_seckill.seckill_admission_inventory TO ' + account + ';'
    + 'GRANT SELECT,INSERT ON mall_seckill.seckill_admission_receipt TO ' + account + ';'
    + 'GRANT SELECT ON mall_seckill.seckill_activity TO ' + account + ';'
    + 'GRANT SELECT ON mall_seckill.sku_inventory TO ' + account + ';');
  const output = sql('START TRANSACTION;' + call
    + "SELECT 'staged_probe',i.remaining,i.revision,(SELECT COUNT(*) FROM seckill_admission_receipt WHERE order_id='" + order + "') "
    + 'FROM seckill_admission_inventory i WHERE i.activity_id=' + activity + '; ROLLBACK;', app);
  const staged = output.split(/\r?\n/).find(line => line.startsWith('staged_probe\t'))?.split('\t').slice(1);
  assert.deepEqual(staged, [String(Number(remaining) - 1), String(BigInt(revision) + 1n), '1']);
  assert.equal(snapshot(), before);
  console.log(JSON.stringify({ mysql_version: version, database_collation: databaseCollation, server_collation: serverCollation,
    column_collations: columnCollations, sku_parameter_collation: parameterCollation, sku_lookup_key: plan.key,
    sku_lookup_access: plan.access_type, routine_security: security, permission_errors: permissions,
    smoke_activity: activity, migration_sha256: digest(migration), unchanged_routine_sha256: definition,
    unchanged_activity_data_sha256: before, staged_before_rollback: { remaining: Number(staged[0]), revision: staged[1], receipts: 1 },
    restored: { remaining: Number(remaining), revision, probe_receipts: 0 } }));
} finally {
  sql('DROP USER ' + account + ';');
}
