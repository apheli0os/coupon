const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { isolatedMysql } = require('../chain/isolated-mysql.cjs');

const id = '858afb26-e40f-4722-a408-8e24c067bd14';
const root = path.resolve(__dirname, '../..');
const orderMigrations = path.join(root, 'mall-order-service/src/main/resources/db/migration');
const schemas = ['mall_order', 'mall_order_0', 'mall_order_1'];

async function verify({ run }) {
  const setup = schemas.map(s => 'CREATE DATABASE ' + s + ';').join('\n') + '\nUSE mall_order;\n'
    + fs.readFileSync(path.join(orderMigrations, 'V6__local_channel_payments.sql'), 'utf8')
    + fs.readFileSync(path.join(orderMigrations, 'V7__coupon_experiment.sql'), 'utf8');
  const assigned = '2024-01-10 10:15:00.100000';
  const members = [1, 5, 9, 2, 6, 10].map((u, i) =>
    `('${id}',${u},${i >= 3 ? 1 : 0},'${assigned}','2024-01-11','2024-01-17','2024-01-24',`
    + ([1, 2, 6].includes(u) ? "'2024-01-10 11:00:00')" : 'NULL)'));
  const fixture = `
    INSERT INTO coupon_experiment VALUES ('${id}',UUID(),1,24,7,7,1.50,0.50,'2024-01-10','2024-01-11','2024-01-25');
    INSERT INTO coupon_experiment_member VALUES ${members.join(',')};
    INSERT INTO order_payment_ledger(user_id,order_id,captured_amount,paid_at,refunded_amount,refunded_at,state,reason) VALUES
      (1,'refunded',10,'2024-01-10 10:15:00.100001',10,'2024-01-23','REFUNDED','REQUESTED'),
      (5,'late-refund',8,'2024-01-11',8,'2024-01-24','REFUNDED','REQUESTED'),
      (5,'second-order',1.50,'2024-01-12',0,NULL,'PAID','SETTLED'),
      (5,'before',4,'2024-01-10 10:15:00.099999',0,NULL,'PAID','SETTLED'),
      (5,'after',4,'2024-01-17',0,NULL,'PAID','SETTLED'),
      (2,'kept',30,'2024-01-11',0,NULL,'PAID','SETTLED'),
      (6,'wrong-amount',7,NULL,7,'2024-01-11','REFUNDED','AMOUNT_MISMATCH'),
      (10,'refunded-also',12,'2024-01-12',12,'2024-01-13','REFUNDED','REQUESTED'),
      (33,'ineligible',99,'2024-01-11',0,NULL,'PAID','SETTLED');`;
  const shards = ['CREATE TABLE mall_order_0.coupon_experiment LIKE mall_order.coupon_experiment;',
    'INSERT INTO mall_order_0.coupon_experiment SELECT * FROM mall_order.coupon_experiment;'];
  for (const n of [0, 1]) {
    for (const table of ['coupon_experiment_member', 'order_payment_ledger']) {
      shards.push(`CREATE TABLE mall_order_${n}.${table} LIKE mall_order.${table};`,
        `INSERT INTO mall_order_${n}.${table} SELECT * FROM mall_order.${table} WHERE (user_id DIV 4) % 2 = ${n};`);
    }
  }
  await run(process.env.BENCH_MYSQL_CLI || 'mysql', ['--protocol=TCP', '-uroot'], setup + fixture + shards.join('\n'));
  const results = [];
  for (const sources of [[schemas[0]], schemas.slice(1)]) {
    const output = await run(process.env.BENCH_PYTHON || 'python', ['-B', path.join(__dirname, 'coupon_report.py'),
      id, ...sources.flatMap(s => ['--source', s])]);
    const result = JSON.parse(output);
    assert.equal(result.mature, true);
    assert.equal(result.groups.control.assigned, 3);
    assert.equal(result.groups.treatment.exposed, 2);
    assert.equal(Number(result.groups.control.net_contribution), 5);
    assert.equal(Number(result.groups.treatment.net_contribution), 26);
    assert.equal(Number(result.treatment_minus_control.net_per_assigned.difference), 7);
    assert.equal(Number(result.treatment_minus_control.paid_conversion.difference), 0);
    results.push(result);
  }
  assert.deepEqual(results[0].groups, results[1].groups);
  return results;
}

isolatedMysql(verify).then(result => {
  const evidence = { synthetic: true, checked_at: new Date().toISOString(), cleanup_verified: true, ...result };
  fs.writeFileSync(path.join(__dirname, 'mysql-report-results.json'), JSON.stringify(evidence, null, 2) + '\n');
  console.log(JSON.stringify({ synthetic: true, matched_layouts: result.value.length, minimum_free_gib: result.minimum_free_gib }));
}).catch(error => { console.error(error.message); process.exitCode = 1; });
