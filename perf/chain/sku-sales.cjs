const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { readFileSync, writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { credential, query, closeClients, state } = require('./capacity.cjs');

const resume = process.argv[2];
if (resume && !/^--finish=[0-9a-f]{10}$/.test(resume)) throw new Error('Expected --finish=<fixture suffix>');
const suffix = resume ? resume.slice(9) : randomBytes(5).toString('hex');
const code = 'SKU-DRILL-' + suffix;
const admin = 8200000000 + Number.parseInt(suffix.slice(-7),16);
const merchant = 77;
const buyer = admin + 5;
const report = resume ? JSON.parse(readFileSync(join(state,'sku-sales-'+suffix+'.json'),'utf8'))
  : { started_at:new Date().toISOString(),sku:code,passed:false,stock:[],admission_retries:{} };
const floor = Number(process.env.BENCH_FREE_GIB || 4.5);

function memory() {
  const free = freemem() / 1024 ** 3;
  report.minimum_free_gib = Math.min(report.minimum_free_gib ?? free,free);
  if (!Number.isFinite(floor) || floor < 4.5 || free < floor) throw new Error('Host RAM reserve reached');
}

async function api(path, user, method='GET', body, key) {
  memory();
  const headers = {Authorization:'Bearer ' + credential(user,user === admin || user === admin + 1 ? 'ADMIN' : 'USER')};
  if (key) headers['Idempotency-Key'] = key;
  if (body) headers['Content-Type'] = 'application/json';
  const res = await fetch('http://127.0.0.1:33180' + path,{method,headers,
    body:body ? JSON.stringify(body):undefined,signal:AbortSignal.timeout(5000)});
  return res.json();
}

function ok(reply) {
  assert.equal(reply.code,0,reply.msg || reply.message);
  return reply.data;
}

function id(value) {
  const number = String(value);
  assert.match(number,/^[1-9]\d{0,18}$/);
  return number;
}

async function until(read, test, label, timeout = 30000) {
  const end = Date.now() + timeout;
  do {
    memory();
    const result = await read();
    if (test(result)) return result;
    await delay(750);
  } while (Date.now() < end);
  throw new Error('Timeout waiting for ' + label);
}

const timestamp = delta => new Date(Date.now() + (8*3600 + delta) * 1000).toISOString().slice(0,19).replace('T',' ');

async function admitted(call) {
  return until(async () => {
    const response = await call();
    if ([429,2006].includes(response.code)) {
      const outcome = String(response.code);
      report.admission_retries[outcome] = (report.admission_retries[outcome] ?? 0)+1;
    }
    return response;
  }, reply=> ![429,2006].includes(reply.code),'same keyed request after admission guard opens',12000);
}

async function campaign(user, duration) {
  const result = await api('/api/seckill/activities',user,'POST',{name:code,productCode:code,productName:'Shared',
    originalPrice:10,seckillPrice:7,totalStock:3,startTime:timestamp(-60),endTime:timestamp(duration)});
  const activity = id(ok(result));
  ok(await api('/api/seckill/activities/'+activity+'/publish',user,'POST'));
  return activity;
}

async function drill() {
  ok(await api('/api/seckill/skus',admin,'POST',{productCode:code,productName:'Shared',merchantId:merchant,price:10,totalStock:12}));
  const a = await campaign(admin,30);
  const b = await campaign(admin+1,65);
  const purchase = (key,quantity) => admitted(()=>api('/api/seckill/skus/'+code+'/purchases',buyer,'POST',{quantity},key));
  const flash = (activity,user) => admitted(()=>api('/api/seckill/'+activity+'/buy',user,'POST',undefined,code+'-'+activity));
  const k3 = code+'-3';
  const k2 = code+'-2';
  const orders = [];
  async function audit(label,expected,timeout) {
    const inList = orders.length ? orders.map(order=>"'"+order+"'").join(',') : 'NULL';
    const sql = 'SELECT s.total_stock,s.available,'
      + '(SELECT COALESCE(SUM(i.remaining),0) FROM mall_seckill.sku_activity_allocation al '
      + 'JOIN mall_seckill.seckill_admission_inventory i ON i.activity_id=al.activity_id WHERE al.closed=0 AND al.activity_id IN ('+a+','+b+')),'
      + "(SELECT COALESCE(SUM(CAST(JSON_UNQUOTE(JSON_EXTRACT(r.payload,'$.quantity')) AS UNSIGNED)),0) "
      + 'FROM mall_seckill.seckill_admission_receipt r WHERE r.active=1 AND r.order_id IN ('+inList+')),'
      + '(SELECT SUM(al.closed) FROM mall_seckill.sku_activity_allocation al WHERE al.activity_id IN ('+a+','+b+')) '
      + "FROM mall_seckill.sku_inventory s WHERE s.product_code='"+code+"'";
    const snapshot = await until(() => query(sql).then(v=>v.split(/\s+/).map(Number)),
      row=>row.join(',') === expected.join(','),label,timeout);
    assert.equal(snapshot[0],snapshot[1]+snapshot[2]+snapshot[3]);
    const publicView = ok(await api('/api/seckill/skus/'+code,buyer));
    assert.equal(Number(publicView.available),snapshot[1]);
    assert.equal(Number(publicView.merchantId),merchant);
    report.stock.push({step:label,total:snapshot[0],public_available:snapshot[1],active_campaign_remaining:snapshot[2],
      active_order_units:snapshot[3],closed_campaigns:snapshot[4]});
  }
  await audit('allocated',[12,6,6,0,0]);
  const answers = await Promise.all([flash(a,buyer+1),flash(b,buyer+2),purchase(k3,3),purchase(k2,2)]);
  orders.push(...answers.map(reply=>id(ok(reply))));
  assert.equal(new Set(orders).size,4);
  const owners = [buyer+1,buyer+2,buyer,buyer];
  const quantities = [1,1,3,2];
  report.orders = await Promise.all(orders.map(async(order,i)=>{
    const found = await until(()=>api('/api/orders/'+order,owners[i]),
      reply=>reply.code===0 && reply.data?.orderId===order,'visible '+order);
    const data = found.data;
    assert.equal(Number(data.merchantId),merchant);
    assert.equal(data.productCode,code);
    assert.equal(Number(data.quantity),quantities[i]);
    assert.equal(Number(data.totalAmount),i<2?7:quantities[i]*10);
    assert.equal(data.activityId == null ? null : String(data.activityId),[a,b,null,null][i]);
    return {order,activity:data.activityId ?? null,quantity:Number(data.quantity),merchant:Number(data.merchantId),total:Number(data.totalAmount)};
  }));
  assert.equal(id(ok(await purchase(k3,3))),orders[2]);
  const conflict = await purchase(k3,2);
  const soldOut = await purchase(code+'-extra',2);
  assert.equal(conflict.code,400);
  assert.equal(soldOut.code,2004);
  report.conflicting_quantity=conflict.code;
  report.insufficient_public_stock=soldOut.code;
  await audit('four concurrent orders',[12,1,4,7,0]);
  const cancel = i=>api('/api/orders/'+orders[i]+'/cancel',owners[i],'POST');
  ok(await cancel(1));
  await audit('cancel while campaign open',[12,1,5,6,0]);
  await audit('first campaign closes',[12,3,3,6,1],55000);
  (await Promise.all([cancel(0),cancel(2)])).forEach(ok);
  await audit('cancel after close and ordinary quantity three',[12,7,3,2,1]);
  assert.equal(id(ok(await purchase(k3,3))),orders[2]);
  assert.equal((await cancel(2)).code,3003);
  ok(await cancel(3));
  await audit('all orders cancelled',[12,9,3,0,1]);
  await audit('second campaign closes',[12,12,0,0,2],65000);
  report.final_orders = await verifyFinalOrders(orders,[a,b]);
  report.passed=true;
}

async function verifyFinalOrders(orders,campaigns) {
  const orderIds = orders.map(value=>"'"+id(value)+"'").join(',');
  const sql = 'SELECT COUNT(*),SUM(quantity),SUM(status=2 AND stock_restored=1),SUM(merchant_id='+merchant+'),'
    + '(SELECT SUM(sold_count) FROM mall_seckill.seckill_activity WHERE id IN ('+campaigns.map(id).join(',')+')) '
    + 'FROM mall_order.seckill_order WHERE order_id IN ('+orderIds+')';
  const counts = await until(()=>query(sql).then(v=>v.split(/\s+/).map(Number)),
    v=>v.join(',')==='4,7,4,4,0','four cancelled orders, restoration and reversed campaign sales');
  return {orders:counts[0],units:counts[1],cancelled_and_stock_restored:counts[2],merchant_snapshots:counts[3],campaign_sold:counts[4]};
}

async function finishAfterInterruption() {
  memory();
  assert.equal(report.sku,code);
  assert.equal(report.stock.at(-1)?.step,'all orders cancelled');
  assert.equal(report.orders?.length,4);
  assert.equal(report.failure,'Host RAM reserve reached');
  report.interrupted={reason:report.failure,at:report.finished_at};
  const campaigns=report.orders.slice(0,2).map(order=>id(order.activity));
  const orders=report.orders.map(order=>id(order.order));
  const final=await query('SELECT s.total_stock,s.available,(SELECT SUM(closed) FROM mall_seckill.sku_activity_allocation '
    +'WHERE activity_id IN ('+campaigns.join(',')+')), (SELECT SUM(active) FROM mall_seckill.seckill_admission_receipt '
    +"WHERE order_id IN ("+orders.map(order=>"'"+order+"'").join(',')+")) FROM mall_seckill.sku_inventory s WHERE product_code='"+code+"'");
  assert.deepEqual(final.split(/\s+/).map(Number),[12,12,2,0]);
  report.stock.push({step:'second campaign closes',total:12,public_available:12,active_campaign_remaining:0,
    active_order_units:0,closed_campaigns:2});
  report.final_orders=await verifyFinalOrders(orders,campaigns);
  report.passed=true;
  delete report.failure;
}

(resume ? finishAfterInterruption() : drill()).catch(error=>{report.failure=error.message; process.exitCode=1;}).finally(()=>{
  closeClients();
  report.finished_at=new Date().toISOString();
  const file = 'sku-sales-'+suffix+(resume?'-finish-'+Date.now():'')+'.json';
  writeFileSync(join(state,file),JSON.stringify(report,null,2),{flag:'wx'});
  console.log(JSON.stringify(report));
});
