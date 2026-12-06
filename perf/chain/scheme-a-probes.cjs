const { isCount, isId } = require('./scheme-a-evidence.cjs');

function number(raw) {
  if (typeof raw !== 'string' || !/^\d+$/.test(raw) || !isCount(Number(raw))) throw new Error('Missing or invalid numeric probe value');
  return Number(raw);
}

function partitionTotal(rows) {
  const seen = new Set(rows.map(([partition]) => partition));
  if (rows.length !== 8 || seen.size !== 8 || rows.some(([partition]) => partition > 7)) {
    throw new Error('Expected observations for eight distinct Kafka partitions');
  }
  return rows.reduce((total, [, amount]) => total + amount, 0);
}

function consumerLag(output, group, topic) {
  const rows = output.trim().split(/\r?\n/).map(row => row.trim().split(/\s+/)).filter(row => row[1] === topic);
  return partitionTotal(rows.map(([observedGroup, , partition, currentOffset, endOffset, lag]) => {
    if (observedGroup !== group || number(endOffset) - number(currentOffset) !== number(lag)) {
      throw new Error(`Kafka lag offsets disagree for ${group}`);
    }
    return [number(partition), number(lag)];
  }));
}

function dlqOffsets(output, topic) {
  return partitionTotal(output.trim().split(/\r?\n/).map(row => {
    const [observedTopic, partition, offset, ...extra] = row.split(':');
    if (observedTopic !== topic || extra.length) throw new Error(`Unexpected Kafka offsets for ${topic}`);
    return [number(partition), number(offset)];
  }));
}

function stockBuckets(raw) {
  if (!Array.isArray(raw) || raw.length !== 16) throw new Error('Expected 16 Redis stock buckets');
  return raw.map(number);
}

function sqlCounts(raw) {
  const rows = raw.trim().split(/\r?\n/);
  if (rows.length !== 2) throw new Error('Expected SQL sold and order counts');
  return rows.map(number);
}

function orderRows(raw, winners, activityId) {
  const expected = new Map(winners.map(winner => [String(winner.user), winner.order]));
  const buyers = new Set();
  const orders = new Set();
  const ordersByBucket = Array(16).fill(0);
  let exactReceipts = 0;
  let invalidOrders = 0;
  const lines = raw === '' ? [] : raw.replace(/\r?\n$/, '').split(/\r?\n/);
  for (const line of lines) {
    const [user, order, activity, bucket, status, quantity, restored, ...extra] = line.split('\t');
    const bucketIndex = number(bucket);
    if (!isId(user) || !isId(order) || activity !== activityId || bucketIndex >= 16 || status !== '0' ||
        quantity !== '1' || restored !== '0' || extra.length || buyers.has(user) || orders.has(order)) {
      invalidOrders++;
      continue;
    }
    if (expected.get(user) === order) exactReceipts++;
    buyers.add(user);
    orders.add(order);
    ordersByBucket[bucketIndex]++;
  }
  return { exactReceipts, distinctBuyers: buyers.size, distinctOrders: orders.size, invalidOrders, ordersByBucket,
    materializedRows: lines.length };
}

module.exports = { consumerLag, dlqOffsets, stockBuckets, sqlCounts, orderRows };
