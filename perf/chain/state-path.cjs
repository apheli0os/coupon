const { resolve } = require('node:path');
const key = process.env.BENCH_RUN_KEY || '';
if (key && !/^[a-f0-9]{32}$/.test(key)) throw new Error('Invalid isolated benchmark run key');
module.exports = resolve(__dirname, '../../target/chain-benchmark', key);
