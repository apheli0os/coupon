const { existsSync, statfsSync } = require('node:fs');
const { isDeepStrictEqual } = require('node:util');

const limitsKiB = { mysql: 1536 * 1024, redis: 512 * 1024 };
const mysqlConfig = { binlog: '1', syncBinlog: '1', flushAtCommit: '1', doublewrite: 'ON', maxBinlogBytes: '16777216', expireSeconds: '86400' };
const redisConfig = { save: '300 100', appendonly: 'yes', appendfsync: 'everysec',
  'auto-aof-rewrite-min-size': '16777216', 'auto-aof-rewrite-percentage': '100' };

function hostSpace(directory) {
  const volumes = [directory, process.env.LOCALAPPDATA, process.env.BENCH_DOCKER_DATA_DIR,
    ...(existsSync('D:/wsl/DockerDesktopWSL') ? ['D:/wsl/DockerDesktopWSL'] : [])].filter(Boolean);
  return Math.min(...volumes.map(path => {
    const fs = statfsSync(path);
    return fs.bavail * fs.bsize / 1024 ** 3;
  }));
}

function withinBudget(point) {
  return point.mysqlKiB < limitsKiB.mysql && point.redisKiB < limitsKiB.redis && point.hostFreeGiB >= 5;
}

function validEvidence(storage) {
  const observed = storage?.effective;
  return isDeepStrictEqual(observed?.mysql, mysqlConfig) && isDeepStrictEqual(observed?.redis, redisConfig) &&
    ['mysql', 'redis'].every(key => /^[a-f0-9]{64}$/.test(observed?.volumes?.[key] ?? '')) &&
    observed.volumes.mysql !== observed.volumes.redis && isDeepStrictEqual(storage.limitsKiB, limitsKiB) &&
    Number.isSafeInteger(storage.samples) && storage.samples >= 2 && Number.isFinite(storage.minimumDiskGiB) &&
    [storage.peakMysqlKiB, storage.peakRedisKiB].every(n => Number.isSafeInteger(n) && n > 0) &&
    withinBudget({ mysqlKiB: storage.peakMysqlKiB, redisKiB: storage.peakRedisKiB, hostFreeGiB: storage.minimumDiskGiB });
}

module.exports = { hostSpace, validEvidence };
