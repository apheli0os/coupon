function chainPorts(env) {
  const prefix = env.BENCH_CI_PORT_PREFIX;
  if (prefix && (prefix.length !== 2 || !/^2[0-9]$/.test(prefix) || env.GITHUB_ACTIONS !== 'true'
      || env.RUNNER_ENVIRONMENT !== 'github-hosted' || env.BENCH_MYSQL_IN_COMPOSE !== '1')) {
    throw new Error('Unexpected smoke port settings');
  }
  const base = Number(prefix || '33') * 1000;
  return { gateway: base + 180, seckill: base + 182, order: base + 183, mysql: base + 406 };
}

module.exports = { chainPorts };
