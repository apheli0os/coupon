local stockKey, statusKey, claims = KEYS[1], KEYS[2], KEYS[3]
local phase, ttl = ARGV[1], tonumber(ARGV[4])
local status = redis.call('GET', statusKey)
if phase == 'restore' then
  if status ~= 'RECONCILE' or redis.call('HLEN', KEYS[4]) ~= 0 or redis.call('ZCARD', KEYS[5]) ~= 0
      or (redis.call('GET', KEYS[6]) or '__MISSING__') ~= ARGV[5] then
    return {-1, 0}
  end
  redis.call('SET', stockKey, ARGV[3], 'EX', ttl)
  redis.call('EXPIRE', claims, ttl)
  redis.call('SET', statusKey, '0', 'EX', ttl)
  return {1, tonumber(ARGV[3])}
end
if status == '2' or status == 'RECONCILE' then return {-1, 0} end
if phase == 'prepare' and ARGV[2] == '1' and not status and redis.call('EXISTS', unpack(KEYS)) == 0 then
  redis.call('SET', stockKey, ARGV[3], 'EX', ttl)
  redis.call('SET', statusKey, '0', 'EX', ttl)
  return {1, tonumber(ARGV[3])}
end
local stock = tonumber(redis.call('GET', stockKey))
if not stock or stock < 0 or (status ~= '0' and status ~= '1') then
  redis.call('SET', statusKey, 'RECONCILE', 'EX', ttl)
  return {-1, 0}
end
local nextStatus = phase == 'activate' and '1' or status
redis.call('EXPIRE', stockKey, ttl)
redis.call('EXPIRE', claims, ttl)
redis.call('SET', statusKey, nextStatus, 'EX', ttl)
return {1, stock}
