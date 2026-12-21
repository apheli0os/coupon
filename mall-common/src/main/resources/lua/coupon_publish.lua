local stockKey, statusKey, claims = KEYS[1], KEYS[2], KEYS[3]
local phase, ttl = ARGV[1], tonumber(ARGV[4])
local status = redis.call('GET', statusKey)
local function initialize(total)
  if KEYS[7] then
    if not total or not string.match(total, '^%d+$') or tonumber(total) > 2147483647
        or not string.match(ARGV[3], '^%d+$') or tonumber(ARGV[3]) > tonumber(total) then return false end
    local previous = redis.call('GET', KEYS[7])
    if previous and (not tonumber(previous) or tonumber(previous) > tonumber(total)) then return false end
    redis.call('MSET', stockKey, ARGV[3], KEYS[7], total)
    redis.call('EXPIRE', stockKey, ttl)
    redis.call('EXPIRE', KEYS[7], ttl)
  else
    redis.call('SET', stockKey, ARGV[3], 'EX', ttl)
  end
  return true
end
if not ttl or ttl <= 0 or ttl ~= math.floor(ttl) then return {-1, 0} end
if phase == 'restore' then
  if status ~= 'RECONCILE' or redis.call('HLEN', KEYS[4]) ~= 0 or redis.call('ZCARD', KEYS[5]) ~= 0
      or (redis.call('GET', KEYS[6]) or '__MISSING__') ~= ARGV[5] then
    return {-1, 0}
  end
  if not initialize(ARGV[6]) then return {-1, 0} end
  redis.call('EXPIRE', claims, ttl)
  redis.call('SET', statusKey, '0', 'EX', ttl)
  return {1, tonumber(ARGV[3])}
end
if status == '2' or status == 'RECONCILE' then return {-1, 0} end
if phase == 'prepare' and ARGV[2] == '1' and not status and redis.call('EXISTS', unpack(KEYS)) == 0 then
  if not initialize(ARGV[3]) then return {-1, 0} end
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
if KEYS[7] then redis.call('EXPIRE', KEYS[7], ttl) end
redis.call('EXPIRE', claims, ttl)
redis.call('SET', statusKey, nextStatus, 'EX', ttl)
return {1, stock}
