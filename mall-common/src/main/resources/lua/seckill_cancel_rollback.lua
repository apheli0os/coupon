if KEYS[8] and string.sub(redis.call('GET', KEYS[8]) or '', 1, 2) == 'D:' then
  return {-1, 0}
end
local owner = redis.call('HGET', KEYS[5], ARGV[1])
if owner and owner ~= ARGV[2] then
  return {1, tonumber(redis.call('GET', KEYS[1]) or '0')}
end

local guard = redis.call('GET', KEYS[3])
if guard then
  return {tonumber(guard) == 2 and 2 or 1, tonumber(redis.call('GET', KEYS[1]) or '0')}
end
local stock = tonumber(redis.call('GET', KEYS[1]))
if not stock or (not owner and redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 0) then
  return {-1, 0}
end

local restoreCode = ARGV[4] == 'closed' and 2 or 0
if redis.call('SET', KEYS[3], restoreCode == 2 and '2' or '1', 'EX', tonumber(ARGV[3]), 'NX') == false then
  return {1, stock}
end

local curTok = redis.call('GET', KEYS[4])
if curTok == ARGV[2] or curTok == ('PROCESSING:' .. ARGV[2]) or curTok == ('CONSUMED:' .. ARGV[2]) then
  redis.call('DEL', KEYS[4])
end

redis.call('HDEL', KEYS[5], ARGV[1])
redis.call('ZREM', KEYS[6], ARGV[2])
redis.call('DEL', KEYS[7])
local removed = redis.call('SREM', KEYS[2], ARGV[1])
if (owner or removed == 1) and redis.call('EXISTS', KEYS[1]) == 1 then
  local stock = redis.call('INCR', KEYS[1])
  return {restoreCode, stock}
end
local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
return {1, stock}
