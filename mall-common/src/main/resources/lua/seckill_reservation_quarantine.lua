local reservationKey = KEYS[1]
local dueKey = KEYS[2]
local leasesKey = KEYS[3]
local quarantineKey = KEYS[4]
local orderId = ARGV[1]
local reason = ARGV[2]
if redis.call('HGET', reservationKey, 'state') ~= 'PROCESSING' then
  return {1, 0}
end
if ARGV[3] ~= '0' then
  local time = redis.call('TIME')
  local now = time[1] * 1000 + math.floor(time[2] / 1000)
  local deadline = tonumber(ARGV[3])
  if deadline <= now or tonumber(redis.call('ZSCORE', dueKey, orderId)) ~= deadline then
    return {1, 0}
  end
end
redis.call('HSET', reservationKey, 'state', 'QUARANTINED', 'quarantineReason', reason)
redis.call('ZREM', dueKey, orderId)
redis.call('ZREM', leasesKey, orderId)
redis.call('HSET', quarantineKey, orderId, reason)
return {6, 0}
