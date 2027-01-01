local phase = ARGV[1]
local mayInitialize = ARGV[2] == '1'
local total = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])
local count = #KEYS - 5
local statusKey = KEYS[count + 1]
local status = redis.call('GET', statusKey)
if phase == 'close' then
  if status ~= '0' and status ~= '1' and status ~= 'CLOSING' then
    return {-1, 0}
  end
  redis.call('SET', statusKey, 'CLOSING', 'EX', ttl)
  if redis.call('ZCARD', KEYS[count + 5]) > 0 then
    return {0, 0}
  end
  local remaining = 0
  for i = 1, count do
    local value = tonumber(redis.call('GET', KEYS[i]))
    if not value or value < 0 then
      return {-1, 0}
    end
    remaining = remaining + value
  end
  if remaining > total then
    return {-1, 0}
  end
  return {1, remaining}
end
if phase == 'preheated' then
  return {(status == '0' or status == '1') and 1 or 0, 0}
end
if phase ~= 'admissionPrepare' and status and string.sub(status, 1, 2) == 'D:' then
  return {-1, 0}
end
if status == '2' or status == 'CLOSING' or status == 'RECONCILE' then
  return {-1, 0}
end
local buckets = 0
for i = 1, count do
  buckets = buckets + redis.call('EXISTS', KEYS[i])
end
if (phase == 'prepare' or phase == 'admissionPrepare') and mayInitialize and buckets == 0 and not status
    and redis.call('EXISTS', unpack(KEYS, count + 2)) == 0 then
  local each = math.floor(total / count)
  for i = 1, count do
    local extra = i <= total % count and 1 or 0
    redis.call('SET', KEYS[i], each + extra, 'EX', ttl)
  end
  redis.call('SET', KEYS[count + 2], total, 'EX', ttl)
  redis.call('SET', statusKey, '0', 'EX', ttl)
  return {1, 0}
end
if phase == 'admissionPrepare' then
  if (status ~= '0' and status ~= 'D:0:' .. total) or buckets ~= count
      or redis.call('EXISTS', unpack(KEYS, count + 3)) ~= 0 then return {-1, buckets} end
  for i = 1, count do
    local expected = math.floor(total / count) + (i <= total % count and 1 or 0)
    if tonumber(redis.call('GET', KEYS[i])) ~= expected then return {-1, i} end
  end
  return {1, buckets}
end
if buckets ~= count or (status ~= '0' and status ~= '1') then
  redis.call('SET', statusKey, 'RECONCILE', 'EX', ttl)
  return {-1, buckets}
end
if phase == 'activate' then
  redis.call('SET', statusKey, '1', 'EX', ttl)
end
return {1, buckets}
