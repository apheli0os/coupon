local dueKey = KEYS[1]
local retryDelay = tonumber(ARGV[1])
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local claims = {}
local count = (#ARGV - 1) / 3
local leasesKey = KEYS[count + 2]
for index = 2, count + 1 do
  local key = KEYS[index]
  local offset = 2 + (index - 2) * 3
  local orderId = ARGV[offset]
  local fields = redis.call('HMGET', key, 'state', 'user', 'bucket')
  local state = fields[1]
  local claim = 0
  if fields[2] == ARGV[offset + 1] and fields[3] == ARGV[offset + 2] then
    if state == 'PROCESSING' then
      claim = 2
    elseif state == 'PENDING' then
      local deadline = tonumber(redis.call('ZSCORE', dueKey, orderId))
      if deadline and deadline > now and (not leasesKey or not redis.call('ZSCORE', leasesKey, orderId)) then
        redis.call('HSET', key, 'state', 'PROCESSING')
        redis.call('ZADD', dueKey, now + retryDelay, orderId)
        claim = 1
      end
    end
  end
  claims[index - 1] = claim
end
return claims
