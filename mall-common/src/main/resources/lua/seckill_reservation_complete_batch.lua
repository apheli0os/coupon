local dueKey = KEYS[1]
local ttl = tonumber(ARGV[1])
local completed = {}
local leasesKey = KEYS[#ARGV + 1]
for index = 2, #ARGV do
  local key = KEYS[index]
  local result = 0
  if redis.call('HGET', key, 'state') == 'PROCESSING' then
    redis.call('HSET', key, 'state', 'COMMITTED')
    redis.call('HDEL', key, 'message', 'user', 'bucket')
    redis.call('EXPIRE', key, ttl)
    redis.call('ZREM', dueKey, ARGV[index])
    if leasesKey then
      redis.call('ZREM', leasesKey, ARGV[index])
    end
    result = 1
  end
  completed[index - 1] = result
end
return completed
