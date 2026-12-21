local cursor = redis.call('GET', KEYS[3]) or '0'
local page = redis.call('HSCAN', KEYS[1], cursor, 'COUNT', ARGV[1])
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local restored = 0
for i = 1, #page[2], 2 do
  local id, marker = page[2][i], page[2][i + 1]
  local delay = string.sub(marker, 1, 6) == 'ISSUE:' and tonumber(ARGV[2]) or tonumber(ARGV[3])
  restored = restored + redis.call('ZADD', KEYS[2], 'NX', now + delay, id)
end
if page[1] == '0' then
  redis.call('DEL', KEYS[3])
else
  redis.call('SET', KEYS[3], page[1], 'EX', 1800)
end
return {restored, #page[2] / 2}
