local op = ARGV[1]
local revision = ARGV[2]
local remaining = tonumber(ARGV[3])
local nextRevision = ARGV[4]
local nextRemaining = tonumber(ARGV[5])
local ttl = tonumber(ARGV[6])
local count = #KEYS - (op == 'activate' and 4 or 1)
local statusKey = KEYS[count + 1]
local status = redis.call('GET', statusKey)
local function share(total, index)
  return math.floor(total / count) + (index <= total % count and 1 or 0)
end
if op == 'activate' then
  if status and status ~= '0' and status ~= 'D:' .. revision .. ':' .. remaining then return {0, 0} end
  if redis.call('EXISTS', unpack(KEYS, count + 2)) ~= 0 then return {0, 0} end
elseif op == 'change' then
  if status ~= 'D:' .. revision .. ':' .. remaining then return {0, 0} end
  for i = 1, count do
    if tonumber(redis.call('GET', KEYS[i])) ~= share(remaining, i) then return {0, i} end
  end
elseif op == 'open' then
  if status == 'D:' .. revision .. ':' .. remaining then return {1, 0} end
  if status ~= '0' then return {0, 0} end
  for i = 1, count do
    if tonumber(redis.call('GET', KEYS[i])) ~= share(remaining, i) then return {0, i} end
  end
elseif op ~= 'restore' then
  return {0, 0}
end
for i = 1, count do
  if op == 'restore' or op == 'activate' or share(remaining, i) ~= share(nextRemaining, i) then
    redis.call('SET', KEYS[i], share(nextRemaining, i), 'EX', ttl)
  end
end
redis.call('SET', statusKey, 'D:' .. nextRevision .. ':' .. nextRemaining, 'EX', ttl)
return {1, nextRemaining}
