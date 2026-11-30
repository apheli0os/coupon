local count = #KEYS - 4
local statusKey = KEYS[count + 1]
local status = redis.call('GET', statusKey)
if status ~= '1' and status ~= '2' and status ~= 'MIGRATING' and status ~= 'RECONCILE' then return {-1, 0} end
if status ~= '2' then redis.call('SET', statusKey, 'MIGRATING', 'EX', ARGV[2]) end
if redis.call('ZCARD', KEYS[count + 4]) ~= 0 then return {-2, 0} end
local owners = redis.call('HLEN', KEYS[count + 3])
if owners ~= redis.call('SCARD', KEYS[count + 2]) then return {-3, 0} end
local remaining = 0
for i = 1, count do
  local bucket = tonumber(redis.call('GET', KEYS[i]))
  if not bucket or bucket < 0 then return {-4, i} end
  remaining = remaining + bucket
end
if remaining + owners ~= tonumber(ARGV[1]) then return {-5, remaining} end
return {owners, remaining}
