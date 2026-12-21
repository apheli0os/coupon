local function quantity(raw)
  if type(raw) ~= 'string' or #raw > 10 or not string.match(raw, '^%d+$') then return nil end
  local value = tonumber(raw)
  if value > 2147483647 or tostring(value) ~= raw then return nil end
  return value
end
local phase = ARGV[1]
if #KEYS ~= 7 or #ARGV ~= 7 or (phase ~= 'bind' and phase ~= 'apply' and phase ~= 'verify') then return {-3, 0} end
local before, target, total = quantity(ARGV[2]), quantity(ARGV[3]), quantity(ARGV[4])
local received, template, ttl = quantity(ARGV[5]), ARGV[6], tonumber(ARGV[7])
if not before or not target or not total or not received or not ttl or ttl <= 0 or ttl ~= math.floor(ttl)
    or target <= before or received > total or (template ~= '0' and template ~= '1')
    or (phase == 'bind' and before ~= total) or (phase ~= 'bind' and target > total) then return {-3, 0} end
local status = redis.call('GET', KEYS[2])
if status == 'RECONCILE' or status == '2' then return {-1, 0} end
if template == '0' and received == 0 and not status and redis.call('EXISTS', unpack(KEYS)) == 0 then
  return {1, 0}
end
local function freeze()
  if phase ~= 'bind' then redis.call('SET', KEYS[2], 'RECONCILE', 'EX', ttl) end
  return {-1, 0}
end
local stock = quantity(redis.pcall('GET', KEYS[1]))
local marker = redis.pcall('GET', KEYS[7])
if not stock or (status ~= '0' and status ~= '1') or (template == '0' and status == '1') then return freeze() end
local lifetime = redis.call('PTTL', KEYS[1])
if lifetime <= 0 then lifetime = ttl * 1000 end
if phase == 'bind' and not marker and stock + received <= before then
  redis.call('SET', KEYS[7], ARGV[2], 'PX', lifetime)
  return {1, stock}
end
local projected = quantity(marker)
if not projected or projected > total or stock + received > projected then return freeze() end
if phase == 'bind' or projected >= target then return {1, stock} end
if projected < before and phase == 'apply' then return {-2, stock} end
if projected ~= before then return freeze() end
local result = stock + target - before
redis.call('MSET', KEYS[1], result, KEYS[7], ARGV[3])
redis.call('PEXPIRE', KEYS[1], lifetime)
redis.call('PEXPIRE', KEYS[7], lifetime)
return {1, result}
