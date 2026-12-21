local action = ARGV[1]
local stockKey, users, statusKey = KEYS[1], KEYS[2], KEYS[3]
local payloads, due, revision, requests = KEYS[4], KEYS[5], KEYS[6], KEYS[7]

local function integer(raw)
  if not raw or #raw > 10 or (raw ~= '0' and not string.match(raw, '^[1-9]%d*$')) then return nil end
  local value = tonumber(raw)
  if value > 2147483647 then return nil end
  return value
end

local function positiveLong(raw)
  if not raw or #raw == 0 or #raw > 19 or not string.match(raw, '^[1-9]%d*$') then return false end
  if #raw == 19 and raw > '9223372036854775807' then return false end
  return true
end

local function validOwner(raw)
  return raw ~= nil and #raw == 64 and string.match(raw, '^[0-9a-f]+$') ~= nil
end

local function requireType(key, expected)
  local actual = redis.call('TYPE', key)['ok']
  return actual == 'none' or actual == expected
end

local function wrongType()
  return redis.error_reply('WRONGTYPE Operation against a key holding the wrong kind of value')
end

if #KEYS ~= 9 then return {-5, 0} end
local id, user, owner = ARGV[2], ARGV[3], ARGV[4]
if not positiveLong(id) or not positiveLong(user) or not validOwner(owner) then return {-5, 0} end

if action == 'complete' then
  if not requireType(payloads, 'hash') or not requireType(due, 'zset')
      or not requireType(requests, 'hash') or not requireType(KEYS[9], 'string') then
    return wrongType()
  end
elseif action == 'abort' then
  if not requireType(stockKey, 'string') or not requireType(users, 'hash')
      or not requireType(statusKey, 'string') or not requireType(payloads, 'hash')
      or not requireType(due, 'zset') or not requireType(requests, 'hash')
      or not requireType(KEYS[9], 'string') then
    return wrongType()
  end
elseif action == 'reserve' then
  local limit = integer(ARGV[5])
  local available = integer(ARGV[6])
  local expected = ARGV[7]
  if not limit or limit < 1 or not available then return {-5, 0} end
  if expected and not positiveLong(expected) then return {-5, 0} end
  if not requireType(stockKey, 'string') or not requireType(users, 'hash')
      or not requireType(statusKey, 'string') or not requireType(payloads, 'hash')
      or not requireType(due, 'zset') or not requireType(revision, 'string')
      or not requireType(requests, 'hash') or not requireType(KEYS[9], 'string') then
    return wrongType()
  end
else
  return {-5, 0}
end

local marker = 'ISSUE:' .. user .. ':' .. owner
local indexed = redis.call('HGET', requests, marker)
local ticket = redis.call('GET', KEYS[9])
local old = indexed or ticket
local reverse = redis.call('HGET', requests, id)
local payload = redis.call('HGET', payloads, id)
redis.call('ZSCORE', due, id)

local function forget(previous)
  redis.call('HDEL', payloads, previous)
  redis.call('ZREM', due, previous)
  redis.call('HDEL', requests, previous)
  if indexed == previous then redis.call('HDEL', requests, marker) end
  if ticket == previous then redis.call('DEL', KEYS[9]) end
end

if action == 'complete' then
  if (payload and payload ~= marker) or (reverse and reverse ~= marker) then return {-5, 0} end
  forget(id)
  return {1, 0}
end
if indexed and ticket and indexed ~= ticket then return {-5, 0} end
local status = redis.call('GET', statusKey)
local stock = integer(redis.call('GET', stockKey))
local claimed = integer(redis.call('HGET', users, user) or '0')
if action == 'abort' then
  if not payload and not reverse and old ~= id then return {0, 0} end
  if old ~= id or (payload or reverse) ~= marker or (payload and reverse and payload ~= reverse)
      or not claimed or claimed < 1 or not stock or stock >= 2147483647 then
    return {-5, 0}
  end
  redis.call('INCR', stockKey)
  if claimed == 1 then redis.call('HDEL', users, user) else redis.call('HINCRBY', users, user, -1) end
  forget(id)
  return {1, stock + 1}
end
local expected = ARGV[7]
if expected and expected ~= old then return {-5, 0} end
if status == 'RECONCILE' or not status then return {-5, 0} end
if status ~= '1' then return {-1, 0} end
local ttl = redis.call('TTL', statusKey)
local limit = integer(ARGV[5])
local available = integer(ARGV[6])
if not limit or not available or ttl < 1 then return {-5, 0} end
if old then
  if old == id or not positiveLong(old) then return {-5, 0} end
  local previousPayload = redis.call('HGET', payloads, old)
  local previousReverse = redis.call('HGET', requests, old)
  if not claimed or claimed < 1 or (previousPayload or previousReverse) ~= marker
      or (previousPayload and previousReverse and previousPayload ~= previousReverse) then return {-5, 0} end
  if not expected then return {-6, old} end
end
if not claimed or not stock or stock > available then
  redis.call('SET', statusKey, 'RECONCILE', 'KEEPTTL')
  return {-5, 0}
end
if payload or reverse or redis.call('EXISTS', KEYS[8]) == 1 then return {-4, 0} end
if old then
  forget(old)
else
  if claimed >= limit then return {-2, 0} end
  if stock == 0 then return {-3, 0} end
  stock = redis.call('DECR', stockKey)
  redis.call('HINCRBY', users, user, 1)
end
local clock = redis.call('TIME')
redis.call('HSET', requests, marker, id, id, marker)
redis.call('SET', KEYS[9], id, 'EX', ttl)
redis.call('HSET', payloads, id, marker)
redis.call('ZADD', due, clock[1] * 1000 + math.floor(clock[2] / 1000) + 30000, id)
redis.call('SET', revision, id, 'EX', ttl)
redis.call('EXPIRE', users, ttl)
return {0, stock}
