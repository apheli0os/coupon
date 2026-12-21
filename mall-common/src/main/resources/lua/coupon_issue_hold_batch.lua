local action = ARGV[1]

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

local count = integer(ARGV[2])
if not count or count < 1 or #KEYS ~= 7 + count * 2 then return {-5, 0, '0'} end
local stockKey, users, statusKey = KEYS[1], KEYS[2], KEYS[3]
local payloads, due, revision, requests = KEYS[4], KEYS[5], KEYS[6], KEYS[7]

local function forget(previous, marker, ticketKey, indexed, ticket)
  redis.call('HDEL', payloads, previous)
  redis.call('ZREM', due, previous)
  redis.call('HDEL', requests, previous)
  if indexed == previous then redis.call('HDEL', requests, marker) end
  if ticket == previous then redis.call('DEL', ticketKey) end
end

if action == 'complete' then
  if #ARGV ~= 2 + count * 3 then return {-5, 0, '0'} end
  for i = 1, count do
    local base = 2 + (i - 1) * 3
    if not positiveLong(ARGV[base + 1]) or not positiveLong(ARGV[base + 2]) or not validOwner(ARGV[base + 3]) then
      return {-5, i, '0'}
    end
  end
  if not requireType(payloads, 'hash') or not requireType(due, 'zset') or not requireType(requests, 'hash') then
    return wrongType()
  end
  for i = 1, count do
    if not requireType(KEYS[7 + 2 * i], 'string') then
      return wrongType()
    end
  end
  local plans = {}
  for i = 1, count do
    local base = 2 + (i - 1) * 3
    local id, user, owner = ARGV[base + 1], ARGV[base + 2], ARGV[base + 3]
    local ticketKey = KEYS[7 + 2 * i]
    local marker = 'ISSUE:' .. user .. ':' .. owner
    local payload = redis.call('HGET', payloads, id)
    local reverse = redis.call('HGET', requests, id)
    if (payload and payload ~= marker) or (reverse and reverse ~= marker) then return {-5, i, '0'} end
    local indexed = redis.call('HGET', requests, marker)
    local ticket = redis.call('GET', ticketKey)
    plans[i] = { id = id, marker = marker, ticketKey = ticketKey, indexed = indexed, ticket = ticket }
  end
  for i = 1, count do
    local p = plans[i]
    forget(p.id, p.marker, p.ticketKey, p.indexed, p.ticket)
  end
  return {1, count, '0'}
end

if action ~= 'reserve' or #ARGV ~= 4 + count * 4 then return {-5, 0, '0'} end
local limit = integer(ARGV[3])
local available = integer(ARGV[4])
if not limit or limit < 1 or not available then return {-5, 0, '0'} end
for i = 1, count do
  local base = 4 + (i - 1) * 4
  local id, user, owner, expected = ARGV[base + 1], ARGV[base + 2], ARGV[base + 3], ARGV[base + 4]
  if not positiveLong(id) or not positiveLong(user) or not validOwner(owner) then
    return {-5, i, '0'}
  end
  if expected ~= '' and not positiveLong(expected) then
    return {-5, i, '0'}
  end
end
if not requireType(stockKey, 'string') or not requireType(users, 'hash')
    or not requireType(statusKey, 'string') or not requireType(payloads, 'hash')
    or not requireType(due, 'zset') or not requireType(revision, 'string')
    or not requireType(requests, 'hash') then
  return wrongType()
end
for i = 1, count do
  if not requireType(KEYS[7 + 2 * i], 'string') then
    return wrongType()
  end
end

local status = redis.call('GET', statusKey)
if status == 'RECONCILE' or not status then return {-5, 0, '0'} end
if status ~= '1' then return {-1, 0, '0'} end
local ttl = redis.call('TTL', statusKey)
local stock = integer(redis.call('GET', stockKey))
if ttl < 1 then return {-5, 0, '0'} end
if not stock or stock > available then
  redis.call('SET', statusKey, 'RECONCILE', 'KEEPTTL')
  return {-5, 0, '0'}
end

local simStock = stock
local simClaimed = {}
local seenIds = {}
local seenMarkers = {}
local seenOldIds = {}
local seenTicketKeys = {}
local plans = {}

for i = 1, count do
  local base = 4 + (i - 1) * 4
  local id, user, owner, expected = ARGV[base + 1], ARGV[base + 2], ARGV[base + 3], ARGV[base + 4]
  local tokenKey = KEYS[7 + 2 * i - 1]
  local ticketKey = KEYS[7 + 2 * i]
  local marker = 'ISSUE:' .. user .. ':' .. owner
  if seenIds[id] or seenMarkers[marker] or seenTicketKeys[ticketKey] then return {-4, i, '0'} end
  local indexed = redis.call('HGET', requests, marker)
  local ticket = redis.call('GET', ticketKey)
  if indexed and ticket and indexed ~= ticket then return {-5, i, '0'} end
  local old = indexed or ticket
  if expected ~= '' and expected ~= old then return {-5, i, '0'} end
  local claimed = simClaimed[user]
  if claimed == nil then
    claimed = integer(redis.call('HGET', users, user) or '0')
    if not claimed then
      redis.call('SET', statusKey, 'RECONCILE', 'KEEPTTL')
      return {-5, i, '0'}
    end
  end
  if old then
    if old == id or not positiveLong(old) or seenOldIds[old] then return {-5, i, '0'} end
    local previousPayload = redis.call('HGET', payloads, old)
    local previousReverse = redis.call('HGET', requests, old)
    if claimed < 1 or (previousPayload or previousReverse) ~= marker
        or (previousPayload and previousReverse and previousPayload ~= previousReverse) then
      return {-5, i, '0'}
    end
    if expected == '' then return {-6, i, old} end
    seenOldIds[old] = true
  end
  local payload = redis.call('HGET', payloads, id)
  local reverse = redis.call('HGET', requests, id)
  if payload or reverse or redis.call('EXISTS', tokenKey) == 1 then return {-4, i, '0'} end
  if not old then
    if claimed >= limit then return {-2, i, '0'} end
    if simStock <= 0 then return {-3, i, '0'} end
    simStock = simStock - 1
    claimed = claimed + 1
    simClaimed[user] = claimed
  end
  seenIds[id] = true
  seenMarkers[marker] = true
  seenTicketKeys[ticketKey] = true
  plans[i] = { id = id, user = user, marker = marker, ticketKey = ticketKey, old = old, indexed = indexed, ticket = ticket }
end

for i = 1, count do
  local old = plans[i].old
  if old and seenIds[old] then return {-5, i, '0'} end
end

local clock = redis.call('TIME')
local deadline = clock[1] * 1000 + math.floor(clock[2] / 1000) + 30000
local debits = 0
for i = 1, count do
  local p = plans[i]
  if p.old then
    forget(p.old, p.marker, p.ticketKey, p.indexed, p.ticket)
  else
    debits = debits + 1
    redis.call('HINCRBY', users, p.user, 1)
  end
  redis.call('HSET', requests, p.marker, p.id, p.id, p.marker)
  redis.call('SET', p.ticketKey, p.id, 'EX', ttl)
  redis.call('HSET', payloads, p.id, p.marker)
  redis.call('ZADD', due, deadline, p.id)
end
if debits > 0 then
  redis.call('DECRBY', stockKey, debits)
end
redis.call('SET', revision, plans[count].id, 'EX', ttl)
redis.call('EXPIRE', users, ttl)
return {0, simStock, tostring(count)}
