local bucketCount = tonumber(ARGV[2])
local retryDelay = tonumber(ARGV[3])
local maxAttempts = tonumber(ARGV[4])
local leaseDeadline = tonumber(ARGV[5])
local usersKey = KEYS[bucketCount + 1]
local ownersKey = KEYS[bucketCount + 2]
local dueKey = KEYS[bucketCount + 4]
local quarantineKey = KEYS[bucketCount + 5]
local leasesKey = KEYS[bucketCount + 6]
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)

local function removeDue(orderId)
  redis.call('ZREM', dueKey, orderId)
  redis.call('ZREM', leasesKey, orderId)
end

local function quarantine(reservationKey, orderId, reason, hash)
  if hash then
    redis.call('HSET', reservationKey, 'state', 'QUARANTINED', 'quarantineReason', reason)
  end
  removeDue(orderId)
  redis.call('HSET', quarantineKey, orderId, reason)
  return 6, 0, reason
end

local function retryAllowed(reservationKey)
  local attempts = redis.pcall('HINCRBY', reservationKey, 'attempts', 1)
  return type(attempts) == 'number' and attempts > 0 and attempts <= maxAttempts
end

local function resolve(reservationKey, orderId)
  local deadline = tonumber(redis.call('ZSCORE', dueKey, orderId))
  if leaseDeadline then
    if leaseDeadline <= now or deadline ~= leaseDeadline
        or tonumber(redis.call('ZSCORE', leasesKey, orderId)) ~= leaseDeadline then
      return 1, 0
    end
  end

  local keyType = redis.call('TYPE', reservationKey).ok
  if keyType == 'none' then
    removeDue(orderId)
    return 1, 0
  end
  if keyType ~= 'hash' then
    return quarantine(reservationKey, orderId, 'INVALID_RESERVATION_TYPE', false)
  end

  local fields = redis.call('HMGET', reservationKey, 'state', 'user', 'bucket', 'message')
  local state, userId, bucket, message = fields[1], fields[2], tonumber(fields[3]), fields[4]
  if state == 'COMMITTED' then
    removeDue(orderId)
    return 2, 0
  end
  if state == 'QUARANTINED' then
    removeDue(orderId)
    return 1, 0
  end
  local released = state == 'RESERVATION_EXPIRED' or state == 'DISPATCH_UNCONFIRMED'
  if not leaseDeadline and retryDelay > 0 and (not deadline or deadline > now)
      and (not released or redis.call('ZSCORE', leasesKey, orderId)) then
    return 1, 0
  end
  if not released and state ~= 'PENDING' and state ~= 'PROCESSING' then
    return quarantine(reservationKey, orderId, 'INVALID_STATE', true)
  end
  if not userId or not string.match(userId, '^%d+$') or #userId > 19
      or (#userId == 19 and userId > '9223372036854775807')
      or (#userId > 1 and string.sub(userId, 1, 1) == '0') then
    return quarantine(reservationKey, orderId, 'INVALID_USER', true)
  end
  if not released and (not bucket or bucket < 0 or bucket >= bucketCount or math.floor(bucket) ~= bucket
      or tostring(bucket) ~= fields[3]) then
    return quarantine(reservationKey, orderId, 'INVALID_BUCKET', true)
  end
  if state == 'PROCESSING' then
    if not message or message == '' then
      return quarantine(reservationKey, orderId, 'MISSING_MESSAGE', true)
    end
    if retryDelay == 0 then
      return 2, 0
    end
  end
  if retryDelay > 0 and not retryAllowed(reservationKey) then
    return quarantine(reservationKey, orderId, 'ATTEMPTS_EXHAUSTED', true)
  end
  if state == 'PROCESSING' then
    redis.call('ZADD', dueKey, leaseDeadline or now + retryDelay, orderId)
    redis.call('ZREM', leasesKey, orderId)
    return 3, bucket, userId, message
  end

  if state == 'PENDING' then
    local stockKey = KEYS[bucket + 1]
    if redis.call('HGET', ownersKey, userId) == orderId then
      if redis.call('EXISTS', stockKey) == 1 then
        redis.call('INCR', stockKey)
      end
      redis.call('SREM', usersKey, userId)
      redis.call('HDEL', ownersKey, userId)
    end
    state = retryDelay > 0 and 'RESERVATION_EXPIRED' or 'DISPATCH_UNCONFIRMED'
    redis.call('HSET', reservationKey, 'state', state)
    redis.call('HDEL', reservationKey, 'message', 'bucket')
  end
  if retryDelay > 0 or not released then
    redis.call('ZADD', dueKey, leaseDeadline or now + retryDelay, orderId)
    redis.call('ZREM', leasesKey, orderId)
  end
  return state == 'RESERVATION_EXPIRED' and 4 or 5, userId
end

local firstKey = KEYS[bucketCount + 3]
if not leaseDeadline then
  local status, value = resolve(firstKey, ARGV[1])
  return {status, value}
end

local results = {}
local function append(reservationKey, orderId)
  local status, value, detail, message = resolve(reservationKey, orderId)
  results[#results + 1] = status
  results[#results + 1] = value
  results[#results + 1] = detail or ''
  results[#results + 1] = message or ''
end

append(firstKey, ARGV[1])
for index = 6, #ARGV do
  append(KEYS[bucketCount + index + 1], ARGV[index])
end
return results
