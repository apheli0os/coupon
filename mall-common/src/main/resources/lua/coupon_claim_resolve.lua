local op, id = ARGV[1], ARGV[2]
if op == 'claimBatch' or op == 'completeBatch' then
  if #KEYS ~= #ARGV or #KEYS < 3 or #KEYS > 66 or not tonumber(ARGV[2]) or tonumber(ARGV[2]) <= 0 then
    return redis.error_reply('Invalid claim batch')
  end
  local result = {}
  local t = redis.call('TIME')
  local deadline = t[1] * 1000 + math.floor(t[2] / 1000) + tonumber(ARGV[2])
  for i = 3, #KEYS do
    local member = ARGV[i]
    local current = redis.call('GET', KEYS[i])
    local processing = 'PROCESSING:' .. member
    local consumed = 'CONSUMED:' .. member
    local changed = 0
    if redis.call('HEXISTS', KEYS[1], member) == 1 then
      if op == 'claimBatch' and (current == member or current == 'DISPATCHING:' .. member or current == processing) then
        redis.call('SET', KEYS[i], processing)
        redis.call('ZADD', KEYS[2], deadline, member)
        changed = 1
      elseif op == 'completeBatch' and (current == processing or current == consumed) then
        redis.call('SET', KEYS[i], consumed, 'EX', ARGV[2])
        redis.call('HDEL', KEYS[1], member)
        redis.call('ZREM', KEYS[2], member)
        changed = 1
      end
    end
    result[#result+1] = changed
  end
  return result
end
local state = redis.call('GET', KEYS[1])
local reserved = 'RESERVED:' .. id
local dispatching = 'DISPATCHING:' .. id
local processing = 'PROCESSING:' .. id
local consumed = 'CONSUMED:' .. id
local pending = redis.call('HEXISTS', KEYS[2], id) == 1
if not pending then
  if op == 'release' and state == consumed then return {2, 0} end
  return {0, 0}
end
local function forget()
  redis.call('HDEL', KEYS[2], id)
  redis.call('ZREM', KEYS[3], id)
end
local function nowMillis()
  local t = redis.call('TIME')
  return t[1] * 1000 + math.floor(t[2] / 1000)
end
if op == 'dispatch' then
  if state ~= reserved then return {0, 0} end
  redis.call('SET', KEYS[1], dispatching)
  redis.call('ZADD', KEYS[3], nowMillis() + tonumber(ARGV[4]), id)
  return {1, 0}
end
if op == 'claim' then
  if state ~= id and state ~= dispatching and state ~= processing then return {0, 0} end
  redis.call('SET', KEYS[1], processing)
  redis.call('ZADD', KEYS[3], nowMillis() + tonumber(ARGV[4]), id)
  return {1, 0}
end
if op == 'complete' then
  if state ~= processing and state ~= consumed then return {0, 0} end
  redis.call('SET', KEYS[1], consumed, 'EX', ARGV[5])
  forget()
  return {1, 0}
end
if op == 'recover' then
  local due = redis.call('ZSCORE', KEYS[3], id)
  local now = nowMillis()
  if not due or tonumber(due) > now then return {0, 0} end
  if state == consumed or (not state and redis.call('EXISTS', KEYS[6]) == 1) then
    forget()
    return {0, 0}
  end
  if state == id or state == dispatching or state == processing or not state then
    redis.call('SET', KEYS[1], processing)
    redis.call('ZADD', KEYS[3], now + tonumber(ARGV[4]), id)
    return {3, 0}
  end
elseif op ~= 'release' then
  return redis.error_reply('Unknown coupon claim operation')
end
if state == processing or state == consumed then return {2, 0} end
if state ~= reserved and state ~= dispatching and state ~= id then return {0, 0} end
local claimed = tonumber(redis.call('HGET', KEYS[5], ARGV[3]) or '0')
if claimed > 0 then
  if redis.call('EXISTS', KEYS[4]) == 1 then redis.call('INCR', KEYS[4]) end
  if claimed == 1 then
    redis.call('HDEL', KEYS[5], ARGV[3])
  else
    redis.call('HINCRBY', KEYS[5], ARGV[3], -1)
  end
end
redis.call('SET', KEYS[6], '1', 'EX', ARGV[6])
redis.call('DEL', KEYS[1])
forget()
return {1, 0}
