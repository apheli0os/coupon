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

local function nonNegativeLong(raw)
  if raw == '0' then return true end
  return positiveLong(raw)
end

local function requireType(key, expected)
  local actual = redis.call('TYPE', key)['ok']
  return actual == 'none' or actual == expected
end

local function wrongType()
  return redis.error_reply('WRONGTYPE Operation against a key holding the wrong kind of value')
end

local function parseStatus(status)
  if not status or string.sub(status, 1, 2) ~= 'K:' then return nil, nil end
  local second = string.find(status, ':', 3, true)
  if not second then return nil, nil end
  return string.sub(status, 3, second - 1), string.sub(status, second + 1)
end

local function laneCount(raw)
  if not raw then return 1 end
  local count = integer(raw)
  if count == 1 or count == 2 or count == 4 or count == 8 then return count end
  return nil
end

if action == 'publish' then
  local bucketCount = integer(ARGV[2])
  local totalStock = integer(ARGV[3])
  local epoch = ARGV[4]
  local ttlSeconds = integer(ARGV[5])
  local openNow = ARGV[6]
  local runId = ARGV[7]
  local lanes = laneCount(ARGV[8])
  if not bucketCount or bucketCount < 1 or not totalStock or totalStock < 1
      or not positiveLong(epoch) or not ttlSeconds or ttlSeconds < 1
      or (openNow ~= '0' and openNow ~= '1') or not runId or #runId == 0
      or not lanes
      or bucketCount % lanes ~= 0
      or #KEYS ~= bucketCount + 10 then
    return {'ERR', 'INVALID_ARGS'}
  end
  local statusKey = KEYS[bucketCount + 1]
  local metaKey = KEYS[bucketCount + 2]
  local slotKey = KEYS[bucketCount + 3]
  local reclaimedKey = KEYS[bucketCount + 4]
  local slotVerKey = KEYS[bucketCount + 5]
  local slotOwnersKey = KEYS[bucketCount + 6]
  local seqKey = KEYS[bucketCount + 7]
  local usersKey = KEYS[bucketCount + 8]
  local ownersKey = KEYS[bucketCount + 9]
  local dueKey = KEYS[bucketCount + 10]
  for i = 1, bucketCount do
    if not requireType(KEYS[i], 'string') then return wrongType() end
  end
  if not requireType(statusKey, 'string') or not requireType(metaKey, 'hash')
      or not requireType(slotKey, 'string') or not requireType(reclaimedKey, 'list')
      or not requireType(slotVerKey, 'hash') or not requireType(slotOwnersKey, 'hash')
      or not requireType(seqKey, 'string') or not requireType(usersKey, 'set')
      or not requireType(ownersKey, 'hash') or not requireType(dueKey, 'zset') then
    return wrongType()
  end
  local existingStatus = redis.call('GET', statusKey)
  local anyStateExists = redis.call('EXISTS', metaKey) == 1
      or redis.call('EXISTS', slotKey) == 1
      or redis.call('EXISTS', seqKey) == 1
      or redis.call('EXISTS', slotVerKey) == 1
      or redis.call('EXISTS', slotOwnersKey) == 1
      or redis.call('EXISTS', usersKey) == 1
      or redis.call('EXISTS', ownersKey) == 1
  if existingStatus then
    local phase, existingEpoch = parseStatus(existingStatus)
    if not phase then return {'CONFLICT_MODE', existingStatus} end
    if phase == '2' then return {'ENDED', existingEpoch} end
    if laneCount(redis.call('HGET', metaKey, 'lanes')) ~= lanes then return {'CONFLICT_MODE', existingStatus} end
    local existingRunId = redis.call('HGET', metaKey, 'runId')
    local existingSeq = redis.call('GET', seqKey)
    if openNow == '1' and phase == '0' and existingRunId == runId and existingSeq == '0' then
      redis.call('SET', statusKey, 'K:1:' .. existingEpoch, 'EX', ttlSeconds)
      return {'OK', existingEpoch}
    end
    return {'CONFLICT_EXISTING', existingStatus}
  end
  if anyStateExists then
    return {'CONFLICT_MISSING_STATUS', 'RECONCILE_REQUIRED'}
  end
  local base = math.floor(totalStock / bucketCount)
  local rem = totalStock % bucketCount
  for i = 0, bucketCount - 1 do
    local share = base + (i < rem and 1 or 0)
    redis.call('SET', KEYS[i + 1], share, 'EX', ttlSeconds)
  end
  local phase = openNow == '1' and '1' or '0'
  redis.call('SET', statusKey, 'K:' .. phase .. ':' .. epoch, 'EX', ttlSeconds)
  redis.call('HSET', metaKey, 'mode', 'redis-kafka-durable', 'epoch', epoch,
    'totalStock', tostring(totalStock), 'runId', runId, 'lanes', tostring(lanes))
  redis.call('EXPIRE', metaKey, ttlSeconds)
  redis.call('SET', slotKey, '0', 'EX', ttlSeconds)
  redis.call('SET', seqKey, '0', 'EX', ttlSeconds)
  redis.call('HSET', slotVerKey, '_init', '1')
  if lanes > 1 then
    for l = 0, lanes - 1 do
      redis.call('HSET', slotVerKey, '_cursor:' .. tostring(l), '0')
    end
  end
  redis.call('EXPIRE', slotVerKey, ttlSeconds)
  return {'OK', epoch}
end

if action == 'activate' then
  if #KEYS ~= 4 then return {'ERR', 'INVALID_KEYS'} end
  local statusKey, metaKey, slotKey, seqKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
  local ttlSeconds = integer(ARGV[2])
  local expectedRunId = ARGV[3]
  if not ttlSeconds or ttlSeconds < 1 or not expectedRunId or #expectedRunId == 0 then
    return {'ERR', 'INVALID_ARGS'}
  end
  if not requireType(statusKey, 'string') or not requireType(metaKey, 'hash')
      or not requireType(slotKey, 'string') or not requireType(seqKey, 'string') then
    return wrongType()
  end
  local phase, epoch = parseStatus(redis.call('GET', statusKey))
  local lanes = laneCount(redis.call('HGET', metaKey, 'lanes'))
  if not lanes or lanes ~= laneCount(ARGV[4]) then return {'FENCE_MISMATCH', 'LANES'} end
  if (phase ~= '0' and phase ~= '1') or not epoch then return {'REJECTED', phase or 'NONE'} end
  local metaRunId = redis.call('HGET', metaKey, 'runId')
  if metaRunId ~= expectedRunId or redis.call('EXISTS', slotKey) == 0 or redis.call('EXISTS', seqKey) == 0 then
    redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
    return {'FENCE_MISMATCH', metaRunId or 'NONE'}
  end
  if phase == '1' then return {'OK', epoch} end
  redis.call('SET', statusKey, 'K:1:' .. epoch, 'EX', ttlSeconds)
  redis.call('EXPIRE', metaKey, ttlSeconds)
  return {'OK', epoch}
end

if action == 'pause' then
  if #KEYS ~= 1 then return {'ERR', 'INVALID_KEYS'} end
  local statusKey = KEYS[1]
  if not requireType(statusKey, 'string') then return wrongType() end
  local phase, epoch = parseStatus(redis.call('GET', statusKey))
  if not phase or not epoch then return {'SKIPPED', 'NONE'} end
  if phase == '2' then return {'SKIPPED', 'ENDED'} end
  redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
  return {'PAUSED', epoch}
end

if action == 'reserve' or action == 'reserve_current' then
  local bucketCount = integer(ARGV[2])
  local startBucket = integer(ARGV[3])
  local userId = ARGV[4]
  local orderId = ARGV[5]
  local requestKey = ARGV[6]
  local pendingMs = integer(ARGV[7])
  local receiptTtlMs = integer(ARGV[8])
  local payload = ARGV[9]
  local expectedRunId = ARGV[10]
  local minSeqRaw = ARGV[11]
  if not bucketCount or bucketCount < 1 or not startBucket or not positiveLong(userId)
      or not orderId or #orderId == 0 or not requestKey or #requestKey == 0
      or not pendingMs or pendingMs < 100 or not receiptTtlMs or receiptTtlMs < 1000
      or not payload or not expectedRunId or #expectedRunId == 0
      or not nonNegativeLong(minSeqRaw) or #KEYS ~= bucketCount + 12 then
    return {'ERR', 'INVALID_ARGS'}
  end
  if action == 'reserve_current' then
    local server = redis.pcall('INFO', 'server')
    local live = type(server) == 'string' and string.match(server, '\r\nrun_id:([0-9a-f]+)\r\n')
    if not live or #live ~= 40 then return {'IDENTITY_UNAVAILABLE'} end
    expectedRunId = live
  end
  local minSeq = tonumber(minSeqRaw)
  local statusKey = KEYS[bucketCount + 1]
  local metaKey = KEYS[bucketCount + 2]
  local slotKey = KEYS[bucketCount + 3]
  local reclaimedKey = KEYS[bucketCount + 4]
  local slotVerKey = KEYS[bucketCount + 5]
  local slotOwnersKey = KEYS[bucketCount + 6]
  local seqKey = KEYS[bucketCount + 7]
  local usersKey = KEYS[bucketCount + 8]
  local ownersKey = KEYS[bucketCount + 9]
  local reqKey = KEYS[bucketCount + 10]
  local resKey = KEYS[bucketCount + 11]
  local dueKey = KEYS[bucketCount + 12]
  for i = 1, bucketCount do
    if not requireType(KEYS[i], 'string') then return wrongType() end
  end
  if not requireType(statusKey, 'string') or not requireType(metaKey, 'hash')
      or not requireType(slotKey, 'string') or not requireType(reclaimedKey, 'list')
      or not requireType(slotVerKey, 'hash') or not requireType(slotOwnersKey, 'hash')
      or not requireType(seqKey, 'string') or not requireType(usersKey, 'set')
      or not requireType(ownersKey, 'hash') or not requireType(reqKey, 'hash')
      or not requireType(resKey, 'hash') or not requireType(dueKey, 'zset') then
    return wrongType()
  end
  local status = redis.call('GET', statusKey)
  local phase, epoch = parseStatus(status)
  if phase == 'PAUSED' or phase == 'RECONCILE' or phase == 'CLOSING' then return {'PAUSED', epoch or '0'} end
  if phase ~= '1' or not epoch then return {'NOT_ACTIVE', status or 'NONE'} end
  local meta = redis.call('HMGET', metaKey, 'epoch', 'totalStock', 'runId', 'lanes')
  local metaEpoch, totalStock, metaRunId = meta[1], integer(meta[2]), meta[3]
  local lanes = laneCount(meta[4])
  if lanes and lanes ~= laneCount(ARGV[12]) then return {'FENCE_MISMATCH', 'LANES'} end
  local rawSlotCursor = redis.call('GET', slotKey)
  local rawSeq = redis.call('GET', seqKey)
  local verInit = redis.call('HGET', slotVerKey, '_init')
  local ttl = redis.call('PTTL', statusKey)
  if not metaEpoch or metaEpoch ~= epoch or not totalStock or totalStock < 1
      or not lanes
      or bucketCount % lanes ~= 0
      or not rawSlotCursor or not rawSeq or verInit ~= '1' or ttl < 1 then
    redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
    return {'PAUSED', 'MISSING_STATE'}
  end
  local slotCursor = integer(rawSlotCursor)
  local currentSeq = tonumber(rawSeq)
  if not slotCursor or not nonNegativeLong(rawSeq) then
    redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
    return {'PAUSED', 'CORRUPT_STATE'}
  end
  if not metaRunId or metaRunId ~= expectedRunId or currentSeq < minSeq then
    redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
    return {'FENCE_MISMATCH', metaRunId or 'NONE'}
  end
  local existingReq = redis.call('HMGET', reqKey, 'orderId', 'state', 'epoch', 'slot', 'version', 'seq', 'partition', 'offset')
  if existingReq[1] then
    return {'REPLAY', existingReq[1], existingReq[2] or 'RESERVED_PENDING', existingReq[3] or '0',
            existingReq[4] or '0', existingReq[5] or '0', existingReq[6] or '0',
            existingReq[7] or '-1', existingReq[8] or '-1'}
  end
  if redis.call('SISMEMBER', usersKey, userId) == 1 or redis.call('HEXISTS', ownersKey, userId) == 1 then
    return {'DUPLICATE', redis.call('HGET', ownersKey, userId) or ''}
  end
  if redis.call('EXISTS', resKey) == 1 or redis.call('ZSCORE', dueKey, orderId) then
    return {'CONFLICT', orderId}
  end
  local lane = lanes == 1 and 0 or (startBucket % lanes)
  local chosen = -1
  local scanSteps = math.floor(bucketCount / lanes)
  for i = 0, scanSteps - 1 do
    local idx = (startBucket + i * lanes) % bucketCount
    local stock = integer(redis.call('GET', KEYS[idx + 1]))
    if stock and stock > 0 then
      chosen = idx
      break
    end
  end
  if chosen < 0 then return {'SOLD_OUT', epoch} end

  local allocatedSlot = nil
  local reclaimedRaw = redis.call('LINDEX', reclaimedKey, 0)
  if reclaimedRaw then
    local candidate = integer(reclaimedRaw)
    if not candidate or candidate < 1 or candidate > totalStock
        or (lanes > 1 and ((candidate - 1) % lanes) ~= lane)
        or redis.call('HEXISTS', slotOwnersKey, tostring(candidate)) == 1 then
      redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
      return {'PAUSED', 'CORRUPT_RECLAIMED_SLOT'}
    end
    redis.call('LPOP', reclaimedKey)
    allocatedSlot = candidate
  elseif lanes > 1 then
    local laneCursorField = '_cursor:' .. tostring(lane)
    local rawLaneCursor = redis.call('HGET', slotVerKey, laneCursorField)
    local laneCursor = rawLaneCursor and integer(rawLaneCursor) or 0
    local candidate = laneCursor * lanes + lane + 1
    if candidate > totalStock then
      redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
      return {'PAUSED', 'SLOT_EXHAUSTED'}
    end
    if redis.call('HEXISTS', slotOwnersKey, tostring(candidate)) == 1 then
      redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
      return {'PAUSED', 'CORRUPT_SLOT_OWNER'}
    end
    redis.call('HINCRBY', slotVerKey, laneCursorField, 1)
    redis.call('INCR', slotKey)
    allocatedSlot = candidate
  else
    if slotCursor >= totalStock then
      redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
      return {'PAUSED', 'SLOT_EXHAUSTED'}
    end
    local candidate = slotCursor + 1
    if redis.call('HEXISTS', slotOwnersKey, tostring(candidate)) == 1 then
      redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL')
      return {'PAUSED', 'CORRUPT_SLOT_OWNER'}
    end
    allocatedSlot = redis.call('INCR', slotKey)
  end

  local slotStr = tostring(allocatedSlot)
  local nextVer = redis.call('HINCRBY', slotVerKey, slotStr, 1)
  local nextSeq = redis.call('INCR', seqKey)
  redis.call('DECR', KEYS[chosen + 1])
  redis.call('SADD', usersKey, userId)
  redis.call('HSET', ownersKey, userId, orderId)
  redis.call('HSET', slotOwnersKey, slotStr, orderId)
  local now = redis.call('TIME')
  local deadline = now[1] * 1000 + math.floor(now[2] / 1000) + pendingMs
  redis.call('HSET', resKey,
    'state', 'RESERVED_PENDING',
    'orderId', orderId,
    'userId', userId,
    'requestKey', requestKey,
    'bucket', tostring(chosen),
    'epoch', epoch,
    'slot', slotStr,
    'version', tostring(nextVer),
    'seq', tostring(nextSeq),
    'payload', payload)
  redis.call('PEXPIRE', resKey, receiptTtlMs)
  redis.call('HSET', reqKey,
    'orderId', orderId,
    'state', 'RESERVED_PENDING',
    'epoch', epoch,
    'slot', slotStr,
    'version', tostring(nextVer),
    'seq', tostring(nextSeq),
    'partition', '-1',
    'offset', '-1')
  redis.call('PEXPIRE', reqKey, receiptTtlMs)
  redis.call('ZADD', dueKey, deadline, orderId)
  redis.call('PEXPIRE', usersKey, ttl)
  redis.call('PEXPIRE', ownersKey, ttl)
  redis.call('PEXPIRE', slotKey, ttl)
  redis.call('PEXPIRE', seqKey, ttl)
  redis.call('PEXPIRE', slotVerKey, ttl)
  redis.call('PEXPIRE', slotOwnersKey, ttl)
  redis.call('PEXPIRE', dueKey, ttl)
  if redis.call('EXISTS', reclaimedKey) == 1 then
    redis.call('PEXPIRE', reclaimedKey, ttl)
  end
  return {'RESERVED', orderId, epoch, slotStr, tostring(nextVer), tostring(nextSeq), tostring(chosen)}
end

if action == 'mark_acked' then
  if #KEYS ~= 3 then return {'ERR', 'INVALID_KEYS'} end
  local resKey, reqKey, dueKey = KEYS[1], KEYS[2], KEYS[3]
  local orderId, userId, requestKey = ARGV[2], ARGV[3], ARGV[4]
  local epoch, slot, version = ARGV[5], ARGV[6], ARGV[7]
  local partition, offset, payload = ARGV[8], ARGV[9], ARGV[10]
  if not orderId or not positiveLong(userId) or not requestKey
      or not positiveLong(epoch) or not integer(slot) or not integer(version)
      or not partition or not offset then
    return {'ERR', 'INVALID_ARGS'}
  end
  if not requireType(resKey, 'hash') or not requireType(reqKey, 'hash') or not requireType(dueKey, 'zset') then
    return wrongType()
  end
  local resFields = redis.call('HMGET', resKey, 'state', 'orderId', 'userId', 'requestKey', 'epoch', 'slot', 'version')
  local state = resFields[1]
  if not state then return {'MISSING', orderId} end
  if resFields[2] ~= orderId or resFields[3] ~= userId or resFields[4] ~= requestKey
      or resFields[5] ~= epoch or resFields[6] ~= slot or resFields[7] ~= version then
    return {'MISMATCH', orderId}
  end
  local reqFields = redis.call('HMGET', reqKey, 'orderId', 'epoch', 'slot', 'version', 'state')
  if reqFields[1] ~= orderId or reqFields[2] ~= epoch or reqFields[3] ~= slot or reqFields[4] ~= version then
    return {'MISMATCH', orderId}
  end
  if state == 'RELEASED' or reqFields[5] == 'RELEASED' then return {'RELEASED', orderId} end
  if state == 'QUARANTINED' or reqFields[5] == 'QUARANTINED' then return {'QUARANTINED', orderId} end
  if state == 'ORDER_CREATED' or reqFields[5] == 'ORDER_CREATED' then return {'ORDER_CREATED', orderId} end
  redis.call('HSET', resKey, 'state', 'KAFKA_ACKED', 'partition', partition, 'offset', offset)
  if payload and #payload > 0 then
    redis.call('HSET', resKey, 'payload', payload)
  end
  redis.call('HSET', reqKey, 'state', 'KAFKA_ACKED', 'partition', partition, 'offset', offset)
  redis.call('ZREM', dueKey, orderId)
  return {'OK', state}
end

if action == 'complete_batch' then
  local count = (#KEYS - 1) / 2
  if count < 2 or count > 32 or count % 1 ~= 0 or #ARGV ~= 1 + count * 6 then
    return {'ERR', 'INVALID_BATCH'}
  end
  if not requireType(KEYS[1], 'zset') then return wrongType() end
  local seen = {}
  for i = 0, count - 1 do
    local k, a = 2 + i * 2, 2 + i * 6
    local order, user, request = ARGV[a], ARGV[a+1], ARGV[a+2]
    local epoch, slot, version = ARGV[a+3], ARGV[a+4], ARGV[a+5]
    if order == '' or request == '' or seen[order] or not positiveLong(user) or not positiveLong(epoch)
        or not integer(slot) or not integer(version) or slot == '0' or version == '0' then
      return {'ERR', 'INVALID_ARGS'}
    end
    seen[order] = true
    local res = redis.call('HMGET', KEYS[k], 'orderId', 'userId', 'requestKey', 'epoch', 'slot', 'version', 'state')
    local req = redis.call('HMGET', KEYS[k+1], 'orderId', 'epoch', 'slot', 'version', 'state')
    if res[1] ~= order or res[2] ~= user or res[3] ~= request or res[4] ~= epoch or res[5] ~= slot
        or res[6] ~= version or req[1] ~= order or req[2] ~= epoch or req[3] ~= slot or req[4] ~= version
        or res[7] ~= req[5] or (res[7] ~= 'RESERVED_PENDING' and res[7] ~= 'KAFKA_ACKED' and res[7] ~= 'ORDER_CREATED') then
      return {'MISMATCH', order}
    end
  end
  local completed = {}
  for i = 0, count - 1 do
    local k = 2 + i * 2
    redis.call('HSET', KEYS[k], 'state', 'ORDER_CREATED')
    redis.call('HSET', KEYS[k+1], 'state', 'ORDER_CREATED')
    completed[i+1] = ARGV[2 + i * 6]
  end
  redis.call('ZREM', KEYS[1], unpack(completed))
  return {'OK', tostring(count)}
end

if action == 'complete' then
  if #KEYS ~= 3 then return {'ERR', 'INVALID_KEYS'} end
  local resKey, reqKey, dueKey = KEYS[1], KEYS[2], KEYS[3]
  local orderId, userId, requestKey = ARGV[2], ARGV[3], ARGV[4]
  local epoch, slot, version = ARGV[5], ARGV[6], ARGV[7]
  if not orderId or not positiveLong(userId) or not requestKey
      or not positiveLong(epoch) or not integer(slot) or not integer(version) then
    return {'ERR', 'INVALID_ARGS'}
  end
  if not requireType(resKey, 'hash') or not requireType(reqKey, 'hash') or not requireType(dueKey, 'zset') then
    return wrongType()
  end
  local f = redis.call('HMGET', resKey, 'state', 'orderId', 'userId', 'requestKey', 'epoch', 'slot', 'version')
  local rf = redis.call('HMGET', reqKey, 'orderId', 'epoch', 'slot', 'version', 'state')
  if redis.call('EXISTS', resKey) == 1 and (not f[1] or f[2] ~= orderId or f[3] ~= userId or f[4] ~= requestKey
      or f[5] ~= epoch or f[6] ~= slot or f[7] ~= version) then
    return {'MISMATCH', orderId}
  end
  if redis.call('EXISTS', reqKey) == 1 and (rf[1] ~= orderId or rf[2] ~= epoch or rf[3] ~= slot or rf[4] ~= version or not rf[5]) then
    return {'MISMATCH', orderId}
  end
  if f[1] == 'RELEASED' or rf[5] == 'RELEASED' then return {'NOOP', orderId} end
  if f[1] == 'QUARANTINED' or rf[5] == 'QUARANTINED' then return {'MISMATCH', orderId} end
  if not f[1] and not rf[5] then return {'NOOP', orderId} end
  if f[1] then
    redis.call('HSET', resKey, 'state', 'ORDER_CREATED')
    redis.call('ZREM', dueKey, orderId)
  end
  if rf[5] then redis.call('HSET', reqKey, 'state', 'ORDER_CREATED') end
  return {'OK', orderId}
end

if action == 'release' then
  if #KEYS ~= 10 then return {'ERR', 'INVALID_KEYS'} end
  local stockKey, usersKey, ownersKey, slotOwnersKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
  local reclaimedKey, resKey, reqKey, dueKey = KEYS[5], KEYS[6], KEYS[7], KEYS[8]
  local orderId, userId, requestKey = ARGV[2], ARGV[3], ARGV[4]
  local epoch, slot, version, reason = ARGV[5], ARGV[6], ARGV[7], ARGV[8]
  if not orderId or not positiveLong(userId) or not requestKey
      or not positiveLong(epoch) or not integer(slot) or not integer(version) or not integer(ARGV[9]) then
    return {'ERR', 'INVALID_ARGS'}
  end
  if not requireType(stockKey, 'string') or not requireType(usersKey, 'set')
      or not requireType(ownersKey, 'hash') or not requireType(slotOwnersKey, 'hash')
      or not requireType(reclaimedKey, 'list') or not requireType(resKey, 'hash')
      or not requireType(reqKey, 'hash') or not requireType(dueKey, 'zset') or not requireType(KEYS[9], 'string')
      or not requireType(KEYS[10], 'hash') then
    return wrongType()
  end
  local res = redis.call('HMGET', resKey, 'state', 'orderId', 'userId', 'requestKey', 'epoch', 'slot', 'version', 'bucket', 'returnTarget')
  if not res[1] then return {'MISSING', orderId} end
  if res[2] ~= orderId or res[3] ~= userId or res[4] ~= requestKey or res[5] ~= epoch
      or res[6] ~= slot or res[7] ~= version or res[8] ~= ARGV[9] then
    return {'MISMATCH', orderId}
  end
  if res[1] == 'RELEASED' then
    return {res[9] == 'SKU' and 'RETURN_TO_SKU' or 'ALREADY_RELEASED', orderId}
  end
  local meta = redis.call('HMGET', KEYS[10], 'epoch', 'lanes')
  local lanes = laneCount(meta[2])
  if not lanes or lanes ~= integer(ARGV[10]) or meta[1] ~= epoch
      or (integer(slot) - 1) % lanes ~= integer(ARGV[9]) % lanes then
    return {'MISMATCH', orderId}
  end
  local phase, currentEpoch = parseStatus(redis.call('GET', KEYS[9]))
  local req = redis.call('HMGET', reqKey, 'orderId', 'epoch', 'slot', 'version', 'state')
  if currentEpoch ~= epoch or (phase ~= '1' and phase ~= 'CLOSING' and phase ~= 'PAUSED' and phase ~= '2')
      or req[1] ~= orderId or req[2] ~= epoch or req[3] ~= slot or req[4] ~= version
      or req[5] ~= res[1] or (res[1] ~= 'ORDER_CREATED' and res[1] ~= 'KAFKA_ACKED' and res[1] ~= 'RESERVED_PENDING')
      or redis.call('HGET', ownersKey, userId) ~= orderId or redis.call('HGET', slotOwnersKey, slot) ~= orderId then
    return {'MISMATCH', orderId}
  end
  local closed = phase == '2'
  local ttl = redis.call('PTTL', KEYS[9])
  if ttl < 1 or (not closed and not integer(redis.call('GET', stockKey))) then return {'CORRUPT', orderId} end
  redis.call('HSET', resKey, 'state', 'RELEASED', 'releaseReason', reason or 'CANCELLED', 'returnTarget', closed and 'SKU' or 'ACTIVITY')
  redis.call('HSET', reqKey, 'state', 'RELEASED')
  redis.call('ZREM', dueKey, orderId)
  redis.call('HDEL', ownersKey, userId)
  redis.call('HDEL', slotOwnersKey, slot)
  redis.call('SREM', usersKey, userId)
  if closed then return {'RETURN_TO_SKU', orderId} end
  redis.call('RPUSH', reclaimedKey, slot)
  redis.call('PEXPIRE', reclaimedKey, ttl)
  redis.call('INCR', stockKey)
  return {'RELEASED', orderId}
end

if action == 'quarantine' then
  if #KEYS ~= 5 then return {'ERR', 'INVALID_KEYS'} end
  local statusKey, resKey, reqKey, dueKey, quarantineKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]
  local orderId, userId, requestKey = ARGV[2], ARGV[3], ARGV[4]
  local epoch, slot, version, reason = ARGV[5], ARGV[6], ARGV[7], ARGV[8]
  if not orderId or not positiveLong(userId) or not requestKey
      or not positiveLong(epoch) or not integer(slot) or not integer(version) then
    return {'ERR', 'INVALID_ARGS'}
  end
  if not requireType(statusKey, 'string') or not requireType(resKey, 'hash')
      or not requireType(reqKey, 'hash') or not requireType(dueKey, 'zset')
      or not requireType(quarantineKey, 'hash') then
    return wrongType()
  end
  local phase, statusEpoch = parseStatus(redis.call('GET', statusKey))
  if phase and statusEpoch and phase ~= '2' then
    redis.call('SET', statusKey, 'K:PAUSED:' .. statusEpoch, 'KEEPTTL')
  end
  local function terminal(key)
    local identity = redis.call('HMGET', key, 'orderId', 'epoch', 'slot', 'version', 'state')
    return identity[1] == orderId and identity[2] == epoch and identity[3] == slot
        and identity[4] == version and (identity[5] == 'ORDER_CREATED' or identity[5] == 'RELEASED')
  end
  if terminal(resKey) or terminal(reqKey) then
    return {'TERMINAL', orderId}
  end
  if redis.call('EXISTS', resKey) == 1 then
    local f = redis.call('HMGET', resKey, 'orderId', 'userId', 'requestKey', 'epoch', 'slot', 'version')
    if f[1] == orderId and f[2] == userId and f[3] == requestKey
        and f[4] == epoch and f[5] == slot and f[6] == version then
      redis.call('HSET', resKey, 'state', 'QUARANTINED', 'quarantineReason', reason or 'CONFLICT')
    end
  end
  if redis.call('EXISTS', reqKey) == 1 then
    local rf = redis.call('HMGET', reqKey, 'orderId', 'epoch', 'slot', 'version')
    if rf[1] == orderId and rf[2] == epoch and rf[3] == slot and rf[4] == version then
      redis.call('HSET', reqKey, 'state', 'QUARANTINED')
    end
  end
  redis.call('ZREM', dueKey, orderId)
  redis.call('HSET', quarantineKey, orderId, reason or 'CONFLICT')
  return {'QUARANTINED', orderId}
end

if action == 'close' then
  local bucketCount = integer(ARGV[2])
  local ttlSeconds = integer(ARGV[3])
  if not bucketCount or bucketCount < 1 or not ttlSeconds or ttlSeconds < 1 or #KEYS ~= bucketCount + 6 then
    return {'ERR', 'INVALID_ARGS'}
  end
  local statusKey = KEYS[bucketCount + 1]
  local dueKey = KEYS[bucketCount + 2]
  local quarantineKey = KEYS[bucketCount + 3]
  local metaKey = KEYS[bucketCount + 4]
  for i = 1, bucketCount do
    if not requireType(KEYS[i], 'string') then return wrongType() end
  end
  if not requireType(statusKey, 'string') or not requireType(dueKey, 'zset')
      or not requireType(quarantineKey, 'hash') or not requireType(metaKey, 'hash') then
    return wrongType()
  end
  local phase, epoch = parseStatus(redis.call('GET', statusKey))
  if not phase or not epoch then return {'NOT_OWNED', '0'} end
  if phase ~= '0' and phase ~= '1' and phase ~= 'CLOSING' and phase ~= '2' then return {'FROZEN', '0'} end
  local meta = redis.call('HMGET', metaKey, 'epoch', 'totalStock', 'closedRemaining', 'runId', 'closedSeq')
  local server = redis.pcall('INFO', 'server')
  local live = type(server) == 'string' and string.match(server, '\r\nrun_id:([0-9a-f]+)\r\n')
  local seq = redis.call('GET', KEYS[bucketCount + 5])
  if not live or #live ~= 40 or live ~= meta[4] or not nonNegativeLong(seq) then
    if phase ~= '2' then redis.call('SET', statusKey, 'K:PAUSED:' .. epoch, 'KEEPTTL') end
    return {'FROZEN', '0'}
  end
  if meta[1] ~= epoch or not integer(meta[2]) then return {'CORRUPT', '0'} end
  if phase == '2' then
    if not integer(meta[3]) or integer(meta[3]) > integer(meta[2]) then return {'CORRUPT', '0'} end
    if meta[5] ~= seq then return {'FROZEN', '0'} end
    return {'ALREADY_CLOSED', meta[3], seq}
  end
  if redis.call('ZCARD', dueKey) > 0 or redis.call('HLEN', quarantineKey) > 0 then
    redis.call('SET', statusKey, 'K:CLOSING:' .. epoch, 'EX', ttlSeconds)
    return {'PENDING_WORK', '0'}
  end
  local remaining = 0
  for i = 1, bucketCount do
    local stock = integer(redis.call('GET', KEYS[i]))
    if not stock then return {'CORRUPT', '0'} end
    remaining = remaining + stock
  end
  local occupied = redis.call('HLEN', KEYS[bucketCount + 6])
  if remaining + occupied ~= integer(meta[2]) or occupied > tonumber(seq) then return {'CORRUPT', '0'} end
  redis.call('HSET', metaKey, 'closedRemaining', tostring(remaining), 'closedSeq', seq)
  redis.call('EXPIRE', metaKey, ttlSeconds)
  for i = 1, bucketCount do
    redis.call('SET', KEYS[i], '0', 'EX', ttlSeconds)
  end
  redis.call('SET', statusKey, 'K:2:' .. epoch, 'EX', ttlSeconds)
  return {'CLOSED', tostring(remaining), seq}
end

return {'ERR', 'UNKNOWN_ACTION'}
