local function release(keys, args)
  if keys[8] and string.sub(redis.call('GET', keys[8]) or '', 1, 2) == 'D:' then
    return {-1, 0}
  end
  local owner = redis.call('HGET', keys[5], args[1])
  local guard = redis.call('GET', keys[3])
  if guard and guard ~= '1' and guard ~= '2' then
    return {-1, 0}
  end
  if owner and owner ~= args[2] then
    return {1, tonumber(redis.call('GET', keys[1])) or 0}
  end
  if guard then
    if owner then
      return {-1, 0}
    end
    return {tonumber(guard), tonumber(redis.call('GET', keys[1])) or 0}
  end

  local stock = redis.call('GET', keys[1])
  if not stock or (stock ~= '0' and not string.match(stock, '^[1-9]%d*$'))
      or #stock > 19 or (#stock == 19 and stock >= '9223372036854775807') then
    return {-1, 0}
  end
  local member = redis.call('SISMEMBER', keys[2], args[1])
  if not owner and member == 0 then
    return {-1, 0}
  end
  local token = redis.call('GET', keys[4])
  redis.call('ZSCORE', keys[6], args[2])
  local ttl = tonumber(args[3])
  if not ttl or ttl < 1 or ttl > 2147483647 or ttl ~= math.floor(ttl) then
    return {-1, 0}
  end
  if not redis.call('SET', keys[3], 'pending', 'NX') then
    return {-1, 0}
  end
  local updated = redis.pcall('INCR', keys[1])
  if type(updated) ~= 'number' then
    redis.call('DEL', keys[3])
    return {-1, 0}
  end
  if token == args[2] or token == ('PROCESSING:' .. args[2]) or token == ('CONSUMED:' .. args[2]) then
    redis.call('DEL', keys[4])
  end
  redis.call('HDEL', keys[5], args[1])
  redis.call('ZREM', keys[6], args[2])
  redis.call('DEL', keys[7])
  redis.call('SREM', keys[2], args[1])
  local closed = args[4] == 'closed'
  redis.call('SET', keys[3], closed and '2' or '1', 'EX', ttl)
  return {closed and 2 or 0, updated}
end

local function attempt(keys, args)
  local ok, result = pcall(release, keys, args)
  if ok then
    return result
  end
  return {-1, 0}
end

if #KEYS <= 8 then
  return attempt(KEYS, ARGV)
end
if #KEYS > 800 or #KEYS % 8 ~= 0 or #ARGV * 2 ~= #KEYS then
  return redis.error_reply('Invalid cancellation batch')
end
local result = {}
for offset = 0, #KEYS - 8, 8 do
  local arg = offset / 2
  local row = attempt({unpack(KEYS, offset + 1, offset + 8)}, {unpack(ARGV, arg + 1, arg + 4)})
  result[#result + 1] = row[1]
end
return result
