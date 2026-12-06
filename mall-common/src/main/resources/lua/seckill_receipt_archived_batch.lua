for index = 3, #KEYS do
  local offset = (index - 3) * 2 + 1
  local orderId = ARGV[offset]
  local reason = ARGV[offset + 1]
  if redis.call('HGET', KEYS[index], 'state') == reason then
    redis.call('ZREM', KEYS[1], orderId)
    redis.call('ZREM', KEYS[2], orderId)
    redis.call('DEL', KEYS[index])
  end
end
return {1, 0}
