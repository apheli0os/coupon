if redis.call('HGET', KEYS[1], 'state') == ARGV[2] then
  redis.call('ZREM', KEYS[2], ARGV[1])
  redis.call('DEL', KEYS[1])
end
return {1, 0}
