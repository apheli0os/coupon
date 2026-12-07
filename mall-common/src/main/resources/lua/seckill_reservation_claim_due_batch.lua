local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local deadline = now + tonumber(ARGV[2])
local orders = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[1])
for _, orderId in ipairs(orders) do
  redis.call('ZADD', KEYS[2], deadline, orderId)
  redis.call('ZADD', KEYS[1], deadline, orderId)
end
table.insert(orders, 1, deadline)
return orders
