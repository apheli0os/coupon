local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score then return {0, 0} end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
if tonumber(score) > now then return {0, 0} end
redis.call('ZADD', KEYS[1], 'XX', now + tonumber(ARGV[2]), ARGV[1])
return {1, 0}
