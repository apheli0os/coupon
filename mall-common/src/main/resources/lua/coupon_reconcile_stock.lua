local start = 4
if KEYS[4] then
    if redis.call('HLEN', KEYS[4]) ~= 0 then return {0, 0} end
    if (redis.call('GET', KEYS[5]) or '__MISSING__') ~= ARGV[4] then return {0, 0} end
    start = 5
end
local cur = redis.call('GET', KEYS[1])
if KEYS[7] and (redis.call('ZCARD', KEYS[7]) ~= 0 or redis.call('HLEN', KEYS[8]) ~= 0) then return {0, 0} end
if KEYS[6] then
    local previous = redis.call('GET', KEYS[6])
    if not cur or (previous or '__MISSING__') ~= ARGV[6] then return {0, 0} end
    if previous and (not tonumber(previous) or tonumber(previous) > tonumber(ARGV[5])) then return {0, 0} end
    redis.call('HLEN', KEYS[2])
    start = 7
end
if ARGV[1] == '__MISSING__' then
    if cur ~= false then
        return {0, 0}
    end
else
    if cur ~= ARGV[1] then
        return {0, 0}
    end
end
redis.call('DEL', KEYS[3])
local ttl = tonumber(ARGV[3])
if KEYS[6] then
    redis.call('MSET', KEYS[1], ARGV[2], KEYS[6], ARGV[5])
    redis.call('EXPIRE', KEYS[1], ttl)
    redis.call('EXPIRE', KEYS[6], ttl)
else
    redis.call('SET', KEYS[1], ARGV[2], 'EX', ttl)
end
if not KEYS[4] then redis.call('DEL', KEYS[2]) end
if #ARGV > start then
    for i = start, #ARGV - 1, 2 do
        if ARGV[i + 1] == '0' then
            redis.call('HDEL', KEYS[2], ARGV[i])
        else
            redis.call('HSET', KEYS[2], ARGV[i], ARGV[i + 1])
        end
    end
    redis.call('EXPIRE', KEYS[2], ttl)
end
return {1, tonumber(ARGV[2])}
