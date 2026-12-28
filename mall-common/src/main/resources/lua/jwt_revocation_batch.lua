if #KEYS < 2 or #KEYS > 16 then
    return redis.error_reply('Invalid revocation batch size')
end
local results = {}
for i, key in ipairs(KEYS) do
    results[i] = redis.call('EXISTS', key)
end
return results
