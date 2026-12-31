local key = KEYS[1]
local pendingKey = KEYS[2]
local recoveryKey = KEYS[3]
local action = ARGV[1]
local expected = ARGV[2]
local info = redis.call('INFO', 'server', 'replication', 'cluster')
local run = info:match('run_id:(%x+)')
local replication = info:match('master_replid:(%x+)')
if not run or not replication or not info:find('role:master\r\n', 1, true)
        or not info:find('connected_slaves:0\r\n', 1, true)
        or not info:find('cluster_enabled:0\r\n', 1, true) then
    return {'UNKNOWN'}
end
local epoch = run .. ':' .. replication
local now = redis.call('TIME')[1]

if action == 'due' then
    local templates = redis.call('ZRANGEBYSCORE', recoveryKey, '-inf', now, 'LIMIT', 0, 8)
    for _, template in ipairs(templates) do
        redis.call('ZADD', recoveryKey, tonumber(now) + 5, template)
    end
    return templates
end

local template = ARGV[3]
local function refreshRecovery()
    local firstDue = redis.call('ZRANGE', pendingKey, 0, 0, 'WITHSCORES')
    if #firstDue == 0 then
        redis.call('ZREM', recoveryKey, template)
    else
        redis.call('ZADD', recoveryKey, firstDue[2], template)
    end
end

local function receipt(identity, grant)
    if grant and redis.call('HEXISTS', key, 'x:' .. identity) == 1 then
        return 'EXPIRED:' .. grant
    end
    return grant
end

if action == 'seed' then
    if epoch ~= ARGV[8] or redis.call('EXISTS', key, pendingKey) ~= 0 then
        return {'UNKNOWN'}
    end
    redis.call('HSET', key, 'epoch', epoch, 'total', ARGV[4], 'remaining', ARGV[4], 'limit', ARGV[5],
        'start', ARGV[6], 'end', ARGV[7], 'state', 'draft')
    return {epoch}
end

if redis.call('HGET', key, 'epoch') ~= expected then
    return {'UNKNOWN'}
end
if action == 'lookup' then
    local identity = ARGV[4]
    return {receipt(identity, redis.call('HGET', key, 'g:' .. identity))
        or (epoch == expected and 'ABSENT' or 'UNKNOWN')}
end
if action == 'tasks' then
    local result = {}
    for i = 4, #ARGV, 2 do
        local identity = ARGV[i]
        local grant = redis.call('HGET', key, 'g:' .. identity)
        if grant and grant:match('^(%d+):') == ARGV[i + 1] and redis.call('ZSCORE', pendingKey, identity)
                and redis.call('HEXISTS', key, 'x:' .. identity) == 0 then
            result[#result + 1] = identity
            result[#result + 1] = grant
        end
    end
    return result
end
if action == 'scan' then
    local due = redis.call('ZRANGEBYSCORE', pendingKey, '-inf', now, 'LIMIT', 0, 64)
    local result = {}
    for _, identity in ipairs(due) do
        local grant = redis.call('HGET', key, 'g:' .. identity)
        if grant and redis.call('HEXISTS', key, 'x:' .. identity) == 0 then
            result[#result + 1] = identity
            result[#result + 1] = grant
            redis.call('ZADD', pendingKey, tonumber(now) + 5, identity)
        else
            redis.call('ZREM', pendingKey, identity)
        end
    end
    refreshRecovery()
    return result
end
if action == 'ack' then
    redis.call('ZREM', pendingKey, unpack(ARGV, 4))
    refreshRecovery()
    return {'OK'}
end
if action == 'expire' then
    local identity = ARGV[4]
    local grant = redis.call('HGET', key, 'g:' .. identity)
    if not grant or grant:match('^([^:]+):') ~= ARGV[5] then
        return {'UNKNOWN'}
    end
    redis.call('HSET', key, 'x:' .. identity, '1')
    redis.call('ZREM', pendingKey, identity)
    refreshRecovery()
    return {'OK'}
end

local state = redis.call('HGET', key, 'state')
local ended = tonumber(now) >= tonumber(redis.call('HGET', key, 'end'))
if (action == 'close' or ended) and state ~= 'closed' then
    redis.call('HSET', key, 'state', 'closed')
    state = 'closed'
end
if action == 'close' then
    return {'OK'}
end
if action == 'published' then
    return {state == 'open' and 'OK' or 'ABSENT'}
end
if action == 'open' then
    if epoch ~= expected or state == 'closed' or ended then
        return {'UNKNOWN'}
    end
    redis.call('HSET', key, 'state', 'open')
    return {'OK'}
end

local remaining = tonumber(redis.call('HGET', key, 'remaining'))
local limit = tonumber(redis.call('HGET', key, 'limit'))
local total = tonumber(redis.call('HGET', key, 'total'))
if not remaining or not limit or not total or remaining < 0 or remaining > total or limit < 1 then
    return {'UNKNOWN'}
end
local started = tonumber(now) >= tonumber(redis.call('HGET', key, 'start'))
local outcomes = {}
local counts = {}
local grants = {}
local changes = {}
local pending = {}

for index = 4, #ARGV, 3 do
    local buyer = ARGV[index]
    local identity = buyer .. ':' .. ARGV[index + 1]
    local grantField = 'g:' .. identity
    local known = grants[identity] or receipt(identity, redis.call('HGET', key, grantField))
    if known then
        outcomes[#outcomes + 1] = known
    elseif epoch ~= expected then
        outcomes[#outcomes + 1] = 'UNKNOWN'
    elseif state == 'closed' or action == 'replay' then
        outcomes[#outcomes + 1] = 'ENDED'
    elseif action ~= 'allocate' or state ~= 'open' or not started then
        outcomes[#outcomes + 1] = 'NOT_STARTED'
    elseif remaining == 0 then
        outcomes[#outcomes + 1] = 'SOLD_OUT'
    else
        local userField = 'u:' .. buyer
        local count = counts[userField] or tonumber(redis.call('HGET', key, userField) or '0')
        if count >= limit then
            outcomes[#outcomes + 1] = 'LIMIT'
        else
            local grant = ARGV[index + 2] .. ':' .. now
            counts[userField] = count + 1
            remaining = remaining - 1
            grants[identity] = grant
            changes[#changes + 1] = grantField
            changes[#changes + 1] = grant
            pending[#pending + 1] = tonumber(now) + 2
            pending[#pending + 1] = identity
            outcomes[#outcomes + 1] = 'NEW:' .. grant
        end
    end
end
if #changes > 0 then
    for field, count in pairs(counts) do
        changes[#changes + 1] = field
        changes[#changes + 1] = count
    end
    changes[#changes + 1] = 'remaining'
    changes[#changes + 1] = remaining
    redis.call('ZADD', recoveryKey, 'LT', tonumber(now) + 2, template)
    redis.call('ZADD', pendingKey, unpack(pending))
    redis.call('HSET', key, unpack(changes))
end
return outcomes
