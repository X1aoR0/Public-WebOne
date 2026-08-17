local raw = redis.call('GET', KEYS[1])
if not raw then
    return nil
end

local task = cjson.decode(raw)
if task['status'] ~= 'dispatched' or task['task_id'] ~= ARGV[1] then
    return nil
end

task['status'] = 'ready'
if ARGV[3] == '' then
    task['last_error'] = cjson.null
else
    task['last_error'] = ARGV[3]
end
if ARGV[6] ~= '' then
    task['retry_count'] = tonumber(ARGV[6])
end
task['dispatcher_id'] = cjson.null
task['task_id'] = cjson.null
task['dispatched_at'] = cjson.null

local encoded = cjson.encode(task)
redis.call('SET', KEYS[1], encoded)
redis.call('SREM', KEYS[2], ARGV[2])

local domain = task['domain']
local ready_key = ARGV[4] .. domain
redis.call('ZADD', ready_key, 0, ARGV[2])

local now = tonumber(ARGV[5])
local weight = tonumber(
    redis.call('HGET', KEYS[4], domain)
    or redis.call('HGET', KEYS[4], '*')
    or '1'
)
local qps = tonumber(
    redis.call('HGET', KEYS[5], domain)
    or redis.call('HGET', KEYS[5], '*')
    or '10'
)
local cap = tonumber(
    redis.call('HGET', KEYS[6], domain)
    or redis.call('HGET', KEYS[6], '*')
    or '10'
)
local raw_state = redis.call('HGET', KEYS[7], domain)
local tokens = cap
local last_refill = now
if raw_state then
    local state = cjson.decode(raw_state)
    tokens = tonumber(state['tokens'])
    last_refill = tonumber(state['last_refill_at'])
end
tokens = math.min(cap, tokens + math.max(now - last_refill, 0) * qps)
redis.call('HSET', KEYS[7], domain, cjson.encode({
    tokens = tokens,
    last_refill_at = now
}))
if tokens >= 1.0 then
    redis.call('ZADD', KEYS[3], weight, domain)
    redis.call('ZREM', KEYS[8], domain)
else
    redis.call('ZREM', KEYS[3], domain)
    redis.call('ZADD', KEYS[8], now + (1.0 - tokens) / qps, domain)
end

return encoded
