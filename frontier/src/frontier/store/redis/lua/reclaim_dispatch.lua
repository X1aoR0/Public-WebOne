local raw = redis.call('GET', KEYS[1])
if not raw then
    return nil
end

local task = cjson.decode(raw)
if task['status'] ~= 'dispatched' or task['task_id'] ~= ARGV[1] then
    return nil
end

local dispatched_at = tonumber(task['dispatched_at'])
local now = tonumber(ARGV[2])
local timeout_seconds = tonumber(ARGV[3])
if not dispatched_at or now - dispatched_at < timeout_seconds then
    return nil
end

local retry_count = tonumber(task['retry_count'] or '0') + 1
local max_retries = tonumber(ARGV[4])
local domain = task['domain']
local url_hash = ARGV[5]

if retry_count > max_retries then
    task['status'] = 'dead'
    task['retry_count'] = retry_count
    task['last_error'] = 'dispatch_timeout'
    task['dispatcher_id'] = cjson.null
    task['task_id'] = cjson.null
    task['dispatched_at'] = cjson.null

    local encoded = cjson.encode(task)
    redis.call('SET', KEYS[1], encoded)
    redis.call('SREM', KEYS[2], url_hash)
    redis.call('SADD', KEYS[3], url_hash)
    return cjson.encode({status = 'dead', task = task})
end

task['status'] = 'ready'
task['retry_count'] = retry_count
task['last_error'] = cjson.null
task['dispatcher_id'] = cjson.null
task['task_id'] = cjson.null
task['dispatched_at'] = cjson.null

local encoded = cjson.encode(task)
redis.call('SET', KEYS[1], encoded)
redis.call('SREM', KEYS[2], url_hash)
redis.call('ZADD', KEYS[4], 0, url_hash)

local weight = tonumber(
    redis.call('HGET', KEYS[6], domain)
    or redis.call('HGET', KEYS[6], '*')
    or '1'
)
local qps = tonumber(
    redis.call('HGET', KEYS[7], domain)
    or redis.call('HGET', KEYS[7], '*')
    or '10'
)
local cap = tonumber(
    redis.call('HGET', KEYS[8], domain)
    or redis.call('HGET', KEYS[8], '*')
    or '10'
)
local raw_state = redis.call('HGET', KEYS[9], domain)
local tokens = cap
local last_refill = now
if raw_state then
    local state = cjson.decode(raw_state)
    tokens = tonumber(state['tokens'])
    last_refill = tonumber(state['last_refill_at'])
end
tokens = math.min(cap, tokens + math.max(now - last_refill, 0) * qps)
redis.call('HSET', KEYS[9], domain, cjson.encode({
    tokens = tokens,
    last_refill_at = now
}))

if tokens >= 1.0 then
    redis.call('ZADD', KEYS[5], weight, domain)
    redis.call('ZREM', KEYS[10], domain)
else
    redis.call('ZREM', KEYS[5], domain)
    redis.call('ZADD', KEYS[10], now + (1.0 - tokens) / qps, domain)
end

return cjson.encode({status = 'ready', task = task})
