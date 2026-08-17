local raw = redis.call('GET', KEYS[1])
if raw then
    local existing = cjson.decode(raw)
    local status = existing['status']
    if status == 'ready' then
        redis.call('ZADD', KEYS[3], 1, ARGV[3])
        -- 已有 READY seed 仍要刷新 domain 的 token/active 状态。
    elseif status == 'delayed' or status == 'dispatched' then
        return nil
    else
        raw = nil
    end
end

local now = tonumber(ARGV[2])
local encoded = nil
if not raw then
    redis.call('SADD', KEYS[5], ARGV[3])
    redis.call('SREM', KEYS[6], ARGV[3])
    redis.call('SREM', KEYS[7], ARGV[3])
    redis.call('ZREM', KEYS[2], ARGV[3])

    local task = cjson.decode(ARGV[1])
    local next_fetch_at = tonumber(task['next_fetch_at'] or '0')
    task['retry_count'] = 0
    task['last_error'] = cjson.null
    task['dispatcher_id'] = cjson.null
    task['task_id'] = cjson.null
    task['dispatched_at'] = cjson.null

    if next_fetch_at > now then
        task['status'] = 'delayed'
        encoded = cjson.encode(task)
        redis.call('SET', KEYS[1], encoded)
        redis.call('ZADD', KEYS[2], next_fetch_at, ARGV[3])
        return encoded
    end

    task['status'] = 'ready'
    encoded = cjson.encode(task)
    redis.call('SET', KEYS[1], encoded)
    redis.call('ZADD', KEYS[3], 1, ARGV[3])
end

local domain = ARGV[4]
local weight = tonumber(
    redis.call('HGET', KEYS[8], domain)
    or redis.call('HGET', KEYS[8], '*')
    or '1'
)
local qps = tonumber(
    redis.call('HGET', KEYS[9], domain)
    or redis.call('HGET', KEYS[9], '*')
    or '10'
)
local cap = tonumber(
    redis.call('HGET', KEYS[10], domain)
    or redis.call('HGET', KEYS[10], '*')
    or '10'
)
local raw_state = redis.call('HGET', KEYS[11], domain)
local tokens = cap
local last_refill = now
if raw_state then
    local state = cjson.decode(raw_state)
    tokens = tonumber(state['tokens'])
    last_refill = tonumber(state['last_refill_at'])
end
tokens = math.min(cap, tokens + math.max(now - last_refill, 0) * qps)
redis.call('HSET', KEYS[11], domain, cjson.encode({
    tokens = tokens,
    last_refill_at = now
}))
if tokens >= 1.0 then
    redis.call('ZADD', KEYS[4], weight, domain)
    redis.call('ZREM', KEYS[12], domain)
else
    redis.call('ZREM', KEYS[4], domain)
    redis.call('ZADD', KEYS[12], now + (1.0 - tokens) / qps, domain)
end
return encoded
