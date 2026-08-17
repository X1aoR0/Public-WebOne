local due = redis.call(
    'ZRANGEBYSCORE',
    KEYS[1],
    '-inf',
    ARGV[1],
    'LIMIT',
    0,
    ARGV[2]
)
local woken = {}
for _, domain in ipairs(due) do
    redis.call('ZREM', KEYS[1], domain)
    local ready_key = ARGV[3] .. domain
    if redis.call('ZCARD', ready_key) > 0 then
        local now = tonumber(ARGV[1])
        local weight = tonumber(
            redis.call('HGET', KEYS[3], domain)
            or redis.call('HGET', KEYS[3], '*')
            or '1'
        )
        local qps = tonumber(
            redis.call('HGET', KEYS[4], domain)
            or redis.call('HGET', KEYS[4], '*')
            or '10'
        )
        local cap = tonumber(
            redis.call('HGET', KEYS[5], domain)
            or redis.call('HGET', KEYS[5], '*')
            or '10'
        )
        local raw_state = redis.call('HGET', KEYS[6], domain)
        local tokens = cap
        local last_refill = now
        if raw_state then
            local state = cjson.decode(raw_state)
            tokens = tonumber(state['tokens'])
            last_refill = tonumber(state['last_refill_at'])
        end
        tokens = math.min(cap, tokens + math.max(now - last_refill, 0) * qps)
        redis.call('HSET', KEYS[6], domain, cjson.encode({
            tokens = tokens,
            last_refill_at = now
        }))
        if tokens >= 1.0 then
            redis.call('ZADD', KEYS[2], weight, domain)
            table.insert(woken, domain)
        else
            redis.call('ZREM', KEYS[2], domain)
            redis.call('ZADD', KEYS[1], now + (1.0 - tokens) / qps, domain)
        end
    else
        redis.call('ZREM', KEYS[2], domain)
    end
end
return woken
