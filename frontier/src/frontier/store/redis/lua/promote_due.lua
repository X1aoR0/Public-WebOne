local due = redis.call(
    'ZRANGEBYSCORE',
    KEYS[1],
    '-inf',
    ARGV[1],
    'LIMIT',
    0,
    ARGV[2]
)
local promoted = {}
for _, url_hash in ipairs(due) do
    local task_key = ARGV[3] .. url_hash
    local raw = redis.call('GET', task_key)
    if raw then
        local task = cjson.decode(raw)
        if task['status'] == 'delayed' then
            task['status'] = 'ready'
            task['last_error'] = cjson.null
            task['dispatcher_id'] = cjson.null
            task['task_id'] = cjson.null
            task['dispatched_at'] = cjson.null
            local encoded = cjson.encode(task)
            redis.call('SET', task_key, encoded)
            local domain = task['domain']
            local ready_key = ARGV[4] .. domain
            redis.call('ZADD', ready_key, 0, url_hash)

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
                redis.call('ZREM', KEYS[7], domain)
            else
                redis.call('ZREM', KEYS[2], domain)
                redis.call('ZADD', KEYS[7], now + (1.0 - tokens) / qps, domain)
            end
            table.insert(promoted, encoded)
        end
    end
    redis.call('ZREM', KEYS[1], url_hash)
end
return promoted
