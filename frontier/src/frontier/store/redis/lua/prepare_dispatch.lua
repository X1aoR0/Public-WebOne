while true do
    -- active_domains 的 score 就是 weight；分值越大，调度优先级越高。
    local selected = redis.call('ZREVRANGE', KEYS[1], 0, 0, 'WITHSCORES')
    if #selected == 0 then
        return nil
    end

    local domain = selected[1]
    redis.call('ZREM', KEYS[1], domain)
    local ready_key = ARGV[5] .. domain

    local weight = tonumber(
        redis.call('HGET', KEYS[2], domain)
        or redis.call('HGET', KEYS[2], '*')
        or '1'
    )
    local qps = tonumber(
        redis.call('HGET', KEYS[4], domain)
        or redis.call('HGET', KEYS[4], '*')
        or '10'
    )
    local token_bucket_cap = tonumber(
        redis.call('HGET', KEYS[5], domain)
        or redis.call('HGET', KEYS[5], '*')
        or '10'
    )
    local raw_bucket_state = redis.call('HGET', KEYS[6], domain)
    local tokens = token_bucket_cap
    local last_refill = tonumber(ARGV[3])
    if raw_bucket_state then
        local bucket_state = cjson.decode(raw_bucket_state)
        tokens = tonumber(bucket_state['tokens'])
        last_refill = tonumber(bucket_state['last_refill_at'])
    end
    local now = tonumber(ARGV[3])
    local elapsed = math.max(now - last_refill, 0)
    tokens = math.min(token_bucket_cap, tokens + elapsed * qps)

    if tokens < 1.0 then
        local next_token_at = now + (1.0 - tokens) / qps
        redis.call('HSET', KEYS[6], domain, cjson.encode({
            tokens = tokens,
            last_refill_at = now
        }))
        if redis.call('ZCARD', ready_key) > 0 then
            redis.call('ZADD', KEYS[7], next_token_at, domain)
        end
    else
        local encoded = nil
        while true do
            local popped = redis.call('ZPOPMAX', ready_key, 1)
            if #popped == 0 then
                break
            end

            local url_hash = popped[1]
            local task_key = ARGV[4] .. url_hash
            local raw = redis.call('GET', task_key)
            if raw then
                local task = cjson.decode(raw)
                if task['status'] == 'ready' then
                    task['status'] = 'dispatched'
                    task['last_error'] = cjson.null
                    task['dispatcher_id'] = ARGV[1]
                    task['task_id'] = ARGV[2]
                    task['dispatched_at'] = now
                    encoded = cjson.encode(task)
                    redis.call('SET', task_key, encoded)
                    redis.call('SADD', KEYS[3], url_hash)
                    break
                end
            end
        end

        if encoded then
            tokens = tokens - 1.0
            redis.call('HSET', KEYS[6], domain, cjson.encode({
                tokens = tokens,
                last_refill_at = now
            }))

            if redis.call('ZCARD', ready_key) > 0 then
                if tokens >= 1.0 then
                    redis.call('ZADD', KEYS[1], weight, domain)
                    redis.call('ZREM', KEYS[7], domain)
                else
                    local next_token_at = now + (1.0 - tokens) / qps
                    redis.call('ZADD', KEYS[7], next_token_at, domain)
                end
            else
                redis.call('ZREM', KEYS[7], domain)
            end
            return encoded
        end

        -- ready queue 只剩失效成员时，不消耗 token，也不重新激活 domain。
        redis.call('HSET', KEYS[6], domain, cjson.encode({
            tokens = tokens,
            last_refill_at = now
        }))
        redis.call('ZREM', KEYS[7], domain)
    end
end
