redis.call('SET', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[3])

local domain = ARGV[4]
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
return ARGV[1]
