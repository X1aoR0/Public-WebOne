local raw = redis.call('GET', KEYS[1])
if not raw then
    return nil
end

local task = cjson.decode(raw)
local expected_task_id = ARGV[1]
if task['status'] ~= 'dispatched' then
    return nil
end
if expected_task_id ~= '' and task['task_id'] ~= expected_task_id then
    return nil
end

local action = ARGV[2]
if action == 'done' then
    task['status'] = 'done'
    task['last_error'] = cjson.null
    if ARGV[3] ~= '' then
        task['last_fetch_at'] = tonumber(ARGV[3])
    end
elseif action == 'dead' then
    task['status'] = 'dead'
    if ARGV[4] == '' then
        task['last_error'] = cjson.null
    else
        task['last_error'] = ARGV[4]
    end
    if ARGV[5] ~= '' then
        task['retry_count'] = tonumber(ARGV[5])
    end
else
    return nil
end

task['dispatcher_id'] = cjson.null
task['task_id'] = cjson.null
task['dispatched_at'] = cjson.null

local encoded = cjson.encode(task)
redis.call('SET', KEYS[1], encoded)
redis.call('SREM', KEYS[2], ARGV[6])
if action == 'dead' then
    redis.call('SADD', KEYS[3], ARGV[6])
end
return encoded
