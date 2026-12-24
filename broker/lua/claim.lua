
-- Expired leases and scheduled retries share an availability index.
for _, id in ipairs(redis.call('ZRANGEBYSCORE', 'eq:due', '-inf', now, 'LIMIT', 0, 64)) do
    local k = 'eq:job:' .. id
    redis.call('LPUSH', redis.call('HGET', k, 'lane'), redis.call('HGET', k, 'raw'))
    redis.call('HDEL', k, 'token', 'raw', 'lane')
    redis.call('ZREM', 'eq:due', id)
end
-- Prefer the earliest deadline in a bounded FIFO window within a lane.
-- Never jump past an older legacy job. Preserve FIFO for equal deadlines.
local function candidate(lane)
    local raw = redis.call('LINDEX', lane, -1)
    if not raw then return nil end
    local ok, job = pcall(cjson.decode,raw)
    if not ok or type(job) ~= 'table' or type(job.deadline_at) ~= 'number' then
        return raw,ok,job
    end
    local window = redis.call('LRANGE',lane,-tonumber(ARGV[3]),-2)
    for i=#window,1,-1 do
        local valid, other = pcall(cjson.decode,window[i])
        if not valid or type(other) ~= 'table' or type(other.deadline_at) ~= 'number' then break end
        if other.deadline_at < job.deadline_at then raw,job = window[i],other end
    end
    return raw,ok,job
end
for _, lane in ipairs(KEYS) do
    for i=1,64 do
        local raw, ok, job = candidate(lane)
        if not raw then break end
        if not ok or type(job) ~= 'table' or type(job.id) ~= 'string' then
            redis.call('RPUSH', ARGV[2], cjson.encode({status='dead',raw=raw,
                dead_letter_reason='invalid envelope'}))
        else
            -- A specialised consumer must leave unsupported jobs for Python.
            if ARGV[4] and job.type ~= ARGV[4] then break end
            local id = job.id
            if not redis.call('ZSCORE','eq:due',id) and redis.call('EXISTS','executed:'..id)==0 then
                local token = redis.call('INCR','eq:sequence')
                redis.call('HSET','eq:job:'..id,'raw',raw,'token',token,'lane',lane)
                redis.call('ZADD','eq:due',now+ARGV[1],id)
                redis.call('LREM',lane,-1,raw)
                local pending = redis.call('ZCARD','eq:due')
                for _, q in ipairs(KEYS) do pending = pending + redis.call('LLEN',q) end
                return {raw,token,pending}
            end
        end
        redis.call('LREM',lane,-1,raw)
    end
end
