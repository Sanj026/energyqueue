
local id, token, action = ARGV[1], ARGV[2], ARGV[3]
local k = 'eq:job:'..id
if redis.call('HGET',k,'token') ~= token or
   tonumber(redis.call('ZSCORE','eq:due',id)) <= now then return 0 end
if action == 'renew' then
    redis.call('ZADD','eq:due',now+ARGV[4],id)
    return 1
end
if action == 'retry' then
    local n = redis.call('HINCRBY',k,'failures',1)
    if n <= tonumber(ARGV[5]) then
        ARGV[4] = math.floor(2^n * tonumber(ARGV[6]))
        action = 'delay'
    else
        action = 'dead'
    end
end
if action == 'delay' then
    redis.call('HDEL',k,'token')
    redis.call('ZADD','eq:due',now+ARGV[4],id)
    return 1
end
if action == 'complete' then
    redis.call('INCRBYFLOAT',KEYS[1],ARGV[4])
    redis.call('LPUSH',KEYS[2],ARGV[5])
    redis.call('LTRIM',KEYS[2],0,tonumber(ARGV[6])-1)
    redis.call('SET','energy:'..id,ARGV[7])
    redis.call('RPUSH','jobs:completed',ARGV[8])
else
    redis.call('RPUSH',KEYS[1],ARGV[4])
end
redis.call('SET','executed:'..id,action,'EX',86400)
redis.call('ZREM','eq:due',id)
redis.call('DEL',k)
return 1
