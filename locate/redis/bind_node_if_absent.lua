-- 复用原用户 Node hash；竞争者读取同一份绑定，不建立额外目录。
local owner = redis.call('HGET', KEYS[1], ARGV[1])
if owner then
    return {owner, '0'}
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return {ARGV[2], '1'}
