-- 秒杀预占回滚：数据库落库失败（如库存校验不通过）时，释放 Redis 中已扣减的库存与用户下单标记
-- KEYS[1] 库存 key: seckill:stock:{voucherId}
-- KEYS[2] 下单用户集合 key: seckill:order:{voucherId}
-- ARGV[1] userId
local removed = redis.call('srem', KEYS[2], ARGV[1])
if removed == 1 then
    if redis.call('exists', KEYS[1]) == 1 then
        redis.call('incrby', KEYS[1], 1)
    end
end
return removed
