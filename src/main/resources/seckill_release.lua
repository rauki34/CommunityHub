-- 超时关单释放秒杀预占：库存 key 存在时（即该券为 Redis 预占的秒杀券）回补库存并移除用户购买标记
-- KEYS[1] 库存 key: seckill:stock:{voucherId}
-- KEYS[2] 下单用户集合 key: seckill:order:{voucherId}
-- ARGV[1] userId
if redis.call('exists', KEYS[1]) == 1 then
    redis.call('incrby', KEYS[1], 1)
    redis.call('srem', KEYS[2], ARGV[1])
    return 1
end
return 0
