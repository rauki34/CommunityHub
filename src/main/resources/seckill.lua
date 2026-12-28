-- 1.参数列表
--1.1.优惠券id
local voucherId=ARGV[1]
--1.2.用户id
local userId=ARGV[2]
--1.3.订单id
local orderId=ARGV[3]

-- 2.数据key
--2.1.库存key
local stockKey='seckill:stock:' .. voucherId
--2.2.订单key
local orderKey='seckill:order:' .. voucherId

-- 3.脚本业务
--3.1.判断库存是否充足
local stock = tonumber(redis.call('get', stockKey))
if stock == nil then
    --print("库存获取失败: " .. stockKey)
    return -1
end

--3.2.先判断用户是否已下单（即使库存已售罄，也应返回重复下单而不是库存不足）
if(redis.call('sismember',orderKey,userId)==1) then
    --3.3.存在，说明重复下单，返回2
    return 2
end

if (stock<= 0) then
    --3.4.库存不足，返回1
    return 1
end
-- 3.5.扣库存 incrby stockKey -1
redis.call('incrby',stockKey,-1)
-- 3.6.下单(保存)用户 sadd orderKey userId
redis.call('sadd',orderKey,userId)
--3.7. 写入 Stream Outbox（与库存扣减、用户标记在同一脚本内原子执行）
-- MAXLEN ~ 10000 近似裁剪，避免 Stream 无限增长；中继投递成功后会 XDEL 已处理消息
redis.call('xadd','stream.orders','MAXLEN','~',10000,'*', 'userId',userId,'voucherId',voucherId,'id',orderId)
--3.8. 返回 0 表示预占成功（脚本必须显式返回数字，避免把 XADD 的消息ID当作返回值）
return 0
