-- 原子替换热榜快照：临时 Hash/ZSET RENAME 覆盖正式快照，并同步写入快照时间与 TTL
-- KEYS[1] 临时 Hash key
-- KEYS[2] 正式 Hash key (hot:rank:data)
-- KEYS[3] 临时 ZSET key
-- KEYS[4] 正式 ZSET key (hot:rank:zset)
-- KEYS[5] 快照时间 key (hot:rank:time)
-- ARGV[1] 快照时间（毫秒时间戳）
-- ARGV[2] 快照 TTL（秒）
-- ARGV[3] 快照时间 key TTL（毫秒）
redis.call('rename', KEYS[1], KEYS[2])
redis.call('rename', KEYS[3], KEYS[4])
redis.call('expire', KEYS[2], ARGV[2])
redis.call('expire', KEYS[4], ARGV[2])
redis.call('set', KEYS[5], ARGV[1], 'PX', ARGV[3])
return 1
