-- 仅当锁中保存的 token 与当前持有者一致时才释放锁，避免重建超时后误删其他线程新持有的锁
-- KEYS[1] 锁 key
-- ARGV[1] 持有者 token
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
