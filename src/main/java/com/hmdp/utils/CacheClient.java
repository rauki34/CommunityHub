package com.hmdp.utils;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

@Slf4j
@Component
public class CacheClient {
    private final StringRedisTemplate stringRedisTemplate;

    /** 释放锁：比较 token 一致才删除，避免误删其他线程的锁 */
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT;

    static {
        UNLOCK_SCRIPT = new DefaultRedisScript<>();
        UNLOCK_SCRIPT.setLocation(new ClassPathResource("unlock_shop.lua"));
        UNLOCK_SCRIPT.setResultType(Long.class);
    }


    public CacheClient(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }


    public void set(String key, Object value, Long time, TimeUnit unit){
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value),time,unit);
    }

    public void setWithLogicalExpire(String key,Object value,Long time,TimeUnit unit){
        //设置逻辑过期
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
        //写入redis
        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(redisData));
    }

    public <R,ID> R queryWithPassThrough(
            String keyPrefix, ID id, Class<R> type, Function<ID,R> dbFallback,Long time,TimeUnit unit){
        String key=keyPrefix+id;
        //1.尝试从Redis查询商铺缓存
        String json = stringRedisTemplate.opsForValue().get(key);
        //2.判断缓存是否存在
        if(StrUtil.isNotBlank(json)) { //判断字符串既不为null，也不是空字符串(""),且也不是空白字符
            //3.存在，返回商铺信息
            return JSONUtil.toBean(json, type);

        }
        //判断是否为空值
        if(json!=null){
            return null;
        }
        //4.不存在，根据id查询数据库
        R r = dbFallback.apply(id);
        //5.判断数据库中是否存在
        if(r==null){
            //6.不存在，写入空值占位，防止缓存穿透
            stringRedisTemplate.opsForValue().set(key,"",RedisConstants.CACHE_NULL_TTL,TimeUnit.MINUTES);
            return null;
        }
        //7.存在，写入redis，返回商铺信息
       this.set(key,r,time,unit);

        return r;

    }


    private static final ExecutorService CACHE_REBUILD_EXECUTOR= Executors.newFixedThreadPool(10);

    /**
     * 逻辑过期 + 互斥锁异步重建。
     * key 不存在或为空值占位时直接返回 null；逻辑过期时仅一个线程拿到重建锁并提交异步重建，其余请求继续返回旧值。
     */
    public <R,ID> R queryWithLogicalExpire(
            String keyPrefix,ID id,Class<R> type,Function<ID,R> dbFallback,Long time,TimeUnit unit){
        String key=keyPrefix+id;
        //1.尝试从Redis查询缓存
        String json = stringRedisTemplate.opsForValue().get(key);
        //2.判断缓存是否存在（包含空值占位符 ""）
        if(StrUtil.isBlank(json)) {
            return null;
        }

        //3.存在，将json反序列化为对象
        RedisData redisData = JSONUtil.toBean(json, RedisData.class);
        R cacheValue = JSONUtil.toBean((JSONObject) redisData.getData(),type);
        LocalDateTime expireTime = redisData.getExpireTime();
        //4.判断是否过期
        if(expireTime != null && expireTime.isAfter(LocalDateTime.now())) {
            //4.1.未过期，直接返回
            return cacheValue;
        }
        //4.2.已过期，需要缓存重建
        //5.缓存重建
        //5.1.获取互斥锁（锁值使用唯一 token，释放时比对以防超时后误删新锁）
        String lockKey = RedisConstants.LOCK_SHOP_KEY + id;
        String lockToken = UUID.randomUUID().toString();
        boolean isLock = tryLock(lockKey, lockToken);
        if(isLock){
            //5.2.成功，开启独立线程实现缓存重建
            CACHE_REBUILD_EXECUTOR.submit(()->{
                try {
                    R fresh = dbFallback.apply(id);
                    if (fresh == null) {
                        //数据库不存在：写入空值占位，避免缓存穿透与重建时的 NPE
                        stringRedisTemplate.opsForValue().set(key, "", RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
                    } else {
                        this.setWithLogicalExpire(key, fresh, time, unit);
                    }
                } catch (Exception e) {
                    log.error("缓存重建失败 key={}", key, e);
                } finally {
                    //释放锁（必须释放加锁用的 lockKey 并校验 token，而不是缓存 key）
                    unLock(lockKey, lockToken);
                }
            });
        }

        //6.返回过期的旧值
        return cacheValue;

    }
    /**
     * 创建锁
     * @param key 锁 key
     * @param token 当前持有者唯一标识
     * @return 是否获取成功
     */
    private boolean tryLock(String key, String token){
        Boolean flag = stringRedisTemplate.opsForValue().setIfAbsent(key, token, RedisConstants.LOCK_SHOP_TTL, TimeUnit.SECONDS);
        return BooleanUtil.isTrue(flag);
    }

    /**
     * 释放锁：仅删除值等于 token 的锁，避免锁过期后旧线程误删新持有者的锁
     * @param key 锁 key
     * @param token 当前持有者唯一标识
     */
    private void unLock(String key, String token){
        try {
            stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(key), token);
        } catch (Exception e) {
            log.error("释放缓存重建锁失败 key={}", key, e);
        }
    }
}
