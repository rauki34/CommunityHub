package com.hmdp.utils;

import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CacheClientTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private ValueOperations<String, String> valueOperations;

    private CacheClient cacheClient;

    @BeforeEach
    void setUp() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        cacheClient = new CacheClient(stringRedisTemplate);
    }

    private Shop newShop(Long id) {
        Shop shop = new Shop();
        shop.setId(id);
        shop.setName("test-shop-" + id);
        return shop;
    }

    private String logicalExpireJson(Shop shop, LocalDateTime expireTime) {
        RedisData data = new RedisData();
        data.setData(shop);
        data.setExpireTime(expireTime);
        return JSONUtil.toJsonStr(data);
    }

    @Test
    @DisplayName("穿透防护：缓存命中直接返回，不查库")
    void passThrough_cacheHit_skipsDb() {
        Shop shop = newShop(1L);
        when(valueOperations.get("cache:shop:1")).thenReturn(JSONUtil.toJsonStr(shop));
        AtomicInteger dbCalls = new AtomicInteger();
        Function<Long, Shop> db = id -> {
            dbCalls.incrementAndGet();
            return null;
        };

        Shop result = cacheClient.queryWithPassThrough(RedisConstants.CACHE_SHOP_KEY, 1L, Shop.class, db,
                RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        assertNotNull(result);
        assertEquals(1L, result.getId());
        assertEquals(0, dbCalls.get());
    }

    @Test
    @DisplayName("穿透防护：空值占位直接返回 null，不查库")
    void passThrough_nullPlaceholder_skipsDb() {
        when(valueOperations.get("cache:shop:1")).thenReturn("");
        AtomicInteger dbCalls = new AtomicInteger();

        Shop result = cacheClient.queryWithPassThrough(RedisConstants.CACHE_SHOP_KEY, 1L, Shop.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return newShop(id);
                }, RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        assertNull(result);
        assertEquals(0, dbCalls.get());
    }

    @Test
    @DisplayName("穿透防护：缓存未命中查库并回写缓存")
    void passThrough_cacheMiss_loadsDbAndCaches() {
        when(valueOperations.get("cache:shop:2")).thenReturn(null);
        Shop shop = newShop(2L);

        Shop result = cacheClient.queryWithPassThrough(RedisConstants.CACHE_SHOP_KEY, 2L, Shop.class, id -> shop,
                RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        assertEquals(shop, result);
        verify(valueOperations).set(eq("cache:shop:2"), eq(JSONUtil.toJsonStr(shop)),
                eq(RedisConstants.CACHE_SHOP_TTL), eq(TimeUnit.MINUTES));
    }

    @Test
    @DisplayName("穿透防护：库中不存在写入空值占位")
    void passThrough_dbNull_writesNullPlaceholder() {
        when(valueOperations.get("cache:shop:3")).thenReturn(null);

        Shop result = cacheClient.queryWithPassThrough(RedisConstants.CACHE_SHOP_KEY, 3L, Shop.class, id -> null,
                RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        assertNull(result);
        verify(valueOperations).set("cache:shop:3", "", RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
    }

    @Test
    @DisplayName("逻辑过期：未过期直接返回，不触发重建")
    void logicalExpire_notExpired_returnsCache() {
        Shop shop = newShop(1L);
        when(valueOperations.get("cache:shop:1"))
                .thenReturn(logicalExpireJson(shop, LocalDateTime.now().plusMinutes(5)));
        AtomicInteger dbCalls = new AtomicInteger();

        Shop result = cacheClient.queryWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY, 1L, Shop.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return shop;
                }, RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        assertEquals(shop, result);
        assertEquals(0, dbCalls.get());
        verify(valueOperations, never()).setIfAbsent(anyString(), anyString(), anyLong(), any());
    }

    @Test
    @DisplayName("逻辑过期：key 不存在或为空值占位直接返回 null，不加锁")
    void logicalExpire_blankValue_returnsNull() {
        when(valueOperations.get("cache:shop:9")).thenReturn("");
        Shop result = cacheClient.queryWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY, 9L, Shop.class,
                id -> newShop(id), RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);
        assertNull(result);
        verify(valueOperations, never()).setIfAbsent(anyString(), anyString(), anyLong(), any());
    }

    @Test
    @DisplayName("逻辑过期：已过期时异步重建，并释放正确的加锁 key（修复误解 cache key 导致锁泄漏）")
    void logicalExpire_expired_rebuildsAsyncAndUnlocksLockKey() {
        Shop oldShop = newShop(1L);
        oldShop.setName("old");
        when(valueOperations.get("cache:shop:1"))
                .thenReturn(logicalExpireJson(oldShop, LocalDateTime.now().minusSeconds(1)));
        when(valueOperations.setIfAbsent(eq("lock:shop:1"), anyString(), anyLong(), eq(TimeUnit.SECONDS)))
                .thenReturn(true);
        Shop fresh = newShop(1L);
        fresh.setName("fresh");

        Shop result = cacheClient.queryWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY, 1L, Shop.class,
                id -> fresh, RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        // 过期时先返回旧值，保证可用性
        assertEquals("old", result.getName());
        // 锁值必须是唯一 token，不能是常量 "1"
        ArgumentCaptor<String> tokenCaptor = ArgumentCaptor.forClass(String.class);
        verify(valueOperations).setIfAbsent(eq("lock:shop:1"), tokenCaptor.capture(),
                eq(RedisConstants.LOCK_SHOP_TTL), eq(TimeUnit.SECONDS));
        String token = tokenCaptor.getValue();
        assertNotEquals("1", token);
        assertEquals(token, UUID.fromString(token).toString(), "锁值应为 UUID 形状的持有者标识");
        // 异步重建：写回逻辑过期缓存，并通过 Lua 比对 token 释放 lock:shop:1（不直接 delete 任何 key）
        verify(valueOperations, timeout(2000)).set(eq("cache:shop:1"), argThat(json -> {
            RedisData data = JSONUtil.toBean(json, RedisData.class);
            return json.contains("fresh") && data.getExpireTime().isAfter(LocalDateTime.now());
        }));
        verify(stringRedisTemplate, timeout(2000)).execute(any(RedisScript.class),
                eq(Collections.singletonList("lock:shop:1")), eq(token));
        verify(stringRedisTemplate, never()).delete("cache:shop:1");
        verify(stringRedisTemplate, never()).delete("lock:shop:1");
        verify(stringRedisTemplate, never()).delete(anyString());
    }

    @Test
    @DisplayName("逻辑过期：拿不到重建锁时不查库不写缓存、不释放锁")
    void logicalExpire_lockNotAcquired_skipsRebuild() {
        Shop oldShop = newShop(1L);
        when(valueOperations.get("cache:shop:1"))
                .thenReturn(logicalExpireJson(oldShop, LocalDateTime.now().minusSeconds(1)));
        when(valueOperations.setIfAbsent(eq("lock:shop:1"), anyString(), anyLong(), eq(TimeUnit.SECONDS)))
                .thenReturn(false);
        AtomicInteger dbCalls = new AtomicInteger();

        Shop result = cacheClient.queryWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY, 1L, Shop.class,
                id -> {
                    dbCalls.incrementAndGet();
                    return newShop(id);
                }, RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        assertEquals(oldShop, result);
        verify(valueOperations, after(200).never()).set(startsWith("cache:shop:"), anyString(), anyLong(), any());
        assertEquals(0, dbCalls.get());
        verify(stringRedisTemplate, never()).delete(anyString());
        verify(stringRedisTemplate, never()).execute(any(RedisScript.class), anyList(), any());
    }

    @Test
    @DisplayName("逻辑过期：重建时数据库已删除，写入空值占位而不是 NPE")
    void logicalExpire_rebuildDbNull_writesNullPlaceholder() {
        Shop oldShop = newShop(5L);
        when(valueOperations.get("cache:shop:5"))
                .thenReturn(logicalExpireJson(oldShop, LocalDateTime.now().minusSeconds(1)));
        when(valueOperations.setIfAbsent(eq("lock:shop:5"), anyString(), anyLong(), eq(TimeUnit.SECONDS)))
                .thenReturn(true);

        cacheClient.queryWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY, 5L, Shop.class,
                id -> null, RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        verify(valueOperations, timeout(2000)).set("cache:shop:5", "", RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
        verify(stringRedisTemplate, timeout(2000)).execute(any(RedisScript.class),
                eq(Collections.singletonList("lock:shop:5")), anyString());
        verify(stringRedisTemplate, never()).delete(anyString());
    }
}
