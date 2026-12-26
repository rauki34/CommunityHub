package com.hmdp.utils;

import com.hmdp.entity.Shop;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ShopLocalCacheTest {

    private Shop shop(Long id, String name) {
        Shop shop = new Shop();
        shop.setId(id);
        shop.setName(name);
        return shop;
    }

    @Test
    @DisplayName("写入后命中，返回同一对象")
    void putAndGet() {
        ShopLocalCache cache = new ShopLocalCache();
        cache.put(1L, shop(1L, "A"), 30, TimeUnit.SECONDS);
        assertEquals("A", cache.get(1L).getName());
    }

    @Test
    @DisplayName("逻辑过期后返回 null 并淘汰")
    void logicalExpire() {
        ShopLocalCache cache = new ShopLocalCache();
        cache.put(1L, shop(1L, "A"), -1, TimeUnit.SECONDS);
        assertNull(cache.get(1L));
    }

    @Test
    @DisplayName("主动失效后读不到旧值")
    void evict() {
        ShopLocalCache cache = new ShopLocalCache();
        cache.put(1L, shop(1L, "A"), 30, TimeUnit.SECONDS);
        cache.evict(1L);
        assertNull(cache.get(1L));
        assertNull(cache.get(null));
    }

    @Test
    @DisplayName("空对象不写入")
    void skipNull() {
        ShopLocalCache cache = new ShopLocalCache();
        cache.put(null, shop(1L, "A"), 30, TimeUnit.SECONDS);
        cache.put(3L, null, 30, TimeUnit.SECONDS);
        assertNull(cache.get(3L));
        assertEquals(0, cache.size());
    }
}
