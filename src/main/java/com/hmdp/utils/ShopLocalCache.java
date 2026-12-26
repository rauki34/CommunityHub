package com.hmdp.utils;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.hmdp.entity.Shop;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * 商铺本地缓存（Caffeine，L1）。
 * 作为多级缓存的第一层，减少 Redis 网络 IO；逻辑过期时间短于 Redis 层，且通过 MQ 广播主动失效。
 */
@Component
public class ShopLocalCache {

    private final Cache<Long, Entry> cache = Caffeine.newBuilder()
            .initialCapacity(128)
            .maximumSize(10_000)
            .expireAfterWrite(5, TimeUnit.MINUTES)
            .build();

    public Shop get(Long id) {
        if (id == null) {
            return null;
        }
        Entry entry = cache.getIfPresent(id);
        if (entry == null) {
            return null;
        }
        if (entry.expireAtMillis <= System.currentTimeMillis()) {
            cache.invalidate(id);
            return null;
        }
        return entry.shop;
    }

    public void put(Long id, Shop shop, long ttl, TimeUnit unit) {
        if (id == null || shop == null) {
            return;
        }
        long expireAt = System.currentTimeMillis() + unit.toMillis(ttl);
        cache.put(id, new Entry(shop, expireAt));
    }

    public void evict(Long id) {
        if (id != null) {
            cache.invalidate(id);
        }
    }

    public void clear() {
        cache.invalidateAll();
    }

    public long size() {
        return cache.estimatedSize();
    }

    private static final class Entry {
        private final Shop shop;
        private final long expireAtMillis;

        private Entry(Shop shop, long expireAtMillis) {
            this.shop = shop;
            this.expireAtMillis = expireAtMillis;
        }
    }
}
