package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.ShopCacheInvalidator;
import com.hmdp.utils.ShopLocalCache;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ShopServiceImplCacheTest {

    @Mock
    private ShopMapper shopMapper;
    @Mock
    private CacheClient cacheClient;
    @Mock
    private ShopCacheInvalidator shopCacheInvalidator;

    private ShopLocalCache localCache;
    private ShopServiceImpl shopService;

    @BeforeEach
    void setUp() {
        localCache = new ShopLocalCache();
        shopService = new ShopServiceImpl();
        ReflectionTestUtils.setField(shopService, "baseMapper", shopMapper);
        ReflectionTestUtils.setField(shopService, "clientClient", cacheClient);
        ReflectionTestUtils.setField(shopService, "shopLocalCache", localCache);
        ReflectionTestUtils.setField(shopService, "shopCacheInvalidator", shopCacheInvalidator);
    }

    private Shop shop(Long id, String name) {
        Shop shop = new Shop();
        shop.setId(id);
        shop.setName(name);
        return shop;
    }

    @Test
    @DisplayName("L1 本地缓存命中时不访问 Redis")
    void queryById_localHit_skipsRedis() throws Exception {
        localCache.put(1L, shop(1L, "local"), 30, TimeUnit.SECONDS);

        Result result = shopService.queryById(1L);

        assertTrue(result.getSuccess());
        assertEquals("local", ((Shop) result.getData()).getName());
        verifyNoInteractions(cacheClient, shopMapper);
    }

    @Test
    @DisplayName("L1 未命中走 Redis，并把结果回填 L1")
    void queryById_localMiss_usesRedisAndBackfillsLocal() throws Exception {
        Shop shop = shop(2L, "redis");
        when(cacheClient.queryWithLogicalExpire(eq(RedisConstants.CACHE_SHOP_KEY), eq(2L), eq(Shop.class),
                any(), eq(RedisConstants.CACHE_SHOP_TTL), eq(TimeUnit.MINUTES))).thenReturn(shop);

        Result result = shopService.queryById(2L);

        assertEquals("redis", ((Shop) result.getData()).getName());
        assertNotNull(localCache.get(2L));
        // 第二次访问直接命中 L1
        shopService.queryById(2L);
        verify(cacheClient, times(1)).queryWithLogicalExpire(anyString(), any(), any(), any(), anyLong(), any());
    }

    @Test
    @DisplayName("缓存和数据库都不存在时返回失败")
    void queryById_notFound() throws Exception {
        when(cacheClient.queryWithLogicalExpire(anyString(), eq(3L), eq(Shop.class), any(), anyLong(), any()))
                .thenReturn(null);

        Result result = shopService.queryById(3L);

        assertFalse(result.getSuccess());
        assertNull(localCache.get(3L));
    }

    @Test
    @DisplayName("更新商铺：写库后调用缓存失效组件（本地失效 + MQ 广播 + 延迟双删）")
    void update_invalidatesCacheAfterDbUpdate() {
        Shop shop = shop(4L, "new");
        when(shopMapper.updateById(shop)).thenReturn(1);

        Result result = shopService.update(shop);

        assertTrue(result.getSuccess());
        verify(shopMapper).updateById(shop);
        verify(shopCacheInvalidator).invalidate(4L);
    }

    @Test
    @DisplayName("更新商铺：id 为空直接失败，不写库也不失效缓存")
    void update_withoutId_fails() {
        Result result = shopService.update(shop(null, "x"));
        assertFalse(result.getSuccess());
        verifyNoInteractions(shopMapper, shopCacheInvalidator);
    }

    @Test
    @DisplayName("更新商铺：updateById 返回 false 时返回失败且不触发缓存失效")
    void update_dbUpdateFailed_returnsFailWithoutInvalidating() {
        Shop shop = shop(6L, "missing");
        when(shopMapper.updateById(shop)).thenReturn(0);

        Result result = shopService.update(shop);

        assertFalse(result.getSuccess());
        assertEquals("店铺不存在或更新失败", result.getErrorMsg());
        verifyNoInteractions(shopCacheInvalidator);
    }

    @Test
    @DisplayName("更新商铺：事务同步激活时缓存失效延迟到 afterCommit 执行，不在提交前广播")
    void update_withActiveTransaction_invalidatesOnlyAfterCommit() {
        Shop shop = shop(7L, "tx");
        when(shopMapper.updateById(shop)).thenReturn(1);
        TransactionSynchronizationManager.initSynchronization();
        try {
            Result result = shopService.update(shop);

            assertTrue(result.getSuccess());
            verify(shopCacheInvalidator, never()).invalidate(anyLong());

            List<TransactionSynchronization> synchronizations = TransactionSynchronizationManager.getSynchronizations();
            assertEquals(1, synchronizations.size());
            synchronizations.get(0).afterCommit();
            verify(shopCacheInvalidator).invalidate(7L);
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }
}
