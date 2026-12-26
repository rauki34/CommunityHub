package com.hmdp.utils;

import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ShopCacheInvalidatorTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private ShopLocalCache shopLocalCache;
    @Mock
    private RocketMQTemplate rocketMQTemplate;

    @InjectMocks
    private ShopCacheInvalidator invalidator;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(invalidator, "delayDeleteMs", 50L);
        invalidator.init();
    }

    @AfterEach
    void tearDown() {
        invalidator.destroy();
    }

    @Test
    @DisplayName("更新后：立即失效本地缓存 + 广播 MQ + 延迟双删 Redis")
    void invalidate_evictsLocal_broadcasts_andDelayedDeletesRedis() throws Exception {
        invalidator.invalidate(1L);

        verify(shopLocalCache).evict(1L);
        verify(rocketMQTemplate).convertAndSend("cache-delete-topic", "1");
        // 延迟双删是异步的，等待其执行
        verify(stringRedisTemplate, timeout(2000)).delete("cache:shop:1");
    }

    @Test
    @DisplayName("MQ 不可用时降级直接删除 Redis，不影响更新流程")
    void invalidate_mqDown_fallsBackToDeleteRedis() {
        doThrow(new RuntimeException("mq down")).when(rocketMQTemplate)
                .convertAndSend(anyString(), anyString());

        invalidator.invalidate(2L);

        verify(shopLocalCache).evict(2L);
        verify(stringRedisTemplate, atLeastOnce()).delete("cache:shop:2");
    }

    @Test
    @DisplayName("消费者处理：失效本地缓存并删除 Redis")
    void handleCacheDelete_evictsLocalAndDeletesRedis() {
        invalidator.handleCacheDelete("3");
        verify(shopLocalCache).evict(3L);
        verify(stringRedisTemplate).delete("cache:shop:3");
    }

    @Test
    @DisplayName("消费者处理失败时抛出异常，触发 MQ 重试")
    void handleCacheDelete_failure_propagatesForRetry() {
        when(stringRedisTemplate.delete("cache:shop:4")).thenThrow(new RuntimeException("redis down"));
        assertThrows(RuntimeException.class, () -> invalidator.handleCacheDelete("4"));
        verify(shopLocalCache).evict(4L);
    }

    @Test
    @DisplayName("空 shopId 不执行任何操作")
    void invalidate_null_ignored() {
        invalidator.invalidate(null);
        verifyNoInteractions(shopLocalCache, rocketMQTemplate, stringRedisTemplate);
    }
}
