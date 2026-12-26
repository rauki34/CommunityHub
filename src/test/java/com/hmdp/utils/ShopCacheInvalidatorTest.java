package com.hmdp.utils;

import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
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
    @DisplayName("更新后：立即失效本地缓存 + 异步广播 MQ（asyncSend）+ 延迟双删 Redis")
    void invalidate_evictsLocal_broadcastsAndDelayedDeletesRedis() throws Exception {
        invalidator.invalidate(1L);

        verify(shopLocalCache).evict(1L);
        verify(rocketMQTemplate).asyncSend(eq("cache-delete-topic"), eq("1"), any(SendCallback.class));
        verify(rocketMQTemplate, never()).convertAndSend(anyString(), anyString());
        // 延迟双删是异步的，等待其执行
        verify(stringRedisTemplate, timeout(2000)).delete("cache:shop:1");
    }

    @Test
    @DisplayName("MQ 不可用（asyncSend 同步抛异常）时降级直接删除 Redis，不影响更新流程")
    void invalidate_mqDown_fallsBackToDeleteRedis() {
        doThrow(new RuntimeException("mq down")).when(rocketMQTemplate)
                .asyncSend(anyString(), any(Object.class), any(SendCallback.class));

        invalidator.invalidate(2L);

        verify(shopLocalCache).evict(2L);
        verify(stringRedisTemplate, atLeastOnce()).delete("cache:shop:2");
    }

    @Test
    @DisplayName("异步发送失败回调：降级删除本机 Redis 缓存且不向业务方抛异常")
    void invalidate_asyncCallbackFailure_deletesRedis() {
        invalidator.invalidate(5L);

        ArgumentCaptor<SendCallback> callback = ArgumentCaptor.forClass(SendCallback.class);
        verify(rocketMQTemplate).asyncSend(eq("cache-delete-topic"), eq("5"), callback.capture());
        assertDoesNotThrow(() -> callback.getValue().onException(new RuntimeException("broker down")));
        verify(stringRedisTemplate, atLeastOnce()).delete("cache:shop:5");
        assertDoesNotThrow(() -> callback.getValue().onSuccess(null));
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
