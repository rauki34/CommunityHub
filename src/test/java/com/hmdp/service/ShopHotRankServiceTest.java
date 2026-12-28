package com.hmdp.service;

import cn.hutool.json.JSONUtil;
import com.hmdp.entity.ShopHotEvent;
import com.hmdp.mapper.ShopHotEventMapper;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ShopHotRankServiceTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private RocketMQTemplate rocketMQTemplate;
    @Mock
    private IShopService shopService;
    @Mock
    private ValueOperations<String, String> valueOperations;
    @Mock
    private ZSetOperations<String, String> zSetOperations;
    @Mock
    private HashOperations<String, Object, Object> hashOperations;
    @Mock
    private ShopHotEventMapper shopHotEventMapper;

    private ShopHotRankService service;

    @BeforeEach
    void setUp() {
        service = new ShopHotRankService();
        ReflectionTestUtils.setField(service, "stringRedisTemplate", stringRedisTemplate);
        ReflectionTestUtils.setField(service, "rocketMQTemplate", rocketMQTemplate);
        ReflectionTestUtils.setField(service, "shopService", shopService);
        ReflectionTestUtils.setField(service, "baseMapper", shopHotEventMapper);
    }

    private ShopHotEvent parseSent() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Object> payload = ArgumentCaptor.forClass(Object.class);
        verify(rocketMQTemplate, atLeastOnce())
                .asyncSend(eq(ShopHotRankService.EVENT_TOPIC), payload.capture(), any(SendCallback.class));
        // 确保事件走异步发送而不是同步发送
        verify(rocketMQTemplate, never()).convertAndSend(eq(ShopHotRankService.EVENT_TOPIC), anyString());
        return JSONUtil.toBean(String.valueOf(payload.getValue()), ShopHotEvent.class);
    }

    @Test
    @DisplayName("浏览事件：异步发送唯一 view 事件到 MQ（asyncSend，不阻塞业务线程）")
    void recordView_sendsUniqueViewEventAsync() {
        service.recordView(10L, 7L);
        service.recordView(10L, 7L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Object> payload = ArgumentCaptor.forClass(Object.class);
        verify(rocketMQTemplate, times(2))
                .asyncSend(eq(ShopHotRankService.EVENT_TOPIC), payload.capture(), any(SendCallback.class));
        verify(rocketMQTemplate, never()).convertAndSend(anyString(), anyString());

        ShopHotEvent first = JSONUtil.toBean(String.valueOf(payload.getAllValues().get(0)), ShopHotEvent.class);
        ShopHotEvent second = JSONUtil.toBean(String.valueOf(payload.getAllValues().get(1)), ShopHotEvent.class);
        assertEquals(ShopHotRankService.TYPE_VIEW, first.getEventType());
        assertEquals(10L, first.getShopId());
        assertEquals(7L, first.getUserId());
        assertTrue(first.getEventId().startsWith("view:"));
        assertNotEquals(first.getEventId(), second.getEventId());
        assertNotNull(first.getEventTime());
    }

    @Test
    @DisplayName("下单/支付事件：eventId 使用业务幂等键 order:{id} / pay:{id}，走异步发送")
    void orderAndPayEvents_useDeterministicEventId() {
        service.publishOrderEvent(10L, 7L, 555L);
        ShopHotEvent orderEvent = parseSent();
        assertEquals("order:555", orderEvent.getEventId());
        assertEquals(ShopHotRankService.TYPE_ORDER, orderEvent.getEventType());
        assertEquals(10L, orderEvent.getShopId());

        reset(rocketMQTemplate);
        service.publishPayEvent(10L, 7L, 555L);
        ShopHotEvent payEvent = parseSent();
        assertEquals("pay:555", payEvent.getEventId());
        assertEquals(ShopHotRankService.TYPE_PAY, payEvent.getEventType());
    }

    @Test
    @DisplayName("事件异步发送：回调失败仅记录日志不抛出，成功回调正常返回")
    void asyncSend_callbacksDoNotThrow() {
        service.recordView(10L, 1L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<SendCallback> callback = ArgumentCaptor.forClass(SendCallback.class);
        verify(rocketMQTemplate).asyncSend(eq(ShopHotRankService.EVENT_TOPIC), any(Object.class), callback.capture());
        assertDoesNotThrow(() -> callback.getValue().onException(new RuntimeException("broker down")));
        assertDoesNotThrow(() -> callback.getValue().onSuccess(null));
    }

    @Test
    @DisplayName("事件发布：缺少店铺/订单号不发送；asyncSend 同步抛异常也不向业务方抛出")
    void publishEvent_guardsAndSwallowsSyncFailure() {
        service.recordView(null, 1L);
        service.publishOrderEvent(null, 1L, 2L);
        service.publishPayEvent(1L, 1L, null);
        verifyNoInteractions(rocketMQTemplate);

        doThrow(new RuntimeException("producer unavailable"))
                .when(rocketMQTemplate).asyncSend(anyString(), any(Object.class), any(SendCallback.class));
        assertDoesNotThrow(() -> service.recordView(10L, 1L));
    }

    @Test
    @DisplayName("消费：重复 eventId 被 SETNX 去重，不写库也不更新计数")
    void consumeEvent_duplicate_ignored() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(eq("hot:dedupe:view:abc"), eq("1"), anyLong(), any()))
                .thenReturn(false);
        ShopHotEvent event = new ShopHotEvent().setEventId("view:abc").setShopId(1L)
                .setUserId(2L).setEventType("VIEW").setEventTime(System.currentTimeMillis());

        assertFalse(service.consumeEvent(event));
        verifyNoInteractions(shopHotEventMapper);
        verify(stringRedisTemplate, never()).opsForZSet();
    }

    @Test
    @DisplayName("消费：字段缺失或类型非法直接忽略，不占用去重 key")
    void consumeEvent_invalidEvent_ignored() {
        assertFalse(service.consumeEvent(null));
        assertFalse(service.consumeEvent(new ShopHotEvent().setShopId(1L).setEventType("VIEW")));
        assertFalse(service.consumeEvent(new ShopHotEvent().setEventId("x").setShopId(1L).setEventType("UNKNOWN")));
        verifyNoInteractions(stringRedisTemplate, shopHotEventMapper);
    }

    @Test
    @DisplayName("消费：DB 唯一键冲突（去重 key 过期后重放）直接忽略，不再重复累加窗口计数")
    void consumeEvent_dbDuplicate_doesNotUpdateWindowCounters() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(eq("hot:dedupe:order:9"), eq("1"), anyLong(), any())).thenReturn(true);
        when(shopHotEventMapper.insert(any(ShopHotEvent.class)))
                .thenThrow(new DuplicateKeyException("duplicate event_id"));
        ShopHotEvent event = new ShopHotEvent().setEventId("order:9").setShopId(1L)
                .setUserId(2L).setEventType("ORDER").setEventTime(System.currentTimeMillis());

        assertFalse(service.consumeEvent(event));

        verify(shopHotEventMapper, never()).delete(any());
        verify(stringRedisTemplate, never()).opsForZSet();
    }

    @Test
    @DisplayName("消费：计数更新失败时回滚刚插入的 DB 行并释放去重 key，抛出异常交给 MQ 重试")
    void consumeEvent_counterFailure_rollsBackDbRowAndDedupeKey() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(eq("hot:dedupe:view:fail"), eq("1"), anyLong(), any())).thenReturn(true);
        when(shopHotEventMapper.insert(any(ShopHotEvent.class))).thenReturn(1);
        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOperations);
        when(zSetOperations.incrementScore(anyString(), anyString(), anyDouble()))
                .thenThrow(new RuntimeException("redis down"));
        ShopHotEvent event = new ShopHotEvent().setEventId("view:fail").setShopId(1L)
                .setUserId(2L).setEventType("VIEW").setEventTime(System.currentTimeMillis());

        assertThrows(RuntimeException.class, () -> service.consumeEvent(event));

        verify(shopHotEventMapper).delete(any());
        verify(stringRedisTemplate).delete("hot:dedupe:view:fail");
    }

    @Test
    @DisplayName("快照刷新：抢不到分布式锁直接跳过，不查数据也不写快照")
    void refreshSnapshot_lockNotAcquired_skips() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(eq(ShopHotRankService.REFRESH_LOCK_KEY), anyString(),
                eq(10L), eq(TimeUnit.SECONDS))).thenReturn(false);

        assertEquals(0, service.refreshSnapshot());

        verify(stringRedisTemplate, never()).opsForZSet();
        verify(shopHotEventMapper, never()).selectList(any());
        verify(stringRedisTemplate, never()).execute(any(RedisScript.class), anyList(), any());
    }

    @Test
    @DisplayName("快照刷新：抢到锁后用 Lua 原子替换快照（临时 key 带 UUID 后缀）并比对 token 释放锁")
    void refreshSnapshot_lockAcquired_usesAtomicReplaceScript() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(eq(ShopHotRankService.REFRESH_LOCK_KEY), anyString(),
                eq(10L), eq(TimeUnit.SECONDS))).thenReturn(true);
        when(stringRedisTemplate.opsForZSet()).thenReturn(zSetOperations);
        when(zSetOperations.range(anyString(), anyLong(), anyLong())).thenReturn(Collections.emptySet());
        ShopHotEvent dbEvent = new ShopHotEvent().setEventId("view:db").setShopId(3L)
                .setUserId(9L).setEventType("VIEW").setEventTime(System.currentTimeMillis());
        when(shopHotEventMapper.selectList(any())).thenReturn(Collections.singletonList(dbEvent));
        when(shopService.listByIds(anyList())).thenReturn(Collections.emptyList());
        when(stringRedisTemplate.opsForHash()).thenReturn(hashOperations);
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any())).thenReturn(1L);

        assertEquals(1, service.refreshSnapshot());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> keysCaptor = ArgumentCaptor.forClass(List.class);
        verify(stringRedisTemplate).execute(any(RedisScript.class), keysCaptor.capture(), any(), any(), any());
        List<String> keys = keysCaptor.getValue();
        assertEquals(5, keys.size());
        assertTrue(keys.get(0).startsWith(ShopHotRankService.SNAPSHOT_HASH_KEY + ":tmp:"), "临时 Hash key 应带唯一后缀");
        assertEquals(ShopHotRankService.SNAPSHOT_HASH_KEY, keys.get(1));
        assertTrue(keys.get(2).startsWith(ShopHotRankService.SNAPSHOT_ZSET_KEY + ":tmp:"), "临时 ZSET key 应带唯一后缀");
        assertEquals(ShopHotRankService.SNAPSHOT_ZSET_KEY, keys.get(3));
        assertEquals(ShopHotRankService.SNAPSHOT_TIME_KEY, keys.get(4));
        assertNotEquals(keys.get(0), keys.get(2));
        // 释放刷新锁同样走 Lua 比对 token
        verify(stringRedisTemplate).execute(any(RedisScript.class),
                eq(Collections.singletonList(ShopHotRankService.REFRESH_LOCK_KEY)), anyString());
    }
}
