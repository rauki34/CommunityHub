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
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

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
}
