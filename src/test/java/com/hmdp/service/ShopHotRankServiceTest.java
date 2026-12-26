package com.hmdp.service;

import cn.hutool.json.JSONUtil;
import com.hmdp.entity.ShopHotEvent;
import com.hmdp.mapper.ShopHotEventMapper;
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
        ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
        verify(rocketMQTemplate, atLeastOnce()).convertAndSend(eq(ShopHotRankService.EVENT_TOPIC), captor.capture());
        return JSONUtil.toBean(captor.getValue(), ShopHotEvent.class);
    }

    @Test
    @DisplayName("浏览事件：生成唯一 view 事件并发送到 MQ")
    void recordView_sendsUniqueViewEvent() {
        service.recordView(10L, 7L);
        service.recordView(10L, 7L);

        ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
        verify(rocketMQTemplate, times(2)).convertAndSend(eq(ShopHotRankService.EVENT_TOPIC), captor.capture());
        ShopHotEvent first = JSONUtil.toBean(captor.getAllValues().get(0), ShopHotEvent.class);
        ShopHotEvent second = JSONUtil.toBean(captor.getAllValues().get(1), ShopHotEvent.class);
        assertEquals(ShopHotRankService.TYPE_VIEW, first.getEventType());
        assertEquals(10L, first.getShopId());
        assertEquals(7L, first.getUserId());
        assertTrue(first.getEventId().startsWith("view:"));
        assertNotEquals(first.getEventId(), second.getEventId());
        assertNotNull(first.getEventTime());
    }

    @Test
    @DisplayName("下单/支付事件：eventId 使用业务幂等键 order:{id} / pay:{id}")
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
    @DisplayName("事件发布：缺少店铺/订单号不发送；MQ 异常不向业务方抛出")
    void publishEvent_guardsAndSwallowsMqFailure() {
        service.recordView(null, 1L);
        service.publishOrderEvent(null, 1L, 2L);
        service.publishPayEvent(1L, 1L, null);
        verifyNoInteractions(rocketMQTemplate);

        doThrow(new RuntimeException("mq down")).when(rocketMQTemplate).convertAndSend(anyString(), anyString());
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
