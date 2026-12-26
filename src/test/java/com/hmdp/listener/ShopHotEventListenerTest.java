package com.hmdp.listener;

import com.hmdp.entity.ShopHotEvent;
import com.hmdp.service.ShopHotRankService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ShopHotEventListenerTest {

    @Mock
    private ShopHotRankService shopHotRankService;
    @InjectMocks
    private ShopHotEventListener listener;

    @Test
    @DisplayName("监听器：解析事件 JSON 并交给服务消费")
    void onMessage_parsesAndConsumes() {
        String msg = "{\"eventId\":\"order:9\",\"shopId\":5,\"userId\":3,\"eventType\":\"ORDER\",\"eventTime\":1700000000000}";
        when(shopHotRankService.consumeEvent(any())).thenReturn(true);

        listener.onMessage(msg);

        ArgumentCaptor<ShopHotEvent> captor = ArgumentCaptor.forClass(ShopHotEvent.class);
        verify(shopHotRankService).consumeEvent(captor.capture());
        assertEquals("order:9", captor.getValue().getEventId());
        assertEquals(5L, captor.getValue().getShopId());
        assertEquals(3L, captor.getValue().getUserId());
        assertEquals("ORDER", captor.getValue().getEventType());
        assertEquals(1700000000000L, captor.getValue().getEventTime());
    }

    @Test
    @DisplayName("监听器：消费异常向上抛出，交给 MQ 重试")
    void onMessage_failure_propagates() {
        doThrow(new RuntimeException("db down")).when(shopHotRankService).consumeEvent(any());
        assertThrows(RuntimeException.class, () -> listener.onMessage("{\"eventId\":\"view:1\",\"shopId\":5,\"eventType\":\"VIEW\"}"));
    }
}
