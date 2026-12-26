package com.hmdp.listener;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SeckillVoucherListenerTest {

    @Mock
    private VoucherOrderServiceImpl voucherOrderService;
    @Mock
    private RocketMQTemplate rocketMQTemplate;
    @InjectMocks
    private SeckillVoucherListener listener;

    @Test
    @DisplayName("监听器：解析消息后调用幂等落库，并按支付超时时间计算延迟级别发送关单延迟消息")
    void onMessage_handlesOrderAndSendsDelayMessage() {
        when(voucherOrderService.timeoutDelayLevel()).thenReturn(15);
        String msg = "{\"id\":2001,\"userId\":7,\"voucherId\":10}";

        listener.onMessage(msg);

        ArgumentCaptor<VoucherOrder> captor = ArgumentCaptor.forClass(VoucherOrder.class);
        verify(voucherOrderService).handleSeckillOrder(captor.capture());
        assertEquals(2001L, captor.getValue().getId());
        assertEquals(7L, captor.getValue().getUserId());
        assertEquals(10L, captor.getValue().getVoucherId());
        verify(rocketMQTemplate).syncSend(eq("order-timeout-topic"), any(), eq(3000L), eq(15));
    }

    @Test
    @DisplayName("监听器：落库异常向上抛出，交给 RocketMQ 重试")
    void onMessage_dbFailure_propagatesException() {
        doThrow(new RuntimeException("db error")).when(voucherOrderService).handleSeckillOrder(any());
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> listener.onMessage("{\"id\":2002,\"userId\":8,\"voucherId\":11}"));
        verify(rocketMQTemplate, never()).syncSend(anyString(), any(), anyLong(), anyInt());
    }
}
