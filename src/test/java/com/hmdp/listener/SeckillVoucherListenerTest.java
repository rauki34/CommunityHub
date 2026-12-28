package com.hmdp.listener;

import com.hmdp.entity.Voucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherService;
import com.hmdp.service.ShopHotRankService;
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
    @Mock
    private IVoucherService voucherService;
    @Mock
    private ShopHotRankService shopHotRankService;
    @InjectMocks
    private SeckillVoucherListener listener;

    @Test
    @DisplayName("监听器：解析消息后调用幂等落库，发布下单热榜事件，并按支付超时时间计算延迟级别发送关单延迟消息")
    void onMessage_handlesOrder_publishesEventAndSendsDelayMessage() {
        when(voucherOrderService.handleSeckillOrder(any())).thenReturn(true);
        when(voucherOrderService.timeoutDelayLevel()).thenReturn(15);
        Voucher voucher = new Voucher();
        voucher.setId(10L);
        voucher.setShopId(66L);
        when(voucherService.getById(10L)).thenReturn(voucher);
        String msg = "{\"id\":2001,\"userId\":7,\"voucherId\":10}";

        listener.onMessage(msg);

        ArgumentCaptor<VoucherOrder> captor = ArgumentCaptor.forClass(VoucherOrder.class);
        verify(voucherOrderService).handleSeckillOrder(captor.capture());
        assertEquals(2001L, captor.getValue().getId());
        assertEquals(7L, captor.getValue().getUserId());
        assertEquals(10L, captor.getValue().getVoucherId());
        verify(shopHotRankService).publishOrderEvent(66L, 7L, 2001L);
        verify(rocketMQTemplate).syncSend(eq("order-timeout-topic"), any(), eq(3000L), eq(15));
    }

    @Test
    @DisplayName("监听器：落库异常向上抛出，交给 RocketMQ 重试，不发送热榜事件与延迟消息")
    void onMessage_dbFailure_propagatesException() {
        doThrow(new RuntimeException("db error")).when(voucherOrderService).handleSeckillOrder(any());
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> listener.onMessage("{\"id\":2002,\"userId\":8,\"voucherId\":11}"));
        verify(rocketMQTemplate, never()).syncSend(anyString(), any(), anyLong(), anyInt());
        verifyNoInteractions(shopHotRankService);
    }

    @Test
    @DisplayName("监听器：热榜事件发布异常不影响延迟关单消息发送")
    void onMessage_hotEventFailure_doesNotBreakOrderFlow() {
        when(voucherOrderService.handleSeckillOrder(any())).thenReturn(true);
        when(voucherOrderService.timeoutDelayLevel()).thenReturn(15);
        Voucher voucher = new Voucher();
        voucher.setId(10L);
        voucher.setShopId(66L);
        when(voucherService.getById(10L)).thenReturn(voucher);
        doThrow(new RuntimeException("mq error")).when(shopHotRankService).publishOrderEvent(anyLong(), anyLong(), anyLong());

        listener.onMessage("{\"id\":2003,\"userId\":9,\"voucherId\":10}");

        verify(voucherOrderService).handleSeckillOrder(any());
        verify(rocketMQTemplate).syncSend(eq("order-timeout-topic"), any(), eq(3000L), eq(15));
    }

    @Test
    @DisplayName("监听器：重复/无效消息（handleSeckillOrder 返回 false）不再发布热榜事件、不再发送延迟消息")
    void onMessage_duplicateOrder_skipsEventAndDelayMessage() {
        when(voucherOrderService.handleSeckillOrder(any())).thenReturn(false);

        listener.onMessage("{\"id\":2004,\"userId\":10,\"voucherId\":12}");

        verify(voucherOrderService).handleSeckillOrder(any());
        verifyNoInteractions(shopHotRankService, rocketMQTemplate, voucherService);
    }
}
