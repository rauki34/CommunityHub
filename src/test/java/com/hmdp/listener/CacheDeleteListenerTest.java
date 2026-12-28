package com.hmdp.listener;

import com.hmdp.utils.ShopCacheInvalidator;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class CacheDeleteListenerTest {

    @Mock
    private ShopCacheInvalidator invalidator;
    @InjectMocks
    private CacheDeleteListener listener;

    @Test
    @DisplayName("监听器委托给失效组件处理")
    void onMessage_delegates() {
        listener.onMessage("10");
        verify(invalidator).handleCacheDelete("10");
    }

    @Test
    @DisplayName("监听器声明为广播模式：多实例每个节点都能消费缓存失效消息")
    void listener_usesBroadcastingMessageModel() {
        RocketMQMessageListener annotation = CacheDeleteListener.class.getAnnotation(RocketMQMessageListener.class);
        assertNotNull(annotation);
        assertEquals(MessageModel.BROADCASTING, annotation.messageModel(),
                "缓存失效消息必须广播给所有节点，否则其它节点 L1 缓存不会失效");
        assertEquals("cache-delete-topic", annotation.topic());
        assertEquals("cache-delete-consumer", annotation.consumerGroup());
    }

    @Test
    @DisplayName("处理失败时异常向上抛出，交给 MQ 重试")
    void onMessage_propagatesException() {
        doThrow(new IllegalStateException("boom")).when(invalidator).handleCacheDelete("11");
        assertThrows(IllegalStateException.class, () -> listener.onMessage("11"));
    }
}
