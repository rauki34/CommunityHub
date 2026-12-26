package com.hmdp.listener;

import com.hmdp.utils.ShopCacheInvalidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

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
    @DisplayName("处理失败时异常向上抛出，交给 MQ 重试")
    void onMessage_propagatesException() {
        doThrow(new IllegalStateException("boom")).when(invalidator).handleCacheDelete("11");
        assertThrows(IllegalStateException.class, () -> listener.onMessage("11"));
    }
}
