package com.hmdp.mq;

import com.hmdp.entity.VoucherOrder;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SeckillOutboxRelayTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private StreamOperations<String, Object, Object> streamOperations;
    @Mock
    private RocketMQTemplate rocketMQTemplate;

    @InjectMocks
    private SeckillOutboxRelay relay;

    @BeforeEach
    void setUp() {
        lenient().when(stringRedisTemplate.opsForStream()).thenReturn(streamOperations);
        // 默认消费者组已存在
        lenient().when(streamOperations.createGroup(anyString(), any(ReadOffset.class), anyString())).thenReturn(null);
    }

    private MapRecord<String, Object, Object> mockRecord(String id, Map<Object, Object> values) {
        @SuppressWarnings("unchecked")
        MapRecord<String, Object, Object> record = mock(MapRecord.class);
        lenient().when(record.getId()).thenReturn(RecordId.of(id));
        lenient().when(record.getValue()).thenReturn(values);
        return record;
    }

    private Map<Object, Object> validValues() {
        Map<Object, Object> values = new HashMap<>();
        values.put("userId", "7");
        values.put("voucherId", "10");
        values.put("id", "2001");
        return values;
    }

    @SuppressWarnings("unchecked")
    private void stubReads(java.util.List<MapRecord<String, Object, Object>>... results) {
        org.mockito.stubbing.OngoingStubbing<java.util.List<MapRecord<String, Object, Object>>> stub =
                when(streamOperations.read(any(Consumer.class), any(StreamReadOptions.class), any(StreamOffset.class)));
        for (java.util.List<MapRecord<String, Object, Object>> r : results) {
            stub = stub.thenReturn(r);
        }
    }

    @Test
    @DisplayName("中继：读取 Stream 新消息并投递 RocketMQ，成功后 ACK")
    void relayOnce_sendsAndAcks() {
        MapRecord<String, Object, Object> rec = mockRecord("1-0", validValues());
        stubReads(Collections.singletonList(rec), Collections.emptyList());
        when(streamOperations.acknowledge("stream.orders", "seckill-order-relay", "1-0")).thenReturn(1L);

        int relayed = relay.relayOnce();

        assertEquals(1, relayed);
        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(rocketMQTemplate).convertAndSend(eq("seckill-order-topic"), body.capture());
        VoucherOrder sent = cn.hutool.json.JSONUtil.toBean(body.getValue(), VoucherOrder.class);
        assertEquals(2001L, sent.getId());
        assertEquals(7L, sent.getUserId());
        assertEquals(10L, sent.getVoucherId());
        verify(streamOperations).acknowledge("stream.orders", "seckill-order-relay", "1-0");
        // 投递并 ACK 成功后删除该条，避免 Stream 无限增长
        verify(streamOperations).delete("stream.orders", "1-0");
    }

    @Test
    @DisplayName("中继：MQ 投递失败不 ACK、不抛异常，消息留在 pending-list 等待下一轮重试")
    void relayOnce_mqFailure_keepsPendingForRetry() {
        MapRecord<String, Object, Object> rec = mockRecord("2-0", validValues());
        stubReads(Collections.singletonList(rec), Collections.emptyList());
        doThrow(new RuntimeException("mq down")).when(rocketMQTemplate).convertAndSend(anyString(), anyString());

        int relayed = relay.relayOnce();

        assertEquals(0, relayed);
        verify(streamOperations, never()).acknowledge(anyString(), anyString(), anyString());
        verify(streamOperations, never()).delete(anyString(), any(String[].class));

        // 下一轮：消息从 pending-list 被重新读取并投递成功
        reset(streamOperations, rocketMQTemplate);
        when(stringRedisTemplate.opsForStream()).thenReturn(streamOperations);
        stubReads(Collections.emptyList(), Collections.singletonList(rec));
        int retried = relay.relayOnce();
        assertEquals(1, retried);
        verify(streamOperations).acknowledge("stream.orders", "seckill-order-relay", "2-0");
        verify(streamOperations).delete("stream.orders", "2-0");
    }

    @Test
    @DisplayName("中继：字段缺失的消息丢弃并 ACK，不阻塞后续消息")
    void relayOnce_malformedMessage_discardedAndAcked() {
        MapRecord<String, Object, Object> rec = mockRecord("3-0", new HashMap<>());
        stubReads(Collections.singletonList(rec), Collections.emptyList());

        int relayed = relay.relayOnce();

        assertEquals(1, relayed);
        verify(rocketMQTemplate, never()).convertAndSend(anyString(), anyString());
        verify(streamOperations).acknowledge("stream.orders", "seckill-order-relay", "3-0");
        verify(streamOperations).delete("stream.orders", "3-0");
    }

    @Test
    @DisplayName("消费者组只初始化一次；已存在（BUSYGROUP）时忽略异常")
    void ensureGroup_onlyOnce_andIgnoresBusyGroup() {
        when(streamOperations.createGroup(eq("stream.orders"), any(ReadOffset.class), eq("seckill-order-relay")))
                .thenThrow(new RuntimeException("BUSYGROUP Consumer Group name already exists"));
        stubReads(Collections.emptyList(), Collections.emptyList(), Collections.emptyList(), Collections.emptyList());

        relay.relayOnce();
        relay.relayOnce();

        verify(streamOperations, times(1)).createGroup(eq("stream.orders"), any(ReadOffset.class), eq("seckill-order-relay"));
    }

    @Test
    @DisplayName("消费者组初始化遇到非 BUSYGROUP 异常时抛出，由调度层下一轮重试")
    void ensureGroup_unexpectedError_throws() {
        when(streamOperations.createGroup(anyString(), any(ReadOffset.class), anyString()))
                .thenThrow(new RuntimeException("connection refused"));
        assertThrows(IllegalStateException.class, () -> relay.relayOnce());
    }

    @Test
    @DisplayName("Stream/消费者组被清空(NOGROUP)：重置并重建消费者组，下一轮恢复投递")
    void relayOnce_noGroup_recreatesGroupAndRecovers() {
        // 首次调用正常（消费者组已初始化）
        stubReads(Collections.emptyList(), Collections.emptyList());
        relay.relayOnce();
        verify(streamOperations, times(1))
                .createGroup(eq("stream.orders"), any(ReadOffset.class), eq("seckill-order-relay"));

        // 模拟 stream.orders 被删除/flush：XREADGROUP 抛 NOGROUP
        when(streamOperations.read(any(Consumer.class), any(StreamReadOptions.class), any(StreamOffset.class)))
                .thenThrow(new RuntimeException(
                        "ERR NOGROUP No such key 'stream.orders' or consumer group 'seckill-order-relay'"));

        int relayed = relay.relayOnce();

        assertEquals(0, relayed);
        verify(streamOperations, times(2))
                .createGroup(eq("stream.orders"), any(ReadOffset.class), eq("seckill-order-relay"));
        verifyNoInteractions(rocketMQTemplate);

        // 下一轮读取恢复：重建的消费者组从 0 开始重放流内消息
        reset(streamOperations);
        MapRecord<String, Object, Object> rec = mockRecord("9-0", validValues());
        stubReads(Collections.singletonList(rec), Collections.emptyList());
        when(streamOperations.acknowledge("stream.orders", "seckill-order-relay", "9-0")).thenReturn(1L);

        assertEquals(1, relay.relayOnce());
        verify(rocketMQTemplate).convertAndSend(eq("seckill-order-topic"), anyString());
        verify(streamOperations).acknowledge("stream.orders", "seckill-order-relay", "9-0");
        verify(streamOperations).delete("stream.orders", "9-0");
    }

    @Test
    @DisplayName("非 NOGROUP 的读取异常向上抛出，交给调度层重试")
    void relayOnce_otherReadError_propagates() {
        when(streamOperations.read(any(Consumer.class), any(StreamReadOptions.class), any(StreamOffset.class)))
                .thenThrow(new RuntimeException("redis connection refused"));
        assertThrows(RuntimeException.class, () -> relay.relayOnce());
        verifyNoInteractions(rocketMQTemplate);
    }
}
