package com.hmdp.mq;

import cn.hutool.json.JSONUtil;
import com.hmdp.entity.VoucherOrder;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.List;
import java.util.Map;

/**
 * 秒杀 Outbox 中继：
 * 秒杀 Lua 脚本在原子预占库存的同时把订单消息写入 Redis Stream（Outbox），
 * 本中继以消费者组方式读取 Stream 并可靠投递到 RocketMQ，投递成功后才 ACK。
 * 投递失败的消息停留在 pending-list，下一轮从 pending-list 重试，保证不丢单。
 */
@Slf4j
@Component
public class SeckillOutboxRelay {

    public static final String STREAM_KEY = "stream.orders";
    public static final String GROUP = "seckill-order-relay";
    public static final String CONSUMER = "relay-1";
    public static final String ORDER_TOPIC = "seckill-order-topic";

    private static final int BATCH_SIZE = 20;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    private volatile boolean groupReady = false;

    @Scheduled(fixedDelayString = "${hmdp.seckill.outbox-relay-interval-ms:500}")
    public void relay() {
        try {
            int relayed = relayOnce();
            if (relayed > 0) {
                log.debug("秒杀 Outbox 中继完成，本轮投递 {} 条", relayed);
            }
        } catch (Exception e) {
            log.error("秒杀 Outbox 中继异常，将在下一轮重试", e);
        }
    }

    /**
     * 执行一轮中继：先消费新消息，再重试 pending-list 中投递失败的消息。
     * @return 本轮成功投递并 ACK 的消息条数
     */
    public int relayOnce() {
        ensureGroup();
        try {
            int relayed = 0;
            // 1. 未投递过的新消息（>）
            relayed += drain(StreamOffset.create(STREAM_KEY, ReadOffset.lastConsumed()));
            // 2. 已读取但投递失败、未 ACK 的 pending 消息（0 表示读取当前消费者的 pending-list）
            relayed += drain(StreamOffset.create(STREAM_KEY, ReadOffset.from("0")));
            return relayed;
        } catch (RuntimeException e) {
            if (isNoGroup(e)) {
                // Stream 被删除/清空或 Redis 被 flush 后消费者组丢失：
                // 重置标记并重建消费者组（从 0 开始，重放流内未消费消息），下一轮即可恢复投递
                log.warn("秒杀 Outbox 消费者组丢失(NOGROUP)，重建消费者组并重放流内消息");
                groupReady = false;
                ensureGroup();
                return 0;
            }
            throw e;
        }
    }

    private boolean isNoGroup(Throwable e) {
        Throwable cur = e;
        while (cur != null) {
            String msg = cur.getMessage();
            if (msg != null && msg.contains("NOGROUP")) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private int drain(StreamOffset<String> offset) {
        int relayed = 0;
        while (true) {
            List<MapRecord<String, Object, Object>> records = stringRedisTemplate.opsForStream()
                    .read(Consumer.from(GROUP, CONSUMER), StreamReadOptions.empty().count(BATCH_SIZE), offset);
            if (records == null || records.isEmpty()) {
                break;
            }
            for (MapRecord<String, Object, Object> record : records) {
                if (!relayRecord(record)) {
                    // 投递失败：保留 pending，结束本轮，等待下一轮重试
                    return relayed;
                }
                relayed++;
            }
            if (records.size() < BATCH_SIZE) {
                break;
            }
        }
        return relayed;
    }

    private boolean relayRecord(MapRecord<String, Object, Object> record) {
        String recordId = record.getId().getValue();
        try {
            VoucherOrder order = toOrder(record.getValue());
            if (order == null) {
                log.error("秒杀 Outbox 消息字段缺失，丢弃 recordId={} value={}", recordId, record.getValue());
                acknowledge(recordId);
                return true;
            }
            rocketMQTemplate.convertAndSend(ORDER_TOPIC, JSONUtil.toJsonStr(order));
            acknowledge(recordId);
            return true;
        } catch (NumberFormatException e) {
            // 格式错误重试无意义，直接丢弃避免阻塞后续消息
            log.error("秒杀 Outbox 消息格式错误，丢弃 recordId={}", recordId, e);
            acknowledge(recordId);
            return true;
        } catch (Exception e) {
            log.error("秒杀 Outbox 投递 RocketMQ 失败，保留 pending 等待重试 recordId={}", recordId, e);
            return false;
        }
    }

    private void acknowledge(String recordId) {
        stringRedisTemplate.opsForStream().acknowledge(STREAM_KEY, GROUP, recordId);
        // 已 ACK 后从 Stream 删除该条，避免消息永久堆积占用内存，也减少 NOGROUP 重建组时的全量重放量
        try {
            Long deleted = stringRedisTemplate.opsForStream().delete(STREAM_KEY, recordId);
            if (deleted == null || deleted == 0L) {
                log.debug("Stream 消息已 ACK 但未删除（可能已被清理）recordId={}", recordId);
            }
        } catch (Exception e) {
            // 删除失败不影响投递结果（已 ACK），下一轮也不会重复投递；记录日志便于排查
            log.warn("Stream 消息已 ACK 但删除失败 recordId={}", recordId, e);
        }
    }

    private VoucherOrder toOrder(Map<Object, Object> values) {
        if (values == null) {
            return null;
        }
        Object userId = values.get("userId");
        Object voucherId = values.get("voucherId");
        Object id = values.get("id");
        if (userId == null || voucherId == null || id == null) {
            return null;
        }
        VoucherOrder order = new VoucherOrder();
        order.setId(Long.valueOf(id.toString()));
        order.setUserId(Long.valueOf(userId.toString()));
        order.setVoucherId(Long.valueOf(voucherId.toString()));
        return order;
    }

    private void ensureGroup() {
        if (groupReady) {
            return;
        }
        synchronized (this) {
            if (groupReady) {
                return;
            }
            try {
                stringRedisTemplate.opsForStream().createGroup(STREAM_KEY, ReadOffset.from("0"), GROUP);
            } catch (Exception e) {
                String msg = e.getMessage() == null ? "" : e.getMessage();
                // 消费者组已存在：忽略
                if (!msg.contains("BUSYGROUP")) {
                    throw new IllegalStateException("初始化秒杀 Outbox 消费者组失败", e);
                }
            }
            groupReady = true;
        }
    }
}
