package com.hmdp.listener;

import com.hmdp.utils.ShopCacheInvalidator;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;

/**
 * 缓存失效消费者：收到消息后失效本地 L1 缓存并删除 Redis 缓存。
 * 使用 RocketMQ 广播模式（BROADCASTING）：每个实例都要消费同一条失效消息，保证各节点本地 L1 缓存都被清理；
 * 集群模式（默认 CLUSTERING）只会有一个节点消费，其它节点的 L1 会残留旧值。
 * 失败时抛出异常，由 RocketMQ 重试投递，保证最终一致。
 */
@Component
@Slf4j
@RocketMQMessageListener(
        topic = ShopCacheInvalidator.CACHE_DELETE_TOPIC,
        consumerGroup = "cache-delete-consumer",
        messageModel = MessageModel.BROADCASTING
)
public class CacheDeleteListener implements RocketMQListener<String> {

    @Resource
    private ShopCacheInvalidator shopCacheInvalidator;

    @Override
    public void onMessage(String shopIdStr) {
        shopCacheInvalidator.handleCacheDelete(shopIdStr);
        log.info("缓存失效补偿成功 shopId={}", shopIdStr);
    }
}
