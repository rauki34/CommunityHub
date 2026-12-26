package com.hmdp.listener;

import com.hmdp.utils.ShopCacheInvalidator;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;

/**
 * 缓存失效消费者：收到消息后失效本地 L1 缓存并删除 Redis 缓存。
 * 失败时抛出异常，由 RocketMQ 重试投递，保证最终一致。
 */
@Component
@Slf4j
@RocketMQMessageListener(topic = ShopCacheInvalidator.CACHE_DELETE_TOPIC, consumerGroup = "cache-delete-consumer")
public class CacheDeleteListener implements RocketMQListener<String> {

    @Resource
    private ShopCacheInvalidator shopCacheInvalidator;

    @Override
    public void onMessage(String shopIdStr) {
        shopCacheInvalidator.handleCacheDelete(shopIdStr);
        log.info("缓存失效补偿成功 shopId={}", shopIdStr);
    }
}
