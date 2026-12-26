package com.hmdp.utils;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 商铺缓存一致性组件：
 * 1. 数据库更新提交后，先失效本机 L1（Caffeine）缓存；
 * 2. 通过 RocketMQ 广播 cache-delete 消息，通知所有节点失效 L1 并删除 Redis 缓存（L2）；
 * 3. 延迟补删一次 Redis 缓存（延迟双删），覆盖并发重建把旧值写回的窗口。
 */
@Slf4j
@Component
public class ShopCacheInvalidator {

    public static final String CACHE_DELETE_TOPIC = "cache-delete-topic";

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private ShopLocalCache shopLocalCache;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Value("${hmdp.cache.delay-delete-ms:500}")
    private long delayDeleteMs = 500L;

    private ScheduledExecutorService delayer;

    @PostConstruct
    public void init() {
        AtomicInteger seq = new AtomicInteger();
        delayer = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "shop-cache-delay-delete-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    @PreDestroy
    public void destroy() {
        if (delayer != null) {
            delayer.shutdownNow();
        }
    }

    /**
     * 商铺更新提交后调用：立即失效本机 L1、广播其他节点、并延迟双删。
     */
    public void invalidate(Long shopId) {
        if (shopId == null) {
            return;
        }
        shopLocalCache.evict(shopId);
        try {
            // 异步广播所有节点（含本机）失效本地缓存并删除 Redis，不阻塞更新请求/事务提交
            rocketMQTemplate.asyncSend(CACHE_DELETE_TOPIC, String.valueOf(shopId), new SendCallback() {
                @Override
                public void onSuccess(SendResult sendResult) {
                    // 发送成功，各节点由消费者失效本地缓存并删除 Redis
                }

                @Override
                public void onException(Throwable e) {
                    // 异步投递失败：降级直接删除本机 Redis 缓存（仍有延迟双删兜底）
                    log.error("异步广播缓存失效消息失败，降级为直接删除 Redis 缓存，shopId={}", shopId, e);
                    deleteRedisQuietly(shopId);
                }
            });
        } catch (Exception e) {
            // MQ 不可用时至少保证本机 Redis 缓存被删掉，避免读到旧值
            log.error("广播缓存失效消息失败，降级为直接删除 Redis 缓存，shopId={}", shopId, e);
            deleteRedisQuietly(shopId);
        }
        scheduleDelayedDelete(shopId);
    }

    /**
     * 延迟双删：等待并发读请求可能把旧值回填之后再删一次。
     */
    public void scheduleDelayedDelete(Long shopId) {
        if (delayer == null || delayDeleteMs < 0) {
            return;
        }
        delayer.schedule(() -> {
            try {
                deleteRedis(shopId);
            } catch (Exception e) {
                log.error("延迟双删失败 shopId={}", shopId, e);
            }
        }, delayDeleteMs, TimeUnit.MILLISECONDS);
    }

    /**
     * MQ 消费者调用：每个节点都执行，失效本地缓存并删除 Redis。
     * 删除 Redis 失败时抛出异常，让 RocketMQ 重试。
     */
    public void handleCacheDelete(String shopIdStr) {
        Long shopId = Long.valueOf(shopIdStr);
        shopLocalCache.evict(shopId);
        deleteRedis(shopId);
    }

    public void deleteRedis(Long shopId) {
        stringRedisTemplate.delete(RedisConstants.CACHE_SHOP_KEY + shopId);
    }

    private void deleteRedisQuietly(Long shopId) {
        try {
            deleteRedis(shopId);
        } catch (Exception ex) {
            log.error("降级删除 Redis 缓存也失败，等待延迟双删重试 shopId={}", shopId, ex);
        }
    }
}
