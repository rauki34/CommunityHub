package com.hmdp;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 秒杀 Lua 脚本真实 Redis 集成测试（验证原子预占：不超卖、不重复、Outbox 消息数与成功数一致）。
 * 本机未启动 Redis 时自动跳过。
 */
class SeckillLuaRedisTest {

    private static LettuceConnectionFactory factory;
    private static StringRedisTemplate template;
    private static DefaultRedisScript<Long> script;
    private static boolean available = false;

    @BeforeAll
    static void init() {
        try {
            RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration("127.0.0.1", 6379);
            factory = new LettuceConnectionFactory(cfg);
            factory.afterPropertiesSet();
            template = new StringRedisTemplate(factory);
            template.afterPropertiesSet();
            String pong = template.execute((org.springframework.data.redis.core.RedisCallback<String>) connection -> connection.ping());
            available = "PONG".equalsIgnoreCase(pong);
        } catch (Exception e) {
            available = false;
        }
        if (!available) {
            return;
        }
        script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("seckill.lua"));
        script.setResultType(Long.class);
    }

    @AfterAll
    static void destroy() {
        if (factory != null) {
            try {
                factory.destroy();
            } catch (Exception ignored) {
            }
        }
    }

    private String stockKey(long voucherId) {
        return "seckill:stock:" + voucherId;
    }

    private String orderKey(long voucherId) {
        return "seckill:order:" + voucherId;
    }

    @Test
    @DisplayName("并发秒杀：库存 5、40 个用户并发，恰好 5 人成功，无超卖，Stream 写入 5 条消息")
    void concurrentSeckill_noOversell() throws Exception {
        Assumptions.assumeTrue(available, "本地 Redis 未启动，跳过");
        long voucherId = 990001L;
        template.delete(stockKey(voucherId));
        template.delete(orderKey(voucherId));
        template.opsForValue().set(stockKey(voucherId), "5");
        Long streamBefore = template.opsForStream().size("stream.orders");
        long before = streamBefore == null ? 0 : streamBefore;

        int users = 40;
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(users);
        AtomicInteger success = new AtomicInteger();
        List<Long> winners = Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < users; i++) {
            final long userId = 800000L + i;
            pool.submit(() -> {
                try {
                    start.await();
                    Long r = template.execute(script, Collections.emptyList(),
                            String.valueOf(voucherId), String.valueOf(userId), String.valueOf(userId * 100));
                    if (r != null && r == 0L) {
                        success.incrementAndGet();
                        winners.add(userId);
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertTrue(done.await(20, TimeUnit.SECONDS));
        pool.shutdownNow();

        assertEquals(5, success.get(), "成功人数必须等于库存，不能超卖");
        assertEquals("0", template.opsForValue().get(stockKey(voucherId)), "Redis 库存应扣减到 0");
        assertEquals(5, template.opsForSet().size(orderKey(voucherId)), "下单用户集合应有 5 人");
        Long streamAfter = template.opsForStream().size("stream.orders");
        assertEquals(before + 5, streamAfter == null ? 0 : streamAfter, "Outbox 消息数应与成功订单数一致，零丢单");

        // 已成功用户再次秒杀 → 返回 2（不能重复下单）
        Long dup = template.execute(script, Collections.emptyList(),
                String.valueOf(voucherId), String.valueOf(winners.get(0)), "1");
        assertEquals(2L, dup);
        // 未成功用户库存已空 → 返回 1（库存不足）
        Long soldOut = template.execute(script, Collections.emptyList(),
                String.valueOf(voucherId), "999999", "2");
        assertEquals(1L, soldOut);

        template.delete(stockKey(voucherId));
        template.delete(orderKey(voucherId));
    }

    @Test
    @DisplayName("秒杀券不存在：返回 -1")
    void seckillVoucherNotExists_returnsMinusOne() {
        Assumptions.assumeTrue(available, "本地 Redis 未启动，跳过");
        long voucherId = 990002L;
        template.delete(stockKey(voucherId));
        Long r = template.execute(script, Collections.emptyList(),
                String.valueOf(voucherId), "800001", "3");
        assertEquals(-1L, r);
    }
}
