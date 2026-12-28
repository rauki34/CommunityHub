package com.hmdp;

import com.hmdp.dto.ShopHotRankItem;
import com.hmdp.entity.ShopHotEvent;
import com.hmdp.mq.SeckillOutboxRelay;
import com.hmdp.service.ShopHotRankService;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 商家热榜集成测试（H2 内存库 + 本地 Redis）：
 * 验证滑动窗口聚合 PV/UV/下单/支付、加权排名、eventId 去重、UV 去重、窗口外剔除、Redis 快照与 DB 兜底重建。
 */
@SpringBootTest(properties = {
        "spring.autoconfigure.exclude=org.apache.rocketmq.spring.autoconfigure.RocketMQAutoConfiguration"
})
@ActiveProfiles("test")
class ShopHotRankIntegrationTest {

    @Autowired
    private ShopHotRankService hotRankService;
    @Autowired
    private JdbcTemplate jdbcTemplate;
    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @MockBean
    private RocketMQTemplate rocketMQTemplate;
    @MockBean
    private RedissonClient redissonClient;
    @MockBean
    private SeckillOutboxRelay seckillOutboxRelay;

    @BeforeEach
    void clean() {
        // 本类所有用例都依赖真实 Redis：未启动时跳过而不是报 Error，保持无 Redis 环境 mvn test 可通过
        Assumptions.assumeTrue(redisAvailable(), "本地 Redis 未启动，跳过");
        jdbcTemplate.update("DELETE FROM tb_shop_hot_event");
        jdbcTemplate.update("DELETE FROM tb_shop");
        Set<String> keys = stringRedisTemplate.keys("hot:*");
        if (keys != null && !keys.isEmpty()) {
            stringRedisTemplate.delete(keys);
        }
    }

    private boolean redisAvailable() {
        try {
            String pong = stringRedisTemplate.execute((RedisCallback<String>) connection -> connection.ping());
            return "PONG".equalsIgnoreCase(pong);
        } catch (Exception e) {
            return false;
        }
    }

    private void createShop(long shopId, String name) {
        jdbcTemplate.update("INSERT INTO tb_shop(id, name, type_id, images, address, x, y, sold, comments, score) "
                + "VALUES (?, ?, 1, '', '', 0, 0, 0, 0, 0)", shopId, name);
    }

    private boolean consume(String eventId, long shopId, Long userId, String type, long eventTime) {
        ShopHotEvent event = new ShopHotEvent();
        event.setEventId(eventId);
        event.setShopId(shopId);
        event.setUserId(userId);
        event.setEventType(type);
        event.setEventTime(eventTime);
        return hotRankService.consumeEvent(event);
    }

    private ShopHotRankItem find(List<ShopHotRankItem> items, long shopId) {
        for (ShopHotRankItem item : items) {
            if (item.getShopId().equals(shopId)) {
                return item;
            }
        }
        return null;
    }

    @Test
    @DisplayName("eventId 去重：同一事件重复消费只统计一次，DB 只留一条")
    void consume_duplicateEventId_countedOnce() {
        long now = System.currentTimeMillis();

        assertTrue(consume("view:dup", 1L, 100L, ShopHotRankService.TYPE_VIEW, now));
        assertFalse(consume("view:dup", 1L, 100L, ShopHotRankService.TYPE_VIEW, now));

        Integer rows = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM tb_shop_hot_event WHERE event_id = 'view:dup'", Integer.class);
        assertEquals(1, rows);
        long bucketId = now / 60000L;
        Double pvScore = stringRedisTemplate.opsForZSet().score(ShopHotRankService.PV_KEY_PREFIX + bucketId, "1");
        assertEquals(1.0D, pvScore);
    }

    @Test
    @DisplayName("PV/UV 分维去重：同一用户多次浏览 PV 累加、UV 只算 1 人")
    void consume_pvCountsAll_uvDeduplicatesByUser() {
        long now = System.currentTimeMillis();
        createShop(1L, "测试餐厅");
        // 同一用户 3 次浏览 + 另一用户 1 次浏览
        assertTrue(consume("v1", 1L, 100L, ShopHotRankService.TYPE_VIEW, now));
        assertTrue(consume("v2", 1L, 100L, ShopHotRankService.TYPE_VIEW, now));
        assertTrue(consume("v3", 1L, 100L, ShopHotRankService.TYPE_VIEW, now));
        assertTrue(consume("v4", 1L, 101L, ShopHotRankService.TYPE_VIEW, now));

        hotRankService.refreshSnapshot();
        List<ShopHotRankItem> rank = hotRankService.queryRank(10);
        assertEquals(1, rank.size());
        ShopHotRankItem item = rank.get(0);
        assertEquals(1L, item.getShopId());
        assertEquals(4L, item.getPv());
        assertEquals(2L, item.getUv());
        // 1*4 + 3*2 = 10
        assertEquals(10.0D, item.getHotScore(), 0.001D);
        assertEquals("测试餐厅", item.getShopName());
        assertEquals(1, item.getRank());
    }

    @Test
    @DisplayName("可解释加权排名：支付 > 下单 > UV > PV，按热度降序输出")
    void weightedRanking_ordersShopsByHotScore() {
        long now = System.currentTimeMillis();
        createShop(1L, "浏览热门店");
        createShop(2L, "成交热门店");
        createShop(3L, "普通店");
        // 店铺 1：5 个不同用户浏览 -> pv5 uv5 -> 5 + 15 = 20
        for (int i = 0; i < 5; i++) {
            consume("s1-v" + i, 1L, 200L + i, ShopHotRankService.TYPE_VIEW, now);
        }
        // 店铺 2：1 次浏览 + 1 次下单 + 1 次支付（同一用户）-> pv1 uv1 order1 pay1 -> 1+3+10+50 = 64
        consume("s2-v", 2L, 300L, ShopHotRankService.TYPE_VIEW, now);
        consume("order:9001", 2L, 300L, ShopHotRankService.TYPE_ORDER, now);
        consume("pay:9001", 2L, 300L, ShopHotRankService.TYPE_PAY, now);
        // 店铺 3：同一用户 3 次浏览 -> pv3 uv1 -> 3 + 3 = 6
        consume("s3-v1", 3L, 400L, ShopHotRankService.TYPE_VIEW, now);
        consume("s3-v2", 3L, 400L, ShopHotRankService.TYPE_VIEW, now);
        consume("s3-v3", 3L, 400L, ShopHotRankService.TYPE_VIEW, now);

        hotRankService.refreshSnapshot();
        List<ShopHotRankItem> rank = hotRankService.queryRank(10);

        assertEquals(3, rank.size());
        assertEquals(2L, rank.get(0).getShopId());
        assertEquals(1, rank.get(0).getRank());
        assertEquals(64.0D, rank.get(0).getHotScore(), 0.001D);
        assertEquals(1L, rank.get(0).getPv());
        assertEquals(1L, rank.get(0).getUv());
        assertEquals(1L, rank.get(0).getOrderCount());
        assertEquals(1L, rank.get(0).getPayCount());
        assertEquals("成交热门店", rank.get(0).getShopName());

        assertEquals(1L, rank.get(1).getShopId());
        assertEquals(2, rank.get(1).getRank());
        assertEquals(20.0D, rank.get(1).getHotScore(), 0.001D);

        assertEquals(3L, rank.get(2).getShopId());
        assertEquals(3, rank.get(2).getRank());
        assertEquals(6.0D, rank.get(2).getHotScore(), 0.001D);

        // limit 生效
        assertEquals(2, hotRankService.queryRank(2).size());
    }

    @Test
    @DisplayName("滑动窗口：窗口外的历史事件不计入当前榜单，避免老店长期霸榜")
    void slidingWindow_excludesExpiredEvents() {
        long now = System.currentTimeMillis();
        createShop(4L, "昨日爆款");
        createShop(5L, "今日新店");
        long expired = now - 300_000L - 60_000L; // 超出 5 分钟窗口

        consume("old-v1", 4L, 1L, ShopHotRankService.TYPE_VIEW, expired);
        consume("old-pay", 4L, 1L, ShopHotRankService.TYPE_PAY, expired);
        consume("new-v1", 5L, 2L, ShopHotRankService.TYPE_VIEW, now);

        hotRankService.refreshSnapshot();
        List<ShopHotRankItem> rank = hotRankService.queryRank(10);

        assertNull(find(rank, 4L), "窗口外的历史事件不应出现在榜单中");
        assertNotNull(find(rank, 5L));
        assertEquals(5L, rank.get(0).getShopId());
    }

    @Test
    @DisplayName("Redis 快照丢失兜底：删除 Redis 全部热榜数据后，从 DB 事件表重建出相同榜单")
    void queryRank_redisLost_rebuildsFromDbEvents() {
        long now = System.currentTimeMillis();
        createShop(1L, "甲店");
        createShop(2L, "乙店");
        // 21 次浏览、2 用户：pv21 uv2 -> 21+6 = 27
        for (int i = 0; i < 20; i++) {
            consume("a-v" + i, 1L, 10L, ShopHotRankService.TYPE_VIEW, now);
        }
        consume("a-v20", 1L, 11L, ShopHotRankService.TYPE_VIEW, now);
        // 1 支付 -> pv0 uv0 pay1 -> 50
        consume("pay:7001", 2L, 20L, ShopHotRankService.TYPE_PAY, now);

        hotRankService.refreshSnapshot();
        List<ShopHotRankItem> before = hotRankService.queryRank(10);
        assertEquals(2L, before.get(0).getShopId());
        assertEquals(50.0D, before.get(0).getHotScore(), 0.001D);
        assertEquals(1L, before.get(1).getShopId());
        assertEquals(21L, before.get(1).getPv());
        assertEquals(2L, before.get(1).getUv());
        assertEquals(27.0D, before.get(1).getHotScore(), 0.001D);

        // 模拟 Redis 数据全部丢失（窗口桶 + 快照）
        Set<String> keys = stringRedisTemplate.keys("hot:*");
        assertNotNull(keys);
        assertFalse(keys.isEmpty());
        stringRedisTemplate.delete(keys);

        // 查询时发现快照缺失 -> 回源 DB 事件表重建
        List<ShopHotRankItem> after = hotRankService.queryRank(10);

        assertEquals(2, after.size());
        assertEquals(2L, after.get(0).getShopId());
        assertEquals(50.0D, after.get(0).getHotScore(), 0.001D);
        assertEquals(1L, after.get(0).getPayCount());
        assertEquals(1L, after.get(1).getShopId());
        assertEquals(21L, after.get(1).getPv());
        assertEquals(2L, after.get(1).getUv());
        assertEquals(27.0D, after.get(1).getHotScore(), 0.001D);
        assertEquals("乙店", after.get(0).getShopName());
        assertEquals("甲店", after.get(1).getShopName());
        // 重建后的快照已写回 Redis
        assertTrue(Boolean.TRUE.equals(stringRedisTemplate.hasKey(ShopHotRankService.SNAPSHOT_TIME_KEY)));
    }
}
