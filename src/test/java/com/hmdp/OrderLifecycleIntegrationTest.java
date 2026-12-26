package com.hmdp;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mq.SeckillOutboxRelay;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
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

import java.time.LocalDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 订单生命周期集成测试（H2 内存库 + 本地 Redis）：
 * 验证 expire_time 快照、支付/关单条件更新互斥、DB 扫描兜底、关单后库存与 Redis 预占释放。
 */
@SpringBootTest(properties = {
        "spring.autoconfigure.exclude=org.apache.rocketmq.spring.autoconfigure.RocketMQAutoConfiguration"
})
@ActiveProfiles("test")
class OrderLifecycleIntegrationTest {

    @Autowired
    private IVoucherOrderService voucherOrderService;
    @Autowired
    private ISeckillVoucherService seckillVoucherService;
    @Autowired
    private StringRedisTemplate stringRedisTemplate;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    @MockBean
    private RocketMQTemplate rocketMQTemplate;
    @MockBean
    private RedissonClient redissonClient;
    @MockBean
    private SeckillOutboxRelay seckillOutboxRelay;

    @BeforeEach
    void cleanDb() {
        jdbcTemplate.update("DELETE FROM tb_voucher_order");
        jdbcTemplate.update("DELETE FROM tb_seckill_voucher");
        jdbcTemplate.update("DELETE FROM tb_voucher");
    }

    private void createSeckillVoucher(long voucherId, int stock) {
        SeckillVoucher voucher = new SeckillVoucher();
        voucher.setVoucherId(voucherId);
        voucher.setStock(stock);
        voucher.setCreateTime(LocalDateTime.now());
        voucher.setBeginTime(LocalDateTime.now().minusDays(1));
        voucher.setEndTime(LocalDateTime.now().plusDays(1));
        voucher.setUpdateTime(LocalDateTime.now());
        seckillVoucherService.save(voucher);
    }

    private VoucherOrder createOrder(long orderId, long userId, long voucherId, int status, LocalDateTime expireTime) {
        VoucherOrder order = new VoucherOrder();
        order.setId(orderId);
        order.setUserId(userId);
        order.setVoucherId(voucherId);
        order.setStatus(status);
        order.setCreateTime(LocalDateTime.now().minusMinutes(20));
        order.setExpireTime(expireTime);
        order.setUpdateTime(LocalDateTime.now().minusMinutes(20));
        voucherOrderService.save(order);
        return order;
    }

    private int stockOf(long voucherId) {
        return seckillVoucherService.getById(voucherId).getStock();
    }

    private boolean redisAvailable() {
        try {
            String pong = stringRedisTemplate.execute((RedisCallback<String>) c -> c.ping());
            return "PONG".equalsIgnoreCase(pong);
        } catch (Exception e) {
            return false;
        }
    }

    @Test
    @DisplayName("下单落库：写入未支付状态、下单时间与支付截止时间快照（15 分钟），DB 库存扣减 1")
    void handleSeckillOrder_writesExpireTimeSnapshot() {
        createSeckillVoucher(501L, 2);
        VoucherOrder order = new VoucherOrder();
        order.setId(1001L);
        order.setUserId(1L);
        order.setVoucherId(501L);

        voucherOrderService.handleSeckillOrder(order);

        VoucherOrder saved = voucherOrderService.getById(1001L);
        assertNotNull(saved);
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, saved.getStatus());
        assertNotNull(saved.getCreateTime());
        assertNotNull(saved.getExpireTime());
        long diffSeconds = java.time.Duration.between(saved.getCreateTime(), saved.getExpireTime()).getSeconds();
        assertEquals(15 * 60, diffSeconds);
        assertEquals(1, stockOf(501L));
    }

    @Test
    @DisplayName("支付：未过期未支付订单支付成功且只成功一次")
    void payCallback_validOrder_succeedsOnce() {
        createSeckillVoucher(502L, 5);
        createOrder(1002L, 2L, 502L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().plusMinutes(5));

        assertTrue(voucherOrderService.payCallback(1002L));
        VoucherOrder paid = voucherOrderService.getById(1002L);
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_PAID, paid.getStatus());
        assertNotNull(paid.getPayTime());
        // 重复支付回调（幂等）失败
        assertFalse(voucherOrderService.payCallback(1002L));
    }

    @Test
    @DisplayName("支付：已过支付截止时间的订单支付失败，状态保持未支付")
    void payCallback_expiredOrder_fails() {
        createOrder(1003L, 3L, 502L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().minusSeconds(1));

        assertFalse(voucherOrderService.payCallback(1003L));
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, voucherOrderService.getById(1003L).getStatus());
    }

    @Test
    @DisplayName("关单：未到期的订单不会被误关")
    void closeTimeoutOrder_beforeExpiry_doesNotClose() {
        createSeckillVoucher(503L, 3);
        createOrder(1004L, 4L, 503L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().plusMinutes(5));

        assertFalse(voucherOrderService.closeTimeoutOrder(1004L));
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, voucherOrderService.getById(1004L).getStatus());
        assertEquals(3, stockOf(503L));
    }

    @Test
    @DisplayName("关单：到期未支付订单关闭，库存只回补一次（重复关单无效，避免重复关单导致超卖）")
    void closeTimeoutOrder_expired_closesOnceAndRestoresStock() {
        createSeckillVoucher(504L, 3);
        createOrder(1005L, 5L, 504L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().minusSeconds(1));

        assertTrue(voucherOrderService.closeTimeoutOrder(1005L));
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_CANCELED, voucherOrderService.getById(1005L).getStatus());
        assertEquals(4, stockOf(504L));

        assertFalse(voucherOrderService.closeTimeoutOrder(1005L));
        assertEquals(4, stockOf(504L));
    }

    @Test
    @DisplayName("关单：已支付订单即使已过截止时间也不能被关闭")
    void closeTimeoutOrder_paidOrder_doesNotClose() {
        createSeckillVoucher(505L, 3);
        createOrder(1006L, 6L, 505L, VoucherOrderServiceImpl.ORDER_STATUS_PAID, LocalDateTime.now().minusMinutes(1));

        assertFalse(voucherOrderService.closeTimeoutOrder(1006L));
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_PAID, voucherOrderService.getById(1006L).getStatus());
        assertEquals(3, stockOf(505L));
    }

    @Test
    @DisplayName("状态互斥：先关单后支付失败；先支付后关单失败")
    void payAndClose_areMutuallyExclusive() {
        createSeckillVoucher(506L, 2);
        createOrder(1007L, 7L, 506L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().minusSeconds(1));
        assertTrue(voucherOrderService.closeTimeoutOrder(1007L));
        assertFalse(voucherOrderService.payCallback(1007L));
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_CANCELED, voucherOrderService.getById(1007L).getStatus());

        createSeckillVoucher(507L, 2);
        createOrder(1008L, 8L, 507L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().plusMinutes(5));
        assertTrue(voucherOrderService.payCallback(1008L));
        jdbcTemplate.update("UPDATE tb_voucher_order SET expire_time = ? WHERE id = ?",
                LocalDateTime.now().minusSeconds(1), 1008L);
        assertFalse(voucherOrderService.closeTimeoutOrder(1008L));
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_PAID, voucherOrderService.getById(1008L).getStatus());
        assertEquals(2, stockOf(507L));
    }

    @Test
    @DisplayName("并发支付与关单：支付在到期前成功，随后关单线程因条件更新失败，库存不被回补")
    void concurrentPayAndClose_onlyPayWins() throws Exception {
        createSeckillVoucher(508L, 1);
        createOrder(1009L, 9L, 508L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().plusNanos(120_000_000L));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Boolean> payFuture = pool.submit(() -> {
                start.await();
                return voucherOrderService.payCallback(1009L);
            });
            Future<Boolean> closeFuture = pool.submit(() -> {
                start.await();
                Thread.sleep(250);
                return voucherOrderService.closeTimeoutOrder(1009L);
            });
            start.countDown();
            boolean paid = payFuture.get(5, TimeUnit.SECONDS);
            boolean closed = closeFuture.get(5, TimeUnit.SECONDS);
            assertTrue(paid, "到期前支付应成功");
            assertFalse(closed, "订单已支付，关单应失败");
            assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_PAID, voucherOrderService.getById(1009L).getStatus());
            assertEquals(1, stockOf(508L), "关单未生效，库存不应被回补");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("DB 兜底扫描：只关闭已到期未支付订单，不影响未到期或已支付订单")
    void closeExpiredOrders_scanClosesOnlyExpiredUnpaid() {
        createSeckillVoucher(509L, 0);
        createOrder(1010L, 10L, 509L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().minusMinutes(1));
        createOrder(1011L, 11L, 509L, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().plusMinutes(10));
        createOrder(1012L, 12L, 509L, VoucherOrderServiceImpl.ORDER_STATUS_PAID, LocalDateTime.now().minusMinutes(1));

        int closed = ((VoucherOrderServiceImpl) voucherOrderService).closeExpiredOrders();

        assertEquals(1, closed);
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_CANCELED, voucherOrderService.getById(1010L).getStatus());
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, voucherOrderService.getById(1011L).getStatus());
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_PAID, voucherOrderService.getById(1012L).getStatus());
        assertEquals(1, stockOf(509L));
    }

    @Test
    @DisplayName("关单释放 Redis 秒杀预占：库存回补、用户购买标记移除，额度可再次购买")
    void closeTimeoutOrder_releasesRedisQuota() {
        Assumptions.assumeTrue(redisAvailable(), "本地 Redis 未启动，跳过");
        long voucherId = 77901L;
        long userId = 42L;
        String stockKey = "seckill:stock:" + voucherId;
        String orderKey = "seckill:order:" + voucherId;
        stringRedisTemplate.opsForValue().set(stockKey, "0");
        stringRedisTemplate.opsForSet().add(orderKey, String.valueOf(userId));
        try {
            createSeckillVoucher(voucherId, 0);
            createOrder(1013L, userId, voucherId, VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, LocalDateTime.now().minusSeconds(1));

            assertTrue(voucherOrderService.closeTimeoutOrder(1013L));

            assertEquals("1", stringRedisTemplate.opsForValue().get(stockKey));
            assertFalse(Boolean.TRUE.equals(stringRedisTemplate.opsForSet().isMember(orderKey, String.valueOf(userId))));
            assertEquals(1, stockOf(voucherId));
        } finally {
            stringRedisTemplate.delete(stockKey);
            stringRedisTemplate.delete(orderKey);
        }
    }

    @Test
    @DisplayName("延迟级别：15 分钟超时映射到 RocketMQ 20 分钟档位（level 15）")
    void timeoutDelayLevel_mapsToFirstLevelNotShorterThanTimeout() {
        VoucherOrderServiceImpl impl = (VoucherOrderServiceImpl) voucherOrderService;
        assertEquals(15, impl.timeoutDelayLevel());
        assertEquals(15L, impl.getPayTimeoutMinutes());
    }
}
