package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * <p>
 *  秒杀订单服务实现
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    public static final int ORDER_STATUS_UNPAID = 1;
    public static final int ORDER_STATUS_PAID = 2;
    public static final int ORDER_STATUS_USED = 3;
    public static final int ORDER_STATUS_CANCELED = 4;
    /** 占用一人一单名额 */
    public static final int ACTIVE_FLAG_OCCUPIED = 1;
    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    public static final String SECKILL_ORDER_KEY = "seckill:order:";

    /** RocketMQ 延迟级别对应的延迟秒数（下标即 delayLevel） */
    private static final long[] DELAY_LEVEL_SECONDS = {
            0, 1, 5, 10, 30, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 1200, 1800, 3600, 7200
    };

    /** 订单支付超时时间（分钟），下单时写入订单快照 expire_time */
    @Value("${hmdp.order.pay-timeout-minutes:15}")
    private long payTimeoutMinutes = 15L;

    /** DB 兜底扫描每次最多处理的订单数 */
    @Value("${hmdp.order.scan-batch-size:200}")
    private int scanBatchSize = 200;

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /**
     * 秒杀预占脚本：原子校验库存/一人一单、扣减库存、记录用户，并把订单写入 Stream Outbox
     */
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    /**
     * 秒杀预占回滚脚本：DB 落库失败时释放 Redis 预占
     */
    private static final DefaultRedisScript<Long> ROLLBACK_SCRIPT;

    /**
     * 关单释放秒杀配额脚本：库存 key 存在时回补 Redis 库存并移除用户购买标记
     */
    private static final DefaultRedisScript<Long> RELEASE_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        ROLLBACK_SCRIPT = new DefaultRedisScript<>();
        ROLLBACK_SCRIPT.setLocation(new ClassPathResource("seckill_rollback.lua"));
        ROLLBACK_SCRIPT.setResultType(Long.class);

        RELEASE_SCRIPT = new DefaultRedisScript<>();
        RELEASE_SCRIPT.setLocation(new ClassPathResource("seckill_release.lua"));
        RELEASE_SCRIPT.setResultType(Long.class);
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        if (voucherId == null) {
            return Result.fail("秒杀券不存在");
        }
        if (UserHolder.getUser() == null) {
            return Result.fail("请先登录");
        }
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        // 1.执行 Lua 脚本：原子预占库存与资格，并写入 Redis Stream Outbox
        // 不再在请求线程直接发 MQ：即使发送失败或应用宕机，消息仍在 Stream 中由中继重试投递
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        int r = result == null ? -1 : result.intValue();
        if (r != 0) {
            if (r == 1) {
                return Result.fail("库存不足");
            }
            if (r == 2) {
                return Result.fail("不能重复下单");
            }
            return Result.fail("秒杀券不存在");
        }
        // 2.预占成功，直接返回订单号，实际落库由中继 + MQ 消费者异步完成
        return Result.ok(orderId);
    }

    /**
     * 消费秒杀订单消息并落库。
     * 幂等保障：
     * 1. 订单号已存在 → 重复投递，直接忽略；
     * 2. 同一用户已有该券的活跃订单（未支付/已支付/已核销且 active_flag=1）→ 释放本次 Redis 预占后忽略；
     * 3. 数据库 (user_id, voucher_id, active_flag) 唯一索引 + 事务兜底，异常回滚后由 MQ 重试，重试时命中 1 或 2。
     *
     * @return true 表示本次新落库；false 表示重复/无效消息被忽略
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean handleSeckillOrder(VoucherOrder voucherOrder) {
        if (voucherOrder == null || voucherOrder.getId() == null
                || voucherOrder.getUserId() == null || voucherOrder.getVoucherId() == null) {
            log.error("秒杀订单消息缺少必要字段，忽略: {}", voucherOrder);
            return false;
        }
        // 1.幂等：订单号已落库（重复投递）
        if (getById(voucherOrder.getId()) != null) {
            log.info("秒杀订单已存在，忽略重复消息 orderId={}", voucherOrder.getId());
            return false;
        }
        // 2.一人一单：只统计有效订单；已取消订单 active_flag=NULL 不占名额，允许超时关单后再次购买
        int count = query().eq("user_id", voucherOrder.getUserId())
                .eq("voucher_id", voucherOrder.getVoucherId())
                .in("status", ORDER_STATUS_UNPAID, ORDER_STATUS_PAID, ORDER_STATUS_USED)
                .eq("active_flag", ACTIVE_FLAG_OCCUPIED)
                .count();
        if (count > 0) {
            log.warn("用户已有该秒杀券的有效订单，释放本次预占并忽略消息 userId={} voucherId={}",
                    voucherOrder.getUserId(), voucherOrder.getVoucherId());
            // 避免 Lua 已扣减的 Redis 库存与购买标记被白扣
            rollbackReservation(voucherOrder.getVoucherId(), voucherOrder.getUserId());
            return false;
        }
        // 3.扣减数据库库存（CAS：stock > 0 才扣减，防止超卖）
        boolean stockUpdated = seckillVoucherService.deductStock(voucherOrder.getVoucherId());
        if (!stockUpdated) {
            // Redis 预占成功但 DB 库存不足（数据不一致）：回滚 Redis 预占，释放库存与购买资格
            log.error("数据库库存不足，回滚 Redis 预占 voucherId={} userId={}",
                    voucherOrder.getVoucherId(), voucherOrder.getUserId());
            rollbackReservation(voucherOrder.getVoucherId(), voucherOrder.getUserId());
            return false;
        }
        // 4.保存订单（状态：未支付，并落支付截止时间快照）
        LocalDateTime now = LocalDateTime.now();
        voucherOrder.setStatus(ORDER_STATUS_UNPAID);
        voucherOrder.setActiveFlag(ACTIVE_FLAG_OCCUPIED);
        voucherOrder.setCreateTime(now);
        voucherOrder.setExpireTime(now.plusMinutes(payTimeoutMinutes));
        voucherOrder.setUpdateTime(now);
        if (!save(voucherOrder)) {
            // 保存失败抛异常回滚事务（含 DB 库存扣减），交给 MQ 重试
            throw new IllegalStateException("秒杀订单保存失败 orderId=" + voucherOrder.getId());
        }
        return true;
    }

    /**
     * 根据支付超时时间计算 RocketMQ 延迟级别：取第一个不短于超时时间的延迟档位。
     */
    public int timeoutDelayLevel() {
        long targetSeconds = Math.max(1L, payTimeoutMinutes * 60L);
        for (int level = 1; level < DELAY_LEVEL_SECONDS.length; level++) {
            if (DELAY_LEVEL_SECONDS[level] >= targetSeconds) {
                return level;
            }
        }
        return DELAY_LEVEL_SECONDS.length - 1;
    }

    public long getPayTimeoutMinutes() {
        return payTimeoutMinutes;
    }

    /**
     * 释放 Redis 预占（仅当用户确实在已下单集合中时才回补库存，保证幂等）。
     */
    public void rollbackReservation(Long voucherId, Long userId) {
        stringRedisTemplate.execute(
                ROLLBACK_SCRIPT,
                Arrays.asList(SECKILL_STOCK_KEY + voucherId, SECKILL_ORDER_KEY + voucherId),
                String.valueOf(userId)
        );
    }

    /**
     * 支付回调：条件更新（状态为未支付 且 未过支付截止时间）保证
     * 与超时关单并发时只有一方成功；已关单/已过期/已支付都会失败。
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean payCallback(Long orderId) {
        if (orderId == null) {
            return false;
        }
        LocalDateTime now = LocalDateTime.now();
        return update()
                .eq("id", orderId)
                .eq("status", ORDER_STATUS_UNPAID)
                .gt("expire_time", now)
                .set("status", ORDER_STATUS_PAID)
                .set("pay_time", now)
                .set("update_time", now)
                .update();
    }

    /**
     * 超时关单：条件更新（状态为未支付 且 已到支付截止时间）保证不重复关单、不误关已支付订单；
     * 关单成功后回补数据库库存，并释放 Redis 中的秒杀预占（库存 + 用户购买标记），让释放的额度可被重新购买。
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean closeTimeoutOrder(Long orderId) {
        if (orderId == null) {
            return false;
        }
        VoucherOrder order = getById(orderId);
        if (order == null || order.getStatus() == null || order.getStatus() != ORDER_STATUS_UNPAID) {
            return false;
        }
        LocalDateTime now = LocalDateTime.now();
        boolean updated = update()
                .eq("id", orderId)
                .eq("status", ORDER_STATUS_UNPAID)
                .le("expire_time", now)
                .set("status", ORDER_STATUS_CANCELED)
                // 释放一人一单名额（唯一索引允许多个 active_flag=NULL），允许用户再次购买
                .set("active_flag", null)
                .set("update_time", now)
                .update();
        if (updated) {
            seckillVoucherService.restoreStock(order.getVoucherId());
            releaseSeckillQuota(order.getVoucherId(), order.getUserId());
        }
        return updated;
    }

    /**
     * DB 兜底扫描：定时关闭已过期但仍为未支付的订单（防止 MQ 延迟消息丢失导致订单一直挂起）。
     */
    @Scheduled(fixedDelayString = "${hmdp.order.scan-interval-ms:60000}")
    public void scanExpiredOrders() {
        try {
            int closed = closeExpiredOrders();
            if (closed > 0) {
                log.info("DB 兜底关单完成，本轮关闭 {} 笔超时订单", closed);
            }
        } catch (Exception e) {
            log.error("DB 兜底扫描超时订单异常", e);
        }
    }

    /**
     * 扫描并关闭一批超时未支付订单（供定时任务与测试调用）。
     * @return 实际关闭的订单数
     */
    @Transactional(rollbackFor = Exception.class)
    public int closeExpiredOrders() {
        LocalDateTime now = LocalDateTime.now();
        List<VoucherOrder> expired = query()
                .eq("status", ORDER_STATUS_UNPAID)
                .le("expire_time", now)
                .orderByAsc("expire_time")
                .last("limit " + scanBatchSize)
                .list();
        int closed = 0;
        for (VoucherOrder order : expired) {
            if (closeTimeoutOrder(order.getId())) {
                closed++;
            }
        }
        return closed;
    }

    /**
     * 关单后释放 Redis 秒杀预占：库存 +1 并移除用户购买标记（仅库存 key 存在时执行）。
     */
    public void releaseSeckillQuota(Long voucherId, Long userId) {
        if (voucherId == null || userId == null) {
            return;
        }
        try {
            stringRedisTemplate.execute(
                    RELEASE_SCRIPT,
                    Arrays.asList(SECKILL_STOCK_KEY + voucherId, SECKILL_ORDER_KEY + voucherId),
                    String.valueOf(userId)
            );
        } catch (Exception e) {
            // Redis 异常不影响关单结果；DB 兜底扫描不会重复关单，库存以 DB 为准
            log.error("释放 Redis 秒杀预占失败 voucherId={} userId={}", voucherId, userId, e);
        }
    }
}
