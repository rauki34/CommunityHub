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
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;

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
    public static final int ORDER_STATUS_CANCELED = 4;
    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    public static final String SECKILL_ORDER_KEY = "seckill:order:";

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

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        ROLLBACK_SCRIPT = new DefaultRedisScript<>();
        ROLLBACK_SCRIPT.setLocation(new ClassPathResource("seckill_rollback.lua"));
        ROLLBACK_SCRIPT.setResultType(Long.class);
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
     * 2. 同一用户已购买该券 → 忽略；
     * 3. 数据库 (user_id, voucher_id) 唯一索引 + 事务兜底，异常回滚后由 MQ 重试，重试时命中 1 或 2。
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public void handleSeckillOrder(VoucherOrder voucherOrder) {
        if (voucherOrder == null || voucherOrder.getId() == null
                || voucherOrder.getUserId() == null || voucherOrder.getVoucherId() == null) {
            log.error("秒杀订单消息缺少必要字段，忽略: {}", voucherOrder);
            return;
        }
        // 1.幂等：订单号已落库（重复投递）
        if (getById(voucherOrder.getId()) != null) {
            log.info("秒杀订单已存在，忽略重复消息 orderId={}", voucherOrder.getId());
            return;
        }
        // 2.一人一单：数据库兜底校验
        int count = query().eq("user_id", voucherOrder.getUserId())
                .eq("voucher_id", voucherOrder.getVoucherId()).count();
        if (count > 0) {
            log.warn("用户已购买过该秒杀券，忽略重复消息 userId={} voucherId={}",
                    voucherOrder.getUserId(), voucherOrder.getVoucherId());
            return;
        }
        // 3.扣减数据库库存（CAS：stock > 0 才扣减，防止超卖）
        boolean stockUpdated = seckillVoucherService.deductStock(voucherOrder.getVoucherId());
        if (!stockUpdated) {
            // Redis 预占成功但 DB 库存不足（数据不一致）：回滚 Redis 预占，释放库存与购买资格
            log.error("数据库库存不足，回滚 Redis 预占 voucherId={} userId={}",
                    voucherOrder.getVoucherId(), voucherOrder.getUserId());
            rollbackReservation(voucherOrder.getVoucherId(), voucherOrder.getUserId());
            return;
        }
        // 4.保存订单（状态：未支付）
        LocalDateTime now = LocalDateTime.now();
        voucherOrder.setStatus(ORDER_STATUS_UNPAID);
        voucherOrder.setCreateTime(now);
        voucherOrder.setUpdateTime(now);
        save(voucherOrder);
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
     * 支付回调：使用乐观锁确保只有“未支付”订单能流转为“已支付”。
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean payCallback(Long orderId) {
        if (orderId == null) {
            return false;
        }
        return update()
                .eq("id", orderId)
                .eq("status", ORDER_STATUS_UNPAID)
                .set("status", ORDER_STATUS_PAID)
                .set("pay_time", LocalDateTime.now())
                .update();
    }

    /**
     * 超时关单：使用乐观锁确保只有“未支付”订单能流转为“已取消”，
     * 关单成功后再释放被占用的库存。
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean closeTimeoutOrder(Long orderId) {
        if (orderId == null) {
            return false;
        }
        VoucherOrder order = getById(orderId);
        if (order == null || order.getStatus() == null || order.getStatus() != ORDER_STATUS_UNPAID) {
            return false;
        }
        boolean updated = update()
                .eq("id", orderId)
                .eq("status", ORDER_STATUS_UNPAID)
                .set("status", ORDER_STATUS_CANCELED)
                .update();
        if (updated) {
            seckillVoucherService.restoreStock(order.getVoucherId());
        }
        return updated;
    }
}
