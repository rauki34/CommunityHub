package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface IVoucherOrderService extends IService<VoucherOrder> {

    /**
     * 秒杀下单入口：Lua 原子预占库存与购买资格，并把订单写入 Redis Stream（Outbox）。
     */
    Result seckillVoucher(Long voucherId);

    /**
     * 消费 RocketMQ 秒杀订单消息：幂等落库（扣减 DB 库存 + 保存订单）。
     * 重复投递或用户已有有效订单时释放 Redis 预占并忽略；DB 库存校验失败时回滚 Redis 预占。
     *
     * @return true 表示本次新落库；false 表示重复/无效消息被忽略
     */
    boolean handleSeckillOrder(VoucherOrder voucherOrder);

    boolean payCallback(Long orderId);

    boolean closeTimeoutOrder(Long orderId);
}
