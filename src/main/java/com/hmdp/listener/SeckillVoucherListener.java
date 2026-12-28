package com.hmdp.listener;

import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Voucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherService;
import com.hmdp.service.ShopHotRankService;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;

/**
 * RocketMQ 秒杀订单消费者：
 * 1. 幂等落单（校验 + 扣减 DB 库存 + 保存订单），处理失败抛异常由 MQ 重试；
 * 2. 落单成功后发布下单事件（商家热榜统计）；
 * 3. 发送延迟消息，用于超时未支付订单自动关闭。
 */
@Component
@Slf4j
@RequiredArgsConstructor
@RocketMQMessageListener(topic = "seckill-order-topic", consumerGroup = "seckill-order-consumer")
public class SeckillVoucherListener implements RocketMQListener<String> {

    public static final String ORDER_TIMEOUT_TOPIC = "order-timeout-topic";
    private static final int SEND_TIMEOUT_MS = 3000;

    @Resource
    private VoucherOrderServiceImpl voucherOrderService;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Resource
    private IVoucherService voucherService;

    @Resource
    private ShopHotRankService shopHotRankService;

    @Override
    public void onMessage(String msg) {
        VoucherOrder voucherOrder = JSONUtil.toBean(msg, VoucherOrder.class);
        log.info("RocketMQ 秒杀订单消费: {}", voucherOrder);
        // 幂等落库；失败抛出异常，交给 RocketMQ 重试
        boolean created = voucherOrderService.handleSeckillOrder(voucherOrder);
        if (!created) {
            // 重复/无效消息：订单此前已落库或被忽略，不再重复发布热榜事件与延迟关单消息
            log.info("秒杀订单为重复或无效消息，跳过热榜事件与延迟关单消息 orderId={}",
                    voucherOrder == null ? null : voucherOrder.getId());
            return;
        }
        // 发布下单事件（eventId=order:{orderId}，重复消费由消费端去重）
        publishOrderEvent(voucherOrder);
        // 发送 RocketMQ 延迟消息：延迟级别按订单支付超时时间计算，到期后检查订单是否仍未支付
        rocketMQTemplate.syncSend(
                ORDER_TIMEOUT_TOPIC,
                MessageBuilder.withPayload(String.valueOf(voucherOrder.getId())).build(),
                SEND_TIMEOUT_MS,
                voucherOrderService.timeoutDelayLevel()
        );
    }

    private void publishOrderEvent(VoucherOrder order) {
        try {
            if (order == null || order.getVoucherId() == null || order.getId() == null) {
                return;
            }
            Voucher voucher = voucherService.getById(order.getVoucherId());
            if (voucher == null) {
                return;
            }
            shopHotRankService.publishOrderEvent(voucher.getShopId(), order.getUserId(), order.getId());
        } catch (Exception e) {
            // 热榜统计属于旁路能力，异常不影响下单主流程
            log.warn("发布下单热榜事件失败 order={}", order, e);
        }
    }
}
