package com.hmdp.listener;

import cn.hutool.json.JSONUtil;
import com.hmdp.entity.ShopHotEvent;
import com.hmdp.service.ShopHotRankService;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;

/**
 * 商家热榜事件消费者：MQ 异步消费，按 eventId 去重后更新滑动窗口统计。
 * 处理异常时抛出，由 RocketMQ 重试。
 */
@Slf4j
@Component
@RocketMQMessageListener(topic = ShopHotRankService.EVENT_TOPIC, consumerGroup = "shop-hot-event-consumer")
public class ShopHotEventListener implements RocketMQListener<String> {

    @Resource
    private ShopHotRankService shopHotRankService;

    @Override
    public void onMessage(String msg) {
        ShopHotEvent event = JSONUtil.toBean(msg, ShopHotEvent.class);
        boolean accepted = shopHotRankService.consumeEvent(event);
        log.debug("热榜事件消费完成 eventId={} accepted={}", event == null ? null : event.getEventId(), accepted);
    }
}
