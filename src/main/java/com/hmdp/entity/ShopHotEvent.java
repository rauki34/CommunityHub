package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 商家热榜行为事件（DB 副本，用于 Redis 快照丢失后的榜单重建）。
 * eventId 唯一，保证消费幂等。
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("tb_shop_hot_event")
public class ShopHotEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    /** 事件唯一标识：view:{uuid} / order:{orderId} / pay:{orderId} */
    private String eventId;

    /** 商铺 id */
    private Long shopId;

    /** 用户 id，匿名浏览时为空；UV 按 userId 去重 */
    private Long userId;

    /** 事件类型：VIEW / ORDER / PAY */
    private String eventType;

    /** 事件发生时间（epoch 毫秒） */
    private Long eventTime;

    private LocalDateTime createTime;
}
