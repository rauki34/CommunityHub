package com.hmdp.dto;

import lombok.Data;

import java.io.Serializable;

/**
 * 商家热榜条目
 */
@Data
public class ShopHotRankItem implements Serializable {

    private static final long serialVersionUID = 1L;

    private Long shopId;

    private String shopName;

    /** 窗口内浏览量（按 eventId 去重） */
    private long pv;

    /** 窗口内登录用户数（按 userId 去重） */
    private long uv;

    /** 窗口内下单数 */
    private long orderCount;

    /** 窗口内支付数 */
    private long payCount;

    /** 加权热度分 */
    private double hotScore;

    /** 排名，从 1 开始 */
    private int rank;

    /** 统计窗口起始时间（epoch 毫秒） */
    private long windowStart;

    /** 统计窗口结束时间（epoch 毫秒） */
    private long windowEnd;
}
