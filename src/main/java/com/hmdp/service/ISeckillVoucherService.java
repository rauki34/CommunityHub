package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 * 秒杀优惠券表，与优惠券是一对一关系 服务类
 * </p>
 *
 * @author 虎哥
 * @since 2022-01-04
 */
public interface ISeckillVoucherService extends IService<SeckillVoucher> {

    /**
     * 扣减数据库库存（CAS：仅 stock > 0 时扣减），防止超卖。
     * @return true 扣减成功；false 库存不足
     */
    boolean deductStock(Long voucherId);

    /**
     * 回补数据库库存（关单 / 退款时调用）。
     * @return true 回补成功
     */
    boolean restoreStock(Long voucherId);
}
