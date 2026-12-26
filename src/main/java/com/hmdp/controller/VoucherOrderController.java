package com.hmdp.controller;


import com.hmdp.annotation.RateLimiter;
import com.hmdp.dto.Result;
import com.hmdp.entity.Voucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.IVoucherService;
import com.hmdp.service.ShopHotRankService;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.annotation.Resource;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@RestController
@RequestMapping("/voucher-order")
public class VoucherOrderController {
    @Resource
    private IVoucherOrderService voucherOrderService;

    @Resource
    private IVoucherService voucherService;

    @Resource
    private ShopHotRankService shopHotRankService;

    @RateLimiter(key = "seckill", windowSeconds = 1, count = 5, dimension = "user")
    @PostMapping("seckill/{id}")
    public Result seckillVoucher(@PathVariable("id") Long voucherId) {
        return voucherOrderService.seckillVoucher(voucherId);
    }

    @PostMapping("pay/callback/{orderId}")
    public Result payCallback(@PathVariable("orderId") Long orderId) {
        boolean success = voucherOrderService.payCallback(orderId);
        if (success) {
            // 支付成功后发布支付事件，异步累计商家热榜
            VoucherOrder order = voucherOrderService.getById(orderId);
            if (order != null) {
                Voucher voucher = voucherService.getById(order.getVoucherId());
                if (voucher != null) {
                    shopHotRankService.publishPayEvent(voucher.getShopId(), order.getUserId(), orderId);
                }
            }
            return Result.ok();
        }
        return Result.fail("支付回调处理失败或订单状态已变更");
    }
}
