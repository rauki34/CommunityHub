-- 允许超时取消后同用户再次购买：一人一单唯一约束只作用于活跃订单
-- 活跃订单 active_flag = 1；已取消订单 active_flag = NULL（MySQL / H2 唯一索引允许多个 NULL）
ALTER TABLE `tb_voucher_order`
    ADD COLUMN `active_flag` tinyint NULL DEFAULT 1 COMMENT '占用一人一单名额：1=占用；NULL=已取消释放（可再次购买）' AFTER `expire_time`;

-- 历史数据回填：已取消订单释放名额，其余状态（未支付/已支付/已核销等）继续占用
UPDATE `tb_voucher_order`
SET `active_flag` = CASE WHEN `status` = 4 THEN NULL ELSE 1 END;

ALTER TABLE `tb_voucher_order`
    DROP INDEX `uk_user_voucher`;

ALTER TABLE `tb_voucher_order`
    ADD UNIQUE KEY `uk_active_user_voucher` (`user_id`, `voucher_id`, `active_flag`) USING BTREE COMMENT '活跃订单一人一单（active_flag 为 NULL 的已取消订单不参与唯一约束）';
