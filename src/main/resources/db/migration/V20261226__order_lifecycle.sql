-- 订单生命周期闭环：支付截止时间快照 + 一人一单唯一约束 + 超时关单扫描索引
-- 适用于已存在的数据库（新库直接使用 hmdp.sql）
ALTER TABLE `tb_voucher_order`
    ADD COLUMN `expire_time` datetime NULL DEFAULT NULL COMMENT '支付截止时间（下单时写入的订单快照）' AFTER `create_time`;

ALTER TABLE `tb_voucher_order`
    ADD UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`) USING BTREE COMMENT '一人一单';

ALTER TABLE `tb_voucher_order`
    ADD KEY `idx_status_expire` (`status`, `expire_time`) USING BTREE COMMENT '超时关单扫描';

-- 历史订单回填支付截止时间（默认 15 分钟，可按实际配置调整）
UPDATE `tb_voucher_order`
SET `expire_time` = DATE_ADD(`create_time`, INTERVAL 15 MINUTE)
WHERE `expire_time` IS NULL;
