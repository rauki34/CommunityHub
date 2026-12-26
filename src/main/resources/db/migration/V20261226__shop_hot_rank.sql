-- 商家热榜事件表：事件唯一标识保证消费幂等，DB 事件副本用于 Redis 快照丢失后的榜单重建
CREATE TABLE IF NOT EXISTS `tb_shop_hot_event` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT COMMENT '主键',
  `event_id` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL COMMENT '事件唯一标识（view:uuid / order:orderId / pay:orderId）',
  `shop_id` bigint(20) UNSIGNED NOT NULL COMMENT '商铺id',
  `user_id` bigint(20) UNSIGNED NULL DEFAULT NULL COMMENT '用户id，匿名浏览为空',
  `event_type` varchar(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL COMMENT '事件类型：VIEW/ORDER/PAY',
  `event_time` bigint(20) NOT NULL COMMENT '事件发生时间（epoch 毫秒）',
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '入库时间',
  PRIMARY KEY (`id`) USING BTREE,
  UNIQUE KEY `uk_event_id` (`event_id`) USING BTREE COMMENT '消费幂等',
  KEY `idx_event_time` (`event_time`) USING BTREE COMMENT '窗口重建',
  KEY `idx_shop_time` (`shop_id`, `event_time`) USING BTREE
) ENGINE = InnoDB CHARACTER SET = utf8mb4 COLLATE = utf8mb4_general_ci COMMENT = '商家热榜行为事件（Redis 快照丢失后用于重建）' ROW_FORMAT = Compact;
