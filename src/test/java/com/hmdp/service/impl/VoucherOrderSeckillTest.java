package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class VoucherOrderSeckillTest {

    @Mock
    private VoucherOrderMapper voucherOrderMapper;
    @Mock
    private ISeckillVoucherService seckillVoucherService;
    @Mock
    private RedisIdWorker redisIdWorker;
    @Mock
    private StringRedisTemplate stringRedisTemplate;

    private VoucherOrderServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new VoucherOrderServiceImpl();
        ReflectionTestUtils.setField(service, "baseMapper", voucherOrderMapper);
        ReflectionTestUtils.setField(service, "seckillVoucherService", seckillVoucherService);
        ReflectionTestUtils.setField(service, "redisIdWorker", redisIdWorker);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", stringRedisTemplate);
        UserDTO user = new UserDTO();
        user.setId(7L);
        UserHolder.saveUser(user);
    }

    @AfterEach
    void tearDown() {
        UserHolder.removeUser();
    }

    private void stubLuaResult(Long result) {
        when(stringRedisTemplate.execute(any(RedisScript.class), anyList(),
                anyString(), anyString(), anyString())).thenReturn(result);
    }

    @Test
    @DisplayName("秒杀成功：Lua 原子预占后返回订单号，不再在请求线程直发 MQ")
    void seckill_success_returnsOrderId() {
        when(redisIdWorker.nextId("order")).thenReturn(1001L);
        stubLuaResult(0L);

        Result result = service.seckillVoucher(10L);

        assertTrue(result.getSuccess());
        assertEquals(1001L, result.getData());
        verify(stringRedisTemplate).execute(any(RedisScript.class), eq(Collections.emptyList()),
                eq("10"), eq("7"), eq("1001"));
        // 不再直接发送 RocketMQ（方法已不依赖 RocketMQTemplate，消息由 Outbox 中继投递）
    }

    @Test
    @DisplayName("秒杀失败：库存不足返回 1 对应提示")
    void seckill_stockNotEnough() {
        when(redisIdWorker.nextId("order")).thenReturn(1002L);
        stubLuaResult(1L);

        Result result = service.seckillVoucher(10L);

        assertFalse(result.getSuccess());
        assertEquals("库存不足", result.getErrorMsg());
    }

    @Test
    @DisplayName("秒杀失败：重复下单返回 2 对应提示")
    void seckill_duplicateOrder() {
        when(redisIdWorker.nextId("order")).thenReturn(1003L);
        stubLuaResult(2L);

        Result result = service.seckillVoucher(10L);

        assertFalse(result.getSuccess());
        assertEquals("不能重复下单", result.getErrorMsg());
    }

    @Test
    @DisplayName("秒杀失败：券不存在（脚本返回 -1 或 null）给出明确提示而非误报重复下单")
    void seckill_voucherNotFound() {
        when(redisIdWorker.nextId("order")).thenReturn(1004L, 1005L);
        stubLuaResult(-1L);
        Result r1 = service.seckillVoucher(404L);
        assertFalse(r1.getSuccess());
        assertEquals("秒杀券不存在", r1.getErrorMsg());

        stubLuaResult(null);
        Result r2 = service.seckillVoucher(404L);
        assertFalse(r2.getSuccess());
        assertEquals("秒杀券不存在", r2.getErrorMsg());
    }

    @Test
    @DisplayName("未登录不允许秒杀")
    void seckill_withoutLogin() {
        UserHolder.removeUser();
        Result result = service.seckillVoucher(10L);
        assertFalse(result.getSuccess());
        assertEquals("请先登录", result.getErrorMsg());
        verifyNoInteractions(stringRedisTemplate, redisIdWorker);
    }

    private VoucherOrder newOrder(long id, long userId, long voucherId) {
        VoucherOrder order = new VoucherOrder();
        order.setId(id);
        order.setUserId(userId);
        order.setVoucherId(voucherId);
        return order;
    }

    private void stubStockDecrement(boolean success) {
        when(seckillVoucherService.deductStock(10L)).thenReturn(success);
    }

    @Test
    @DisplayName("消费落库：首次消息扣减 DB 库存并保存未支付订单")
    void handleSeckillOrder_firstTime_savesOrder() {
        VoucherOrder order = newOrder(2001L, 7L, 10L);
        when(voucherOrderMapper.selectById(2001L)).thenReturn(null);
        when(voucherOrderMapper.selectCount(any())).thenReturn(0);
        stubStockDecrement(true);
        when(voucherOrderMapper.insert(any(VoucherOrder.class))).thenReturn(1);

        assertTrue(service.handleSeckillOrder(order));

        ArgumentCaptor<VoucherOrder> captor = ArgumentCaptor.forClass(VoucherOrder.class);
        verify(voucherOrderMapper).insert(captor.capture());
        VoucherOrder saved = captor.getValue();
        assertEquals(VoucherOrderServiceImpl.ORDER_STATUS_UNPAID, saved.getStatus());
        assertEquals(VoucherOrderServiceImpl.ACTIVE_FLAG_OCCUPIED, saved.getActiveFlag());
        assertNotNull(saved.getCreateTime());
        assertNotNull(saved.getExpireTime());
        assertEquals(saved.getCreateTime().plusMinutes(15), saved.getExpireTime());
        assertNotNull(saved.getUpdateTime());
        verify(stringRedisTemplate, never()).execute(any(RedisScript.class), anyList(), any());
    }

    @Test
    @DisplayName("消费幂等：同一订单号重复投递直接忽略，不重复扣库存")
    void handleSeckillOrder_duplicateOrderId_isIdempotent() {
        VoucherOrder order = newOrder(2002L, 7L, 10L);
        when(voucherOrderMapper.selectById(2002L)).thenReturn(order);

        assertFalse(service.handleSeckillOrder(order));

        verify(voucherOrderMapper, never()).selectCount(any());
        verify(voucherOrderMapper, never()).insert(any(VoucherOrder.class));
        verify(seckillVoucherService, never()).deductStock(anyLong());
    }

    @Test
    @DisplayName("消费幂等：同一用户已有有效订单则忽略，释放本次 Redis 预占，不重复扣库存")
    void handleSeckillOrder_userAlreadyBought_ignored() {
        VoucherOrder order = newOrder(2003L, 7L, 10L);
        when(voucherOrderMapper.selectById(2003L)).thenReturn(null);
        when(voucherOrderMapper.selectCount(any())).thenReturn(1);

        assertFalse(service.handleSeckillOrder(order));

        verify(voucherOrderMapper, never()).insert(any(VoucherOrder.class));
        verify(seckillVoucherService, never()).deductStock(anyLong());
        // 释放 Lua 预占，避免 Redis 库存被白扣
        verify(stringRedisTemplate).execute(any(RedisScript.class),
                eq(Arrays.asList("seckill:stock:10", "seckill:order:10")), eq("7"));
    }

    @Test
    @DisplayName("DB 库存不足：不保存订单，并回滚 Redis 预占库存与下单标记")
    void handleSeckillOrder_dbStockNotEnough_rollsBackReservation() {
        VoucherOrder order = newOrder(2004L, 7L, 10L);
        when(voucherOrderMapper.selectById(2004L)).thenReturn(null);
        when(voucherOrderMapper.selectCount(any())).thenReturn(0);
        stubStockDecrement(false);

        assertFalse(service.handleSeckillOrder(order));

        verify(voucherOrderMapper, never()).insert(any(VoucherOrder.class));
        verify(stringRedisTemplate).execute(any(RedisScript.class),
                eq(Arrays.asList("seckill:stock:10", "seckill:order:10")), eq("7"));
    }

    @Test
    @DisplayName("消息字段缺失直接忽略，不产生任何写操作")
    void handleSeckillOrder_invalidMessage_ignored() {
        assertFalse(service.handleSeckillOrder(new VoucherOrder()));
        assertFalse(service.handleSeckillOrder(null));
        verifyNoInteractions(voucherOrderMapper, seckillVoucherService, stringRedisTemplate);
    }
}
