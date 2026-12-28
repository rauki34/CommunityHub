package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ShopTypeServiceImplTest {

    @Mock
    private ShopTypeMapper shopTypeMapper;
    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private ValueOperations<String, String> valueOperations;

    private ShopTypeServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new ShopTypeServiceImpl();
        ReflectionTestUtils.setField(service, "baseMapper", shopTypeMapper);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", stringRedisTemplate);
    }

    private ShopType type(long id, String name, int sort) {
        ShopType t = new ShopType();
        t.setId(id);
        t.setName(name);
        t.setSort(sort);
        return t;
    }

    @Test
    @DisplayName("分类缓存命中：读取 String JSON 缓存直接返回，不查库也不再读旧 List key")
    void querySort_cacheHit_returnsCachedJsonList() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        List<ShopType> cached = Arrays.asList(type(1L, "美食", 1), type(2L, "KTV", 2));
        when(valueOperations.get("shop_type:v2")).thenReturn(JSONUtil.toJsonStr(cached));

        Result result = service.querySort();

        assertTrue(result.getSuccess());
        @SuppressWarnings("unchecked")
        List<ShopType> data = (List<ShopType>) result.getData();
        assertEquals(2, data.size());
        assertEquals("美食", data.get(0).getName());
        verifyNoInteractions(shopTypeMapper);
        verify(stringRedisTemplate, never()).opsForList();
    }

    @Test
    @DisplayName("分类缓存未命中：按 sort/id 排序查库，并以整体 JSON + TTL 回填缓存")
    void querySort_cacheMiss_loadsDbAndCachesJsonWithTtl() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("shop_type:v2")).thenReturn(null);
        List<ShopType> dbList = Arrays.asList(type(2L, "KTV", 2), type(1L, "美食", 1));
        when(shopTypeMapper.selectList(any())).thenReturn(dbList);

        Result result = service.querySort();

        assertTrue(result.getSuccess());
        @SuppressWarnings("unchecked")
        List<ShopType> data = (List<ShopType>) result.getData();
        assertEquals(2, data.size());
        verify(valueOperations).set(eq("shop_type:v2"), eq(JSONUtil.toJsonStr(dbList)),
                eq(10L), eq(TimeUnit.MINUTES));
        verify(stringRedisTemplate, never()).opsForList();
    }

    @Test
    @DisplayName("分类库为空：返回失败且不写缓存")
    void querySort_emptyDb_failsWithoutCaching() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("shop_type:v2")).thenReturn(null);
        when(shopTypeMapper.selectList(any())).thenReturn(Collections.emptyList());

        Result result = service.querySort();

        assertFalse(result.getSuccess());
        assertEquals("没有分类数据", result.getErrorMsg());
        verify(valueOperations, never()).set(anyString(), anyString(), anyLong(), any());
    }
}
