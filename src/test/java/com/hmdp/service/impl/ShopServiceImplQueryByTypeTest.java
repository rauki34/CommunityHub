package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.Wrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Sort;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.GeoOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ShopServiceImplQueryByTypeTest {

    @Mock
    private ShopMapper shopMapper;
    @Mock
    private StringRedisTemplate stringRedisTemplate;
    @Mock
    private GeoOperations<String, String> geoOperations;

    private ShopServiceImpl shopService;

    @BeforeEach
    void setUp() {
        shopService = new ShopServiceImpl();
        ReflectionTestUtils.setField(shopService, "baseMapper", shopMapper);
        ReflectionTestUtils.setField(shopService, "stringRedisTemplate", stringRedisTemplate);
    }

    @Test
    @DisplayName("参数校验：非法页码、半空坐标、超范围/非有限坐标、页码溢出均返回失败且不访问 DB/Redis")
    void queryShopByType_invalidParams_fails() {
        Object[][] cases = {
                {1, 0, null, null},
                {1, -1, null, null},
                {1, null, null, null},
                {1, 1, 120.0, null},
                {1, 1, null, 30.0},
                {1, 1, Double.NaN, 30.0},
                {1, 1, 120.0, Double.POSITIVE_INFINITY},
                {1, 1, 180.0001, 30.0},
                {1, 1, 120.0, 85.06},
                {1, Integer.MAX_VALUE, null, null},
                {null, 1, null, null}
        };
        for (Object[] c : cases) {
            Result r = shopService.queryShopByType((Integer) c[0], (Integer) c[1], (Double) c[2], (Double) c[3]);
            assertFalse(r.getSuccess(), "应拒绝非法参数: " + java.util.Arrays.toString(c));
        }
        verifyNoInteractions(shopMapper, geoOperations);
        verify(stringRedisTemplate, never()).opsForGeo();
    }

    @Test
    @DisplayName("非坐标分页：按 id 升序、关闭 count 查询，空页返回空列表")
    @SuppressWarnings({"unchecked", "rawtypes"})
    void queryShopByType_nonGeo_ordersByIdAndDisablesCount() {
        when(shopMapper.selectPage(any(Page.class), any())).thenAnswer(inv -> inv.getArgument(0));

        Result result = shopService.queryShopByType(3, 2, null, null);

        assertTrue(result.getSuccess());
        assertTrue(((List<?>) result.getData()).isEmpty());

        ArgumentCaptor<Page> pageCaptor = ArgumentCaptor.forClass(Page.class);
        ArgumentCaptor<Wrapper> wrapperCaptor = ArgumentCaptor.forClass(Wrapper.class);
        verify(shopMapper).selectPage(pageCaptor.capture(), wrapperCaptor.capture());
        Page<?> page = pageCaptor.getValue();
        assertEquals(2L, page.getCurrent());
        assertEquals(5L, page.getSize());
        assertFalse(page.searchCount(), "列表分页不需要 count 查询");
        String sql = wrapperCaptor.getValue().getSqlSegment();
        assertTrue(sql.contains("type_id"), "应过滤店铺类型: " + sql);
        assertTrue(sql.toUpperCase().contains("ORDER BY"), "应按 id 排序保证分页稳定: " + sql);
        assertTrue(sql.contains("id"), "应包含 id 排序字段: " + sql);
    }

    @Test
    @DisplayName("坐标查询：GEOSEARCH 必须按距离升序（sortAscending），空结果返回空列表")
    @SuppressWarnings("unchecked")
    void queryShopByType_geo_sortsByDistanceAscending() {
        when(stringRedisTemplate.opsForGeo()).thenReturn(geoOperations);
        when(geoOperations.search(eq("shop:geo:1"), any(GeoReference.class), any(Distance.class),
                any(RedisGeoCommands.GeoSearchCommandArgs.class))).thenReturn(null);

        Result result = shopService.queryShopByType(1, 1, 116.4D, 39.9D);

        assertTrue(result.getSuccess());
        assertTrue(((List<?>) result.getData()).isEmpty());

        ArgumentCaptor<RedisGeoCommands.GeoSearchCommandArgs> argsCaptor =
                ArgumentCaptor.forClass(RedisGeoCommands.GeoSearchCommandArgs.class);
        verify(geoOperations).search(eq("shop:geo:1"), any(GeoReference.class), any(Distance.class),
                argsCaptor.capture());
        RedisGeoCommands.GeoSearchCommandArgs args = argsCaptor.getValue();
        assertEquals(Sort.Direction.ASC, ReflectionTestUtils.getField(args, "sortDirection"),
                "未排序的 GEOSEARCH 分页顺序不稳定，必须按距离升序");
        assertEquals(5L, args.getLimit());
    }

    @Test
    @DisplayName("坐标查询：越界页（结果数 <= from）返回空列表，不查商铺表")
    @SuppressWarnings("unchecked")
    void queryShopByType_geo_outOfRangePage_returnsEmpty() {
        when(stringRedisTemplate.opsForGeo()).thenReturn(geoOperations);
        GeoResult<RedisGeoCommands.GeoLocation<String>> one = new GeoResult<>(
                new RedisGeoCommands.GeoLocation<>("1", new org.springframework.data.geo.Point(116.4D, 39.9D)),
                new Distance(100));
        GeoResults<RedisGeoCommands.GeoLocation<String>> results =
                new GeoResults<>(Collections.singletonList(one));
        when(geoOperations.search(anyString(), any(GeoReference.class), any(Distance.class),
                any(RedisGeoCommands.GeoSearchCommandArgs.class))).thenReturn(results);

        Result result = shopService.queryShopByType(1, 2, 116.4D, 39.9D);

        assertTrue(result.getSuccess());
        assertTrue(((List<?>) result.getData()).isEmpty());
        verifyNoInteractions(shopMapper);
    }
}
