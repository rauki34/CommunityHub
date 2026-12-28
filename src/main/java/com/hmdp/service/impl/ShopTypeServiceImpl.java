package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.IShopTypeService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisConstants;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {

    /**
     * 分类列表缓存 key：v2 使用 String(JSON) 存储并带 TTL。
     * 旧版本使用 Redis List（shop_type:）且无过期时间，升级后不再读取旧 key（避免并发 rightPush 重复）。
     */
    private static final String SHOP_TYPE_CACHE_KEY = RedisConstants.SHOP_TYPE_KEY + "v2";

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result querySort() {
        // 1.先读 Redis 分类列表（整体 JSON，带 TTL）
        String cached = stringRedisTemplate.opsForValue().get(SHOP_TYPE_CACHE_KEY);
        if (StrUtil.isNotBlank(cached)) {
            return Result.ok(JSONUtil.toList(cached, ShopType.class));
        }
        // 2.未命中查库，按 sort、id 排序保证顺序稳定
        List<ShopType> shopTypes = query().orderByAsc("sort").orderByAsc("id").list();
        if (shopTypes == null || shopTypes.isEmpty()) {
            return Result.fail("没有分类数据");
        }
        // 3.回填缓存：整体写入 String 并设置 TTL，避免并发未命中重复 push 与缓存永不过期
        stringRedisTemplate.opsForValue().set(SHOP_TYPE_CACHE_KEY, JSONUtil.toJsonStr(shopTypes),
                RedisConstants.SHOP_TYPE_LONG, TimeUnit.MINUTES);
        return Result.ok(shopTypes);
    }
}
