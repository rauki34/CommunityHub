package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisData;
import com.hmdp.utils.ShopCacheInvalidator;
import com.hmdp.utils.ShopLocalCache;
import com.hmdp.utils.SystemConstants;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.dao.IncorrectResultSizeDataAccessException;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationAdapter;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.Generated;
import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static com.hmdp.utils.RedisConstants.*;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private CacheClient clientClient;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Resource
    private ShopLocalCache shopLocalCache;

    @Resource
    private ShopCacheInvalidator shopCacheInvalidator;

    @Override
    public Result queryById(Long id){
        // L1 本地缓存（Caffeine），未命中再走 Redis（L2）
        Shop local = shopLocalCache.get(id);
        if (local != null) {
            return Result.ok(local);
        }
        // 用逻辑过期解决缓存击穿
        Shop shop = clientClient.
                queryWithLogicalExpire(CACHE_SHOP_KEY, id, Shop.class, this::getById, CACHE_SHOP_TTL, TimeUnit.MINUTES);
        if(shop==null){

            return Result.fail("店铺不存在！");
        }
        // 回填 L1 本地缓存（逻辑过期时间短于 Redis，写后更新通过失效广播清理）
        shopLocalCache.put(id, shop, LOCAL_CACHE_SHOP_TTL, TimeUnit.SECONDS);
        return Result.ok(shop);

    }

    private static final ExecutorService CACHE_REBUILD_EXECUTOR= Executors.newFixedThreadPool(10);
      /*   public Shop queryWithLogicalExpire(Long id)   {
//        //1.尝试从Redis查询商铺缓存
//        String shopJson = stringRedisTemplate.opsForValue().get(RedisConstants.CACHE_SHOP_KEY + id);
//        //2.判断缓存是否存在
//        if(StrUtil.isBlank(shopJson)) { //判断字符串既不为null，也不是空字符串(""),且也不是空白字符
//            //3.不存在，返回商铺信息
//            return null;
//
//        }
//
//        //4.存在，将json反序列化为对象
//        RedisData redisData = JSONUtil.toBean(shopJson, RedisData.class);
//        Shop shop = JSONUtil.toBean((JSONObject) redisData.getData(), Shop.class);
//        LocalDateTime expireTime = redisData.getExpireTime();
//        //5.判断是否过期
//        if(expireTime.isAfter(LocalDateTime.now())) {
//            //5.1.未过期，直接返回店铺信息
//            return shop;
//        }
//        //5.2.已过期，需要返回缓存重建
//        //6.缓存重建
//        //6.1.获取互斥锁
//        String lockKey=RedisConstants.LOCK_SHOP_KEY+id;
//        boolean isLock = tryLock(lockKey);
//        //6.2.判断是否获取锁成功
//        if(isLock){
//            //  6.3.成功，开启独立线程实现缓存重建
//            CACHE_REBUILD_EXECUTOR.submit(()->{
//                try {
//                    //重建缓存
//                    this.saveShop2Redis(id,20L);
//                } catch (Exception e) {
//                    throw new RuntimeException(e);
//                }finally {
//                    //释放锁
//                    unLock(lockKey);
//                }
//            });
//
//        }
//
//        //6.4.返回过期的商铺信息
//        return shop;
//
//    }
    /**
     * 互斥锁解决缓存穿透
     * @param id
     * @return
     * @throws InterruptedException
     */
    /* public Shop queryWithMutex(Long id) throws InterruptedException {
        //1.尝试从Redis查询商铺缓存
        String shopJson = stringRedisTemplate.opsForValue().get(RedisConstants.CACHE_SHOP_KEY + id);
        //2.判断缓存是否存在
        if(StrUtil.isNotBlank(shopJson)) { //判断字符串既不为null，也不是空字符串(""),且也不是空白字符
            //3.存在，返回商铺信息
            return JSONUtil.toBean(shopJson, Shop.class);

        }
        //判断是否为空值
        if(shopJson!=null){
            return null;
        }
        //4.实现缓存重建
        //4.1获取互斥锁
        String lockKey="lock:shop:"+id;
        Shop shop=null;
        try {
            boolean isLock = tryLock(lockKey);
            //4.2判断是否获取成功
            if(!isLock) {
                //4.3失败，则休眠重试
               Thread.sleep(50);
                return queryWithMutex(id);
            }

            //4.4.成功，根据id查询数据库
            shop = getById(id);
            //模拟重建的延迟
            Thread.sleep(200);
            //5.判断数据库中是否存在
            if(shop==null){
                //6.不存在，返回错误状态码
                stringRedisTemplate.opsForValue().set(RedisConstants.CACHE_SHOP_KEY+id,"",RedisConstants.CACHE_NULL_TTL,TimeUnit.MINUTES);
                return null;
            }
            //7.存在，写入redis，返回商铺信息
            String newShopJson = JSONUtil.toJsonStr(shop);
            stringRedisTemplate.opsForValue().set(RedisConstants.CACHE_SHOP_KEY+id,newShopJson,RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }finally {
            unLock(lockKey);
        }

        //9.返回
        return shop;

    }*/
    /**
     * 缓存穿透
     * @param id
     * @return
     */
    /*
//        //1.尝试从Redis查询商铺缓存
//        String shopJson = stringRedisTemplate.opsForValue().get(RedisConstants.CACHE_SHOP_KEY + id);
//        //2.判断缓存是否存在
//        if(StrUtil.isNotBlank(shopJson)) { //判断字符串既不为null，也不是空字符串(""),且也不是空白字符
//            //3.存在，返回商铺信息
//            return JSONUtil.toBean(shopJson, Shop.class);
//
//        }
//        //判断是否为空值
//        if(shopJson!=null){
//            return null;
//        }
//        //4.不存在，根据id查询数据库
//        Shop shop = getById(id);
//        //5.判断数据库中是否存在
//        if(shop==null){
//            //6.不存在，返回错误状态码
//            stringRedisTemplate.opsForValue().set(RedisConstants.CACHE_SHOP_KEY+id,"",RedisConstants.CACHE_NULL_TTL,TimeUnit.MINUTES);
//            return null;
//        }
//        //7.存在，写入redis，返回商铺信息
//        String newShopJson = JSONUtil.toJsonStr(shop);
//        stringRedisTemplate.opsForValue().set(RedisConstants.CACHE_SHOP_KEY+id,newShopJson,RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);
//
//        return shop;
//
//    }

     */


    public void saveShop2Redis(Long id,Long expireSeconds) throws InterruptedException {
        //1.查询店铺数据
        Shop shop = getById(id);
        Thread.sleep(200);
        //2.封装成逻辑过期
        RedisData redisData = new RedisData();
        redisData.setData(shop);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(expireSeconds));
        //3.写入Redis
        stringRedisTemplate.opsForValue().set(CACHE_SHOP_KEY+id,JSONUtil.toJsonStr(redisData));
    }

    @Override
    @Transactional
    public Result update(Shop shop) {
        Long id = shop.getId();
        if(id==null){
            return Result.fail("店铺id不能为空");
        }
        //1.先修改数据库
        if (!updateById(shop)) {
            return Result.fail("店铺不存在或更新失败");
        }
        //2.一致性保障：缓存失效必须在事务提交后执行，避免并发读在提交前用旧值回填缓存
        //  （本地 L1 失效 + MQ 广播各节点失效 + 延迟双删，MQ 异常时降级直接删 Redis）
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronizationAdapter() {
                @Override
                public void afterCommit() {
                    shopCacheInvalidator.invalidate(shop.getId());
                }
            });
        } else {
            shopCacheInvalidator.invalidate(shop.getId());
        }
        return Result.ok();
    }

    @Override
    public Result queryShopByType(Integer typeId, Integer current, Double x, Double y) {
        if (typeId == null) {
            return Result.fail("店铺类型不能为空");
        }
        //1.分页参数校验：页码 >= 1 且分页偏移/截止位置不溢出 int
        if (current == null || current < 1) {
            return Result.fail("页码不合法");
        }
        long pageSize = SystemConstants.DEFAULT_PAGE_SIZE;
        long fromLong = (long) (current - 1) * pageSize;
        long endLong = (long) current * pageSize;
        if (fromLong > Integer.MAX_VALUE || endLong > Integer.MAX_VALUE) {
            return Result.fail("页码过大");
        }
        //2.坐标参数校验：必须同时为空（普通分页）或同时为合法经纬度（附近商户）
        boolean noCoord = x == null && y == null;
        if (!noCoord) {
            if (x == null || y == null || !isValidLng(x) || !isValidLat(y)) {
                return Result.fail("坐标参数不合法");
            }
        }
        //3.不按坐标查询：按 id 升序分页，count 查询关闭（列表页不需要总数）
        if (noCoord) {
            Page<Shop> page = query()
                    .eq("type_id", typeId)
                    .orderByAsc("id")
                    .page(new Page<>(current, pageSize, false));
            return Result.ok(page.getRecords());
        }
        //4.计算分页参数
        int from = (int) fromLong;
        int end = (int) endLong;

        //5.查询redis，按距离升序排序再分页（不排序时 Redis 返回顺序不确定，分页会重复/漏数据）
        String key = SHOP_GEO_KEY + typeId;
        //在 Redis 中按地理坐标（x, y）查询距离当前用户位置 5000 米内的商店
        GeoResults<RedisGeoCommands.GeoLocation<String>> results = stringRedisTemplate.opsForGeo()
                .search(
                        key,
                        GeoReference.fromCoordinate(x, y),
                        new Distance(5000),
                        RedisGeoCommands.GeoSearchCommandArgs.newGeoSearchArgs()
                                .includeDistance().sortAscending().limit(end)
                );
        if (results == null || results.getContent() == null) {
            return Result.ok(Collections.emptyList());
        }
        //解析出id
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> list = results.getContent();
        if (list.size() <= from) {
            return Result.ok(Collections.emptyList());
        }
        //4.1.截取从from到end部分  跳过前 from 个结果，实现分页
        List<Long> ids=new ArrayList<>(list.size());
        Map<String,Distance> distanceMap=new HashMap<>(list.size());
        list.stream().skip(from).forEach(result->{
            //4.2.获取店铺id
            String shopIdStr=result.getContent().getName();
            ids.add(Long.valueOf(shopIdStr));
            //4.3.获取距离
            Distance distance = result.getDistance();
            distanceMap.put(shopIdStr,distance);
        });
        //5.根据id查询shop
        String idStr = StrUtil.join(",", ids);
        List<Shop> shops = query()
                .in("id", ids).last("order by field(id," + idStr + ")").list();
        for (Shop shop : shops) {
            shop.setDistance(distanceMap.get(shop.getId().toString()).getValue());
        }
        //6.返回
        return Result.ok(shops);
    }

    private boolean isValidLng(Double x) {
        return x != null && !x.isNaN() && !x.isInfinite() && Math.abs(x) <= 180D;
    }

    private boolean isValidLat(Double y) {
        return y != null && !y.isNaN() && !y.isInfinite() && Math.abs(y) <= 85.05112878D;
    }
}
