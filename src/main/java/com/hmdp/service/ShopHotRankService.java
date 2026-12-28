package com.hmdp.service;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.ShopHotRankItem;
import com.hmdp.entity.Shop;
import com.hmdp.entity.ShopHotEvent;
import com.hmdp.mapper.ShopHotEventMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * 商家热榜服务。
 * 读链路：滑动时间窗口（默认 5 分钟，按 1 分钟分桶）聚合 PV / UV / 下单数 / 支付数，
 * 按可解释加权规则计算热度并排名；快照写入 Redis 供查询，DB 事件表作为兜底用于重建榜单。
 * 写链路：行为事件经 RocketMQ 异步消费，eventId 去重（SETNX）保证幂等，UV 按 userId 维度去重。
 */
@Slf4j
@Service
public class ShopHotRankService extends ServiceImpl<ShopHotEventMapper, ShopHotEvent> {

    public static final String EVENT_TOPIC = "shop-hot-event-topic";

    public static final String TYPE_VIEW = "VIEW";
    public static final String TYPE_ORDER = "ORDER";
    public static final String TYPE_PAY = "PAY";

    public static final String PV_KEY_PREFIX = "hot:pv:";
    public static final String UV_KEY_PREFIX = "hot:uv:";
    public static final String ORDER_KEY_PREFIX = "hot:order:";
    public static final String PAY_KEY_PREFIX = "hot:pay:";
    public static final String DEDUPE_KEY_PREFIX = "hot:dedupe:";

    public static final String SNAPSHOT_HASH_KEY = "hot:rank:data";
    public static final String SNAPSHOT_ZSET_KEY = "hot:rank:zset";
    public static final String SNAPSHOT_TIME_KEY = "hot:rank:time";
    /** 快照刷新分布式锁：多实例定时刷新/请求线程重建时只有一个节点真正执行 */
    public static final String REFRESH_LOCK_KEY = "hot:rank:refresh:lock";
    private static final long REFRESH_LOCK_TTL_SECONDS = 10L;

    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT;
    private static final DefaultRedisScript<Long> REPLACE_SNAPSHOT_SCRIPT;

    static {
        UNLOCK_SCRIPT = new DefaultRedisScript<>();
        UNLOCK_SCRIPT.setLocation(new ClassPathResource("unlock_shop.lua"));
        UNLOCK_SCRIPT.setResultType(Long.class);

        REPLACE_SNAPSHOT_SCRIPT = new DefaultRedisScript<>();
        REPLACE_SNAPSHOT_SCRIPT.setLocation(new ClassPathResource("replace_snapshot.lua"));
        REPLACE_SNAPSHOT_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Resource
    private IShopService shopService;

    @Value("${hmdp.hot.window-seconds:300}")
    private long windowSeconds = 300L;

    @Value("${hmdp.hot.bucket-seconds:60}")
    private long bucketSeconds = 60L;

    @Value("${hmdp.hot.top-size:50}")
    private int topSize = 50;

    @Value("${hmdp.hot.weight.pv:1}")
    private double weightPv = 1D;

    @Value("${hmdp.hot.weight.uv:3}")
    private double weightUv = 3D;

    @Value("${hmdp.hot.weight.order:10}")
    private double weightOrder = 10D;

    @Value("${hmdp.hot.weight.pay:50}")
    private double weightPay = 50D;

    // ------------------------------------------------------------------
    // 事件发布（业务侧调用，失败不影响主流程）
    // ------------------------------------------------------------------

    public void recordView(Long shopId, Long userId) {
        if (shopId == null) {
            return;
        }
        ShopHotEvent event = buildEvent(shopId, userId, TYPE_VIEW,
                "view:" + UUID.randomUUID().toString().replace("-", ""));
        sendEvent(event);
    }

    public void publishOrderEvent(Long shopId, Long userId, Long orderId) {
        if (shopId == null || orderId == null) {
            return;
        }
        sendEvent(buildEvent(shopId, userId, TYPE_ORDER, "order:" + orderId));
    }

    public void publishPayEvent(Long shopId, Long userId, Long orderId) {
        if (shopId == null || orderId == null) {
            return;
        }
        sendEvent(buildEvent(shopId, userId, TYPE_PAY, "pay:" + orderId));
    }

    private ShopHotEvent buildEvent(Long shopId, Long userId, String type, String eventId) {
        ShopHotEvent event = new ShopHotEvent();
        event.setEventId(eventId);
        event.setShopId(shopId);
        event.setUserId(userId);
        event.setEventType(type);
        event.setEventTime(System.currentTimeMillis());
        return event;
    }

    private void sendEvent(ShopHotEvent event) {
        try {
            // 异步发送：热榜统计属于旁路能力，不阻塞商铺查询/下单/支付主链路；发送失败仅记录日志由回调兜底
            rocketMQTemplate.asyncSend(EVENT_TOPIC, JSONUtil.toJsonStr(event), new SendCallback() {
                @Override
                public void onSuccess(SendResult sendResult) {
                    // 发送成功，无需处理
                }

                @Override
                public void onException(Throwable e) {
                    log.error("异步发送商家热榜事件失败 eventId={} shopId={} type={}",
                            event.getEventId(), event.getShopId(), event.getEventType(), e);
                }
            });
        } catch (Exception e) {
            // 生产者不可用等同步异常：同样只记录日志，不影响主业务
            log.error("发送商家热榜事件失败 event={}", event, e);
        }
    }

    // ------------------------------------------------------------------
    // 事件消费（MQ 消费者调用）
    // ------------------------------------------------------------------

    /**
     * 消费一条热榜事件：
     * 1. eventId SETNX 去重，重复消息直接忽略；
     * 2. 事件写入 DB 副本（唯一索引兜底），用于快照丢失后的榜单重建；
     * 3. 更新当前时间桶的 PV / UV / 下单 / 支付统计。
     *
     * @return true 表示首次处理；false 表示重复事件被忽略
     */
    public boolean consumeEvent(ShopHotEvent event) {
        if (event == null || event.getEventId() == null || event.getShopId() == null
                || event.getEventType() == null) {
            log.warn("热榜事件字段缺失，忽略: {}", event);
            return false;
        }
        String type = event.getEventType().toUpperCase();
        if (!TYPE_VIEW.equals(type) && !TYPE_ORDER.equals(type) && !TYPE_PAY.equals(type)) {
            log.warn("热榜事件类型非法，忽略: {}", event);
            return false;
        }
        if (event.getEventTime() == null || event.getEventTime() <= 0) {
            event.setEventTime(System.currentTimeMillis());
        }
        String dedupeKey = DEDUPE_KEY_PREFIX + event.getEventId();
        long dedupeTtl = windowSeconds + bucketSeconds + 60L;
        Boolean first = stringRedisTemplate.opsForValue()
                .setIfAbsent(dedupeKey, "1", dedupeTtl, TimeUnit.SECONDS);
        if (!Boolean.TRUE.equals(first)) {
            log.debug("热榜事件重复，忽略 eventId={}", event.getEventId());
            return false;
        }
        try {
            // 以 DB 唯一键插入结果为准：插入成功才更新窗口计数。
            // 若 save 冲突（事件此前已入库，例如去重 key 过期后重放），直接忽略，不能再次累加计数
            try {
                event.setEventType(type);
                event.setCreateTime(java.time.LocalDateTime.now());
                save(event);
            } catch (DuplicateKeyException duplicate) {
                log.debug("热榜事件 DB 已存在，忽略重复 eventId={}", event.getEventId());
                return false;
            }
            // 再更新 Redis 窗口统计
            updateWindowCounters(event, type);
            return true;
        } catch (Exception e) {
            // 计数失败时回滚刚插入的 DB 事件，并释放去重标记，让 MQ 重试时可以完整重放（重新插入 + 计数）
            try {
                remove(new QueryWrapper<ShopHotEvent>().eq("event_id", event.getEventId()));
            } catch (Exception rollbackEx) {
                log.warn("回滚热榜事件 DB 记录失败 eventId={}", event.getEventId(), rollbackEx);
            }
            // 处理失败释放去重标记，让 MQ 重试能够重新处理
            try {
                stringRedisTemplate.delete(dedupeKey);
            } catch (Exception ex) {
                log.warn("释放热榜事件去重标记失败 eventId={}", event.getEventId(), ex);
            }
            throw e;
        }
    }

    private void updateWindowCounters(ShopHotEvent event, String type) {
        long bucketId = (event.getEventTime() / (bucketSeconds * 1000L));
        String shopIdStr = String.valueOf(event.getShopId());
        long keyTtl = windowSeconds + bucketSeconds * 2;
        if (TYPE_VIEW.equals(type)) {
            String pvKey = PV_KEY_PREFIX + bucketId;
            stringRedisTemplate.opsForZSet().incrementScore(pvKey, shopIdStr, 1D);
            stringRedisTemplate.expire(pvKey, keyTtl, TimeUnit.SECONDS);
            if (event.getUserId() != null) {
                String uvKey = UV_KEY_PREFIX + bucketId + ":" + shopIdStr;
                stringRedisTemplate.opsForSet().add(uvKey, String.valueOf(event.getUserId()));
                stringRedisTemplate.expire(uvKey, keyTtl, TimeUnit.SECONDS);
            }
        } else if (TYPE_ORDER.equals(type)) {
            String orderKey = ORDER_KEY_PREFIX + bucketId;
            stringRedisTemplate.opsForZSet().incrementScore(orderKey, shopIdStr, 1D);
            stringRedisTemplate.expire(orderKey, keyTtl, TimeUnit.SECONDS);
        } else {
            String payKey = PAY_KEY_PREFIX + bucketId;
            stringRedisTemplate.opsForZSet().incrementScore(payKey, shopIdStr, 1D);
            stringRedisTemplate.expire(payKey, keyTtl, TimeUnit.SECONDS);
        }
    }

    // ------------------------------------------------------------------
    // 榜单快照与查询
    // ------------------------------------------------------------------

    /**
     * 查询商家热榜 Top N：优先读 Redis 快照；快照不存在时尝试抢锁重建（抢不到锁的请求直接读现有快照，
     * 不在请求线程阻塞或惊群回源 DB）。
     */
    public List<ShopHotRankItem> queryRank(int limit) {
        int size = Math.max(1, Math.min(limit, topSize));
        if (!Boolean.TRUE.equals(stringRedisTemplate.hasKey(SNAPSHOT_TIME_KEY))) {
            refreshSnapshot();
        }
        return readSnapshot(size);
    }

    /**
     * 定时刷新榜单快照（默认 30s 一次）。
     */
    @Scheduled(fixedDelayString = "${hmdp.hot.snapshot-interval-ms:30000}")
    public void scheduledRefresh() {
        try {
            refreshSnapshot();
        } catch (Exception e) {
            log.error("刷新商家热榜快照异常", e);
        }
    }

    /**
     * 刷新快照：多实例/请求线程共享一把分布式锁，只有抢到锁的实例执行计算与写入，其余直接跳过。
     * 若 Redis 窗口桶数据为空（例如 Redis 数据丢失或尚未统计），自动回源 DB 事件表重建。
     *
     * @return 快照中的商铺数量；未抢到刷新锁时返回 0
     */
    public int refreshSnapshot() {
        String lockToken = UUID.randomUUID().toString();
        if (!tryLockRefresh(lockToken)) {
            log.debug("未获取到热榜快照刷新锁，跳过本轮刷新");
            return 0;
        }
        try {
            long now = System.currentTimeMillis();
            List<ShopHotRankItem> items = computeFromRedis(now);
            if (items.isEmpty()) {
                items = computeFromDb(now);
            }
            writeSnapshot(items, now);
            return items.size();
        } finally {
            unLockRefresh(lockToken);
        }
    }

    private boolean tryLockRefresh(String token) {
        Boolean locked = stringRedisTemplate.opsForValue()
                .setIfAbsent(REFRESH_LOCK_KEY, token, REFRESH_LOCK_TTL_SECONDS, TimeUnit.SECONDS);
        return Boolean.TRUE.equals(locked);
    }

    private void unLockRefresh(String token) {
        try {
            stringRedisTemplate.execute(UNLOCK_SCRIPT,
                    java.util.Collections.singletonList(REFRESH_LOCK_KEY), token);
        } catch (Exception e) {
            log.warn("释放热榜快照刷新锁失败", e);
        }
    }

    private List<ShopHotRankItem> readSnapshot(int limit) {
        Set<String> shopIds = stringRedisTemplate.opsForZSet()
                .reverseRange(SNAPSHOT_ZSET_KEY, 0, limit > 1 ? limit - 1 : 0);
        if (shopIds == null || shopIds.isEmpty()) {
            return new ArrayList<>();
        }
        List<Object> fields = new ArrayList<>(shopIds);
        List<Object> values = stringRedisTemplate.opsForHash().multiGet(SNAPSHOT_HASH_KEY, fields);
        if (values == null) {
            return new ArrayList<>();
        }
        List<ShopHotRankItem> items = new ArrayList<>();
        for (Object value : values) {
            if (value != null) {
                items.add(JSONUtil.toBean(String.valueOf(value), ShopHotRankItem.class));
            }
        }
        items.sort(Comparator.comparingInt(ShopHotRankItem::getRank));
        if (items.size() > limit) {
            return new ArrayList<>(items.subList(0, limit));
        }
        return items;
    }

    private void writeSnapshot(List<ShopHotRankItem> items, long now) {
        long ttl = Math.max(windowSeconds * 2, 600L);
        if (items.isEmpty()) {
            stringRedisTemplate.delete(Arrays.asList(SNAPSHOT_HASH_KEY, SNAPSHOT_ZSET_KEY));
            stringRedisTemplate.opsForValue().set(SNAPSHOT_TIME_KEY, String.valueOf(now), ttl, TimeUnit.SECONDS);
            return;
        }
        // 临时 key 带 UUID 后缀，避免同毫秒多实例/多次刷新互相覆盖临时数据
        String suffix = now + ":" + UUID.randomUUID().toString().replace("-", "");
        String tmpHash = SNAPSHOT_HASH_KEY + ":tmp:" + suffix;
        String tmpZset = SNAPSHOT_ZSET_KEY + ":tmp:" + suffix;
        Map<String, String> hash = new LinkedHashMap<>();
        for (ShopHotRankItem item : items) {
            String shopIdStr = String.valueOf(item.getShopId());
            hash.put(shopIdStr, JSONUtil.toJsonStr(item));
            stringRedisTemplate.opsForZSet().add(tmpZset, shopIdStr, item.getHotScore());
        }
        stringRedisTemplate.opsForHash().putAll(tmpHash, hash);
        try {
            // Lua 内原子完成两个 RENAME 与 time 写入，查询不会读到半成品快照
            stringRedisTemplate.execute(REPLACE_SNAPSHOT_SCRIPT,
                    Arrays.asList(tmpHash, SNAPSHOT_HASH_KEY, tmpZset, SNAPSHOT_ZSET_KEY, SNAPSHOT_TIME_KEY),
                    String.valueOf(now), String.valueOf(ttl), String.valueOf(ttl * 1000L));
        } catch (Exception e) {
            // 替换失败时清理临时 key，避免垃圾数据残留
            try {
                stringRedisTemplate.delete(Arrays.asList(tmpHash, tmpZset));
            } catch (Exception cleanupEx) {
                log.warn("清理热榜临时快照失败 tmpHash={} tmpZset={}", tmpHash, tmpZset, cleanupEx);
            }
            throw e;
        }
    }

    // ------------------------------------------------------------------
    // 窗口聚合：Redis 桶
    // ------------------------------------------------------------------

    private int bucketCount() {
        return (int) Math.max(1L, windowSeconds / bucketSeconds);
    }

    private long windowStart(long now) {
        long bucketMs = bucketSeconds * 1000L;
        long nowBucketStart = (now / bucketMs) * bucketMs;
        return nowBucketStart - (bucketCount() - 1) * bucketMs;
    }

    private List<Long> activeBucketIds(long now) {
        long bucketMs = bucketSeconds * 1000L;
        long nowBucketStart = (now / bucketMs) * bucketMs;
        List<Long> bucketIds = new ArrayList<>(bucketCount());
        for (int i = bucketCount() - 1; i >= 0; i--) {
            bucketIds.add((nowBucketStart - i * bucketMs) / 1000L);
        }
        return bucketIds;
    }

    private List<ShopHotRankItem> computeFromRedis(long now) {
        List<Long> bucketIds = activeBucketIds(now);
        Set<Long> candidates = new HashSet<>();
        for (Long bucketId : bucketIds) {
            for (String prefix : Arrays.asList(PV_KEY_PREFIX, ORDER_KEY_PREFIX, PAY_KEY_PREFIX)) {
                Set<String> members = stringRedisTemplate.opsForZSet().range(prefix + bucketId, 0, -1);
                if (members != null) {
                    for (String member : members) {
                        candidates.add(Long.valueOf(member));
                    }
                }
            }
        }
        if (candidates.isEmpty()) {
            return new ArrayList<>();
        }
        long windowStart = windowStart(now);
        List<ShopHotRankItem> items = new ArrayList<>();
        for (Long shopId : candidates) {
            String shopIdStr = String.valueOf(shopId);
            long pv = 0;
            long orderCount = 0;
            long payCount = 0;
            Set<String> uvUsers = new HashSet<>();
            for (Long bucketId : bucketIds) {
                pv += readZScore(PV_KEY_PREFIX + bucketId, shopIdStr);
                orderCount += readZScore(ORDER_KEY_PREFIX + bucketId, shopIdStr);
                payCount += readZScore(PAY_KEY_PREFIX + bucketId, shopIdStr);
                String uvKey = UV_KEY_PREFIX + bucketId + ":" + shopIdStr;
                Set<String> users = stringRedisTemplate.opsForSet().members(uvKey);
                if (users != null) {
                    uvUsers.addAll(users);
                }
            }
            ShopHotRankItem item = new ShopHotRankItem();
            item.setShopId(shopId);
            item.setPv(pv);
            item.setUv(uvUsers.size());
            item.setOrderCount(orderCount);
            item.setPayCount(payCount);
            item.setWindowStart(windowStart);
            item.setWindowEnd(now);
            items.add(item);
        }
        return rankAndFillNames(items);
    }

    private long readZScore(String key, String member) {
        Double score = stringRedisTemplate.opsForZSet().score(key, member);
        return score == null ? 0L : Math.round(score);
    }

    // ------------------------------------------------------------------
    // 窗口聚合：DB 兜底重建
    // ------------------------------------------------------------------

    private List<ShopHotRankItem> computeFromDb(long now) {
        long windowStart = windowStart(now);
        List<ShopHotEvent> events = query()
                .ge("event_time", windowStart)
                .le("event_time", now)
                .list();
        if (events == null || events.isEmpty()) {
            return new ArrayList<>();
        }
        Map<Long, DbMetrics> metricsMap = new HashMap<>();
        for (ShopHotEvent event : events) {
            DbMetrics metrics = metricsMap.computeIfAbsent(event.getShopId(), k -> new DbMetrics());
            String type = event.getEventType();
            if (TYPE_VIEW.equalsIgnoreCase(type)) {
                metrics.pv++;
                if (event.getUserId() != null) {
                    metrics.uvUsers.add(event.getUserId());
                }
            } else if (TYPE_ORDER.equalsIgnoreCase(type)) {
                metrics.orderCount++;
            } else if (TYPE_PAY.equalsIgnoreCase(type)) {
                metrics.payCount++;
            }
        }
        List<ShopHotRankItem> items = new ArrayList<>();
        for (Map.Entry<Long, DbMetrics> entry : metricsMap.entrySet()) {
            DbMetrics m = entry.getValue();
            ShopHotRankItem item = new ShopHotRankItem();
            item.setShopId(entry.getKey());
            item.setPv(m.pv);
            item.setUv(m.uvUsers.size());
            item.setOrderCount(m.orderCount);
            item.setPayCount(m.payCount);
            item.setWindowStart(windowStart);
            item.setWindowEnd(now);
            items.add(item);
        }
        return rankAndFillNames(items);
    }

    private static final class DbMetrics {
        private long pv;
        private long orderCount;
        private long payCount;
        private final Set<Long> uvUsers = new HashSet<>();
    }

    /**
     * 计算热度分、排序（热度降序；同分按支付、下单、UV、PV 降序，再按店铺 id 升序）并填充店铺名称与排名。
     */
    private List<ShopHotRankItem> rankAndFillNames(List<ShopHotRankItem> items) {
        for (ShopHotRankItem item : items) {
            double score = item.getPv() * weightPv + item.getUv() * weightUv
                    + item.getOrderCount() * weightOrder + item.getPayCount() * weightPay;
            item.setHotScore(Math.round(score * 100D) / 100D);
        }
        items.sort(Comparator.comparingDouble(ShopHotRankItem::getHotScore).reversed()
                .thenComparing(Comparator.comparingLong(ShopHotRankItem::getPayCount).reversed())
                .thenComparing(Comparator.comparingLong(ShopHotRankItem::getOrderCount).reversed())
                .thenComparing(Comparator.comparingLong(ShopHotRankItem::getUv).reversed())
                .thenComparing(Comparator.comparingLong(ShopHotRankItem::getPv).reversed())
                .thenComparingLong(ShopHotRankItem::getShopId));
        if (items.size() > topSize) {
            items = new ArrayList<>(items.subList(0, topSize));
        }
        List<Long> shopIds = new ArrayList<>(items.size());
        for (ShopHotRankItem item : items) {
            shopIds.add(item.getShopId());
        }
        Map<Long, String> nameMap = new HashMap<>();
        if (!shopIds.isEmpty()) {
            try {
                List<Shop> shops = shopService.listByIds(shopIds);
                if (shops != null) {
                    for (Shop shop : shops) {
                        nameMap.put(shop.getId(), shop.getName());
                    }
                }
            } catch (Exception e) {
                log.warn("查询热榜店铺名称失败，降级为空名称", e);
            }
        }
        for (int i = 0; i < items.size(); i++) {
            ShopHotRankItem item = items.get(i);
            item.setRank(i + 1);
            item.setShopName(nameMap.getOrDefault(item.getShopId(), ""));
        }
        return items;
    }
}
