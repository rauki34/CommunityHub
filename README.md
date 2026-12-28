<div align="center">
  <h1>CommunityHub - 社群生活服务平台</h1>
  <p>
    <img src="https://img.shields.io/badge/Java-8-orange" alt="Java 8">
    <img src="https://img.shields.io/badge/Spring%20Boot-2.3.12-green" alt="Spring Boot">
    <img src="https://img.shields.io/badge/MySQL-8.0-blue" alt="MySQL">
    <img src="https://img.shields.io/badge/Redis-8-red" alt="Redis">
    <img src="https://img.shields.io/badge/RocketMQ-5.x-blueviolet" alt="RocketMQ">
    <img src="https://img.shields.io/badge/Caffeine-Cache-yellow" alt="Caffeine">
    <img src="https://img.shields.io/badge/License-MIT-lightgrey" alt="License">
  </p>
</div>

<br/>

**CommunityHub** 是一个类“大众点评”的本地生活服务平台。业务底座来自经典的XX点评（手机号登录、商户查询、优惠券秒杀、探店博客、关注与签到），我在此基础上围绕高并发场景做了一轮重构：**多级缓存与缓存一致性**、**秒杀可靠链路（不超卖、不丢单）**、**订单生命周期闭环**、**商家热榜**。

这份 README 不罗列接口清单，主要记录我在每个模块上的**方案取舍、踩过的坑和验证方式**；本地运行、测试命令以及 JMeter 压测的量化结果放在文末。

> 说明：项目以学习与复盘为目的，压测数据来自单机同机环境，用于验证链路正确性与相对变化，不代表生产容量。

---

### 多级缓存：Caffeine + Redis 与缓存一致性

商铺详情是典型的“读多写少”数据，单靠 Redis 会持续消耗网络往返和单实例资源；同时秒杀/爆款店铺又会有热 Key 问题。我最终做了两级缓存：

* **L1 本地缓存（Caffeine）**：每个节点进程内缓存商铺数据，逻辑过期 30s，命中后不再访问 Redis。
* **L2 分布式缓存（Redis）**：`RedisData` 包装业务对象和逻辑过期时间（默认 30min），不带物理 TTL，避免大量 Key 同时失效。
* **读链路**：L1 未命中查 L2；L2 命中但逻辑过期时，返回旧值，同时只有抢到 `lock:shop:{id}` 的线程提交异步重建；缓存不存在或为空值占位时返回空。

**为什么用“逻辑过期”而不是“互斥锁等待”？**

互斥锁方案能保证强一致，但缓存失效瞬间所有请求都会阻塞等待重建；商铺详情对短暂不一致不敏感，所以我选择了 AP 侧的逻辑过期：**可用性优先，重建交给后台线程**。代价是过期后的一小段时间会读到旧值，并且缓存不存在时不会自动回源 DB（需要预热/重建）。

**缓存不一致是怎么处理的？**

* **防穿透**：DB 不存在时写入空字符串占位（2min）。对比布隆过滤器，空值占位实现简单、无需维护位图；重建时若 DB 数据为 null，也会写空值占位而不是写入空对象，避免后续反序列化 NPE。
* **商铺更新**：`updateById` 成功后在**事务提交后**（`TransactionSynchronization.afterCommit`）失效缓存：本机 L1 立即失效 → `asyncSend` 广播 `cache-delete-topic`（**RocketMQ 广播模式**，每个节点都消费，避免集群模式只到一个节点导致其他节点 L1 残留旧值）→ 各节点消费后失效各自 L1 并删除 Redis（失败抛异常由 MQ 重试）→ 延迟 500ms 再删一次 Redis（延迟双删，覆盖并发读回填旧值的窗口）；MQ 发送失败时降级为直接删除本机 Redis。`updateById` 影响 0 行时直接返回失败，不触发缓存失效。
* **为什么不只靠短 TTL？** 纯短 TTL 最简单、无 MQ 依赖，但商铺改价后要等 TTL 才生效。既然系统里已经有 RocketMQ，就用了“短 TTL 本地缓存 + 主动广播失效 + 延迟双删”的组合。

**验证时修掉的坑**

* 逻辑过期重建在 `finally` 里误把缓存 key 当锁 key 删除，导致锁只能等 10s 自然过期；
* 重建锁值为 UUID token，释放时通过 Lua 比对 token 再删除，避免重建超过 10s 锁过期后旧线程误删新持有者的锁；
* 重建查库返回 null 时仍写入逻辑过期对象，下一次读取触发 NPE；
* 新增 Caffeine、失效广播、监听重试等 29 个单元测试，覆盖上述场景。

---

### 缓存穿透（空值占位 vs 布隆过滤器）

恶意请求不存在的商铺 ID 会直接穿透 Redis 打 MySQL：

* **缓存空值**：实现简单，额外内存通过短 TTL 控制；
* **布隆过滤器**：内存省，但存在误判且需要额外维护预热和位图。

本项目的商铺数据量有限，我选择了空值占位（2min）并补了“重建空结果”的边界测试。

---

### 滑动窗口限流：为什么用 Redis ZSet + Lua

项目里有两类限流需求：秒杀按用户限流（5 次/秒/用户），防止刷单与重放；商铺详情按 IP 限流（20 次/秒/IP），防止爬虫和热点打挂。

固定窗口在临界点会放过两倍流量；漏桶不能应对合理突发；令牌桶允许“攒令牌”，在秒杀/防刷场景对普通用户不公平。我的目标是**严格约束任意时间窗口内的请求数**，所以选了基于 ZSet 的滑动窗口：

```lua
-- 窗口外时间戳移除 -> 统计当前窗口数量 -> 未超限则写入本次时间戳
ZREMRANGEBYSCORE key 0 now - window*1000
ZCARD key
ZADD key now now..'-'..random
```

* 查、判、写必须原子，所以放在 `sliding_window.lua` 里；同时减少多次网络往返；时间戳由 Lua 内 `redis.call('time')` 生成，避免多实例应用时钟漂移导致窗口错乱。
* 通过 `@RateLimiter(key, windowSeconds, count, dimension)` 注解 + AOP 统一接入，`dimension` 支持 `global / ip / user`。
* IP 维度默认不信任 `X-Forwarded-For`（`hmdp.rate-limit.trust-forwarded-for: false`），直接使用 TCP 对端地址 `request.getRemoteAddr()`，防止客户端伪造请求头绕过限流；仅当应用部署在可信网关之后、且网关会覆盖该请求头时才可开启。
* 压测时踩到一个坑：`GET /shop/{id}` 的限流维度是 IP，单机同 IP 用 JMeter 压测时会疯狂命中限流（HTTP 200 但业务 `success=false`），所以压测环境显式开启 `hmdp.rate-limit.trust-forwarded-for=true`，压测脚本给每个请求随机生成 `X-Forwarded-For` 模拟不同客户端 IP。

---

### 秒杀：Lua 预占 → Redis Stream Outbox → RocketMQ 幂等落库

这是整个项目最核心的部分，我经历了三个版本：

1. **数据库乐观锁**：`update stock=stock-1 where stock>0` 解决超卖，但资格判断和更新全压在 MySQL，一人一单还要靠分布式锁。
2. **Redis + Lua 原子预占**：`seckill:stock:{voucherId}` 存库存，`seckill:order:{voucherId}`（Set）存购买用户，一个 Lua 脚本完成库存判断、一人一单判断、扣库存、记录用户。
3. **异步落库 + 可靠投递**：请求线程只做 Lua 预占并返回订单号，后续 DB 库存扣减、订单保存全部异步完成。

**为什么请求线程直接发 RocketMQ 不够？**

Lua 成功后如果 `convertAndSend` 失败或应用在返回前宕机，Redis 库存已扣、用户已标记，但订单永远不会落库，也就是“丢单”。所以我把 Stream 当作 Outbox：在 `seckill.lua` 内同时 `XADD stream.orders`，把“扣库存 + 标记用户 + 写待投递消息”变成一个原子操作；再由 `SeckillOutboxRelay` 以消费者组方式读取 Stream，**同步投递 RocketMQ 成功后才 XACK**，失败消息留在 pending-list 下一轮重试。

实现中修过的坑：

* 脚本最后一行 `XADD` 的返回值是消息 ID 字符串，而客户端按 `Long` 接收会拿不到成功结果 → 显式 `return 0`；
* 重复下单判断必须在库存判断之前，否则售罄后已购用户会收到“库存不足”而不是“不能重复下单”；
* 压测清空 Stream 时发现：Stream/消费者组被删除后，中继的 `groupReady` 仍为 true，`XREADGROUP` 一直抛 `NOGROUP`，中继永久失效 → 现在识别 `NOGROUP` 后重置标记、重建消费者组并从 0 重放流内消息（单测覆盖）；
* `XACK` 之后还需要 `XDEL` 删除已处理条目（`XADD` 带 `MAXLEN ~ 10000` 近似裁剪），否则 Stream 会无限增长，NOGROUP 重建组时还会全量重投。

**消费端如何保证幂等和安全？**

* 订单号已存在（重复投递）或同一用户已有该券的**有效订单**（未支付/已支付/已核销且 `active_flag=1`）→ 先执行 `seckill_rollback.lua` 释放本次 Redis 预占再忽略，不白扣库存；
* **活跃订单唯一，取消后可复购**：`tb_voucher_order` 使用 `(user_id, voucher_id, active_flag)` 唯一索引——活跃订单 `active_flag=1` 占用一人一单名额，超时关单置 `active_flag=NULL` 释放（MySQL / H2 唯一索引允许多个 NULL），同一用户超时取消后可以再次购买；
* DB 库存用 CAS 扣减（`stock > 0`），失败则执行 `seckill_rollback.lua` 把 Redis 预占的库存和用户标记还回去；
* 扣库存与保存订单在同一个数据库事务中，异常交给 RocketMQ 重试；`handleSeckillOrder` 返回是否新落库，重复/无效消息不会重发延迟关单消息与下单热榜事件。

---

### 订单生命周期：延时消息 + DB 扫描兜底 + 条件更新

下单时会在订单上写入 `expire_time`（默认 15 分钟，可配置），而不是每次依赖订单创建时间现算。

**为什么延时消息和定时扫描都保留？**

* 只用 RocketMQ 延迟消息：精度高、无需扫表，但消息极端丢失或延迟级别配置不匹配时会留下永久未支付订单；
* 只用 `@Scheduled` 扫表：实现简单稳健，但秒杀后订单集中时存在延迟；
* 因此延时消息（按支付超时映射延迟级别，15 分钟 → 20 分钟档位）+ 每 60 秒批量扫描 `status=未支付 AND expire_time <= now` 做双保险。

**支付与关单并发怎么办？**

支付回调和超时关单都使用带条件的更新：

```sql
-- 支付：未支付且尚未过期
UPDATE tb_voucher_order SET status = 2, pay_time = now
WHERE id = ? AND status = 1 AND expire_time > now;

-- 关单：未支付且已过期
UPDATE tb_voucher_order SET status = 4, active_flag = NULL, update_time = now
WHERE id = ? AND status = 1 AND expire_time <= now;
```

两条 SQL 互斥，并发下只有一方能成功。关单成功后才会回补数据库库存，并执行 `seckill_release.lua` 把 Redis 秒杀库存 +1 并移除用户购买标记（只在库存 key 存在时执行），所以不会重复关单导致重复加库存，也不会误关已支付订单；同时把 `active_flag` 置 NULL 释放一人一单名额，用户可再次购买（旧订单保留为已取消历史记录）。测试覆盖了支付/关单互斥、并发竞争、超时取消后同用户复购和重复消息幂等。

---

### 商家热榜：滑动窗口、PV/UV 分维与可恢复快照

目标：按最近 5 分钟的行为计算“商家热度榜”，避免历史累计数据让老店长期霸榜。

* **事件采集**：浏览（`view:{uuid}`）、下单（`order:{orderId}`）、支付（`pay:{orderId}`）三类事件经 RocketMQ 异步发送（`asyncSend`），失败只记日志，不影响主流程；业务幂等键让重复事件有固定 ID。
* **消费幂等**：`hot:dedupe:{eventId}` SETNX 先做快速去重，同时以 DB 唯一键插入结果为准：插入冲突（例如去重 key 过期后重放）直接忽略、不重复累加计数；计数更新失败则回滚刚插入的 DB 行并释放去重 key，保证 MQ 重试可以完整重放。事件同时写入 `tb_shop_hot_event` 作为重建数据源。
* **窗口聚合**：1 分钟一个桶，窗口 5 个桶；PV、下单、支付用 ZSET 计数；UV 用每桶一个 SET 按 userId 去重，快照时对 5 个桶的用户集合求并集，得到窗口级 UV。
* **热度公式**：`hotScore = PV×1 + UV×3 + 下单×10 + 支付×50`，同分按支付、下单、UV、PV 和店铺 ID 排序；权重、窗口、桶大小都可通过 `hmdp.hot.*` 配置。
* **快照与重建**：计算好的榜单写到 `hot:rank:data`（Hash）、`hot:rank:zset`（ZSET）和 `hot:rank:time`；多实例共享分布式锁 `hot:rank:refresh:lock`（`SET NX PX 10000` + UUID token，Lua 比对 token 释放），只有抢到锁的实例执行刷新；临时 Key 带 UUID 后缀，通过 Lua 一次性完成两个 `RENAME` 与 `time` 写入，**原子替换**旧快照避免请求读到半成品；查询发现快照缺失时只尝试抢锁重建，抢不到锁直接读现有快照，不在请求线程惊群回源；如果 Redis 窗口桶也丢了，自动回源 `tb_shop_hot_event` 按时间窗口重新聚合。

---

### 其他 Redis 应用

* 点赞与点赞榜：ZSET，score 为时间戳，支持按时间排序取 Top5。
* 关注 Feed 流：ZSET 存博客推送，写入按 500 粉丝一批 pipeline，`ZREVRANGEBYSCORE` 滚动分页（同一毫秒多篇跨页时累加 offset，避免重复读取）。
* 共同关注：SINTER 求两个用户关注集合的交集。
* 附近商户：GEO 按距离搜索并分页。
* 签到统计：BitMap（`SETBIT` / `BITFIELD`）按位记录，内存占用极小。
* 登录态、全局 ID、滑动窗口：Token Hash、`INCR` 生成全局订单号、ZSET 限流。

---

## 本地运行与测试

**环境**：JDK 8、Maven 3.8+、MySQL 8、Redis 6+、RocketMQ 4.9+/5.x（NameServer `127.0.0.1:9876`、Broker `127.0.0.1:10911`）。

```bash
# 1. 初始化数据库（全新库导入 hmdp.sql；存量库再执行 db/migration 下的迁移脚本）
#    迁移脚本：V20261226__order_lifecycle.sql、V20261226__shop_hot_rank.sql、V20261228__order_active_flag.sql
mysql -h127.0.0.1 -u root -p -e "CREATE DATABASE IF NOT EXISTS dingping DEFAULT CHARACTER SET utf8mb4;"
mysql -h127.0.0.1 -u root -p --default-character-set=utf8mb4 dingping < src/main/resources/db/hmdp.sql

# 2. 配置 application.yaml（rocketmq/mybatis-plus/logging 必须在 YAML 根级；不要提交真实密码）
#    数据库密码从环境变量 MYSQL_PASSWORD 读取：
export MYSQL_PASSWORD=你的密码
#    也可用启动参数覆盖：--spring.datasource.password=your_password

# 3. 构建与启动（默认端口 8081）
mvn clean package -DskipTests
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar

# 4. 准备演示/压测数据（创建秒杀券 888、300 个 token、预热商铺缓存）
python loadtest/prepare_data.py --mysql-bin mysql --mysql-port 3306 --mysql-user root --db dingping --redis-port 6379

# 5. JMeter 压测（在仓库根目录执行；压测需用 --hmdp.rate-limit.trust-forwarded-for=true 启动应用，见 loadtest/README.md）
jmeter -n -t loadtest/communityhub.jmx -l loadtest/result.jtl -e -o loadtest/report -Jtokens.csv=loadtest/tokens.csv
python loadtest/parse_result.py loadtest/result.jtl
```

**测试**：19 个测试类共 **104 个用例**（H2 内存库 + Mockito + 本地 Redis；H2 集成测试会排除 RocketMQ 自动配置并 mock MQ/Redisson）：

```bash
mvn test -Dtest='ApplicationConfigTest,CacheClientTest,ShopLocalCacheTest,ShopCacheInvalidatorTest,CacheDeleteListenerTest,ShopServiceImplCacheTest,VoucherOrderSeckillTest,SeckillOutboxRelayTest,SeckillVoucherListenerTest,SeckillLuaRedisTest,OrderLifecycleIntegrationTest,ShopHotRankIntegrationTest,ShopHotRankServiceTest,ShopHotEventListenerTest,UploadPathTest,ShopTypeServiceImplTest,ShopServiceImplQueryByTypeTest,BlogFeedCursorTest,RateLimitAspectTest'
# 启动 Redis: Tests run: 104, Failures: 0, Errors: 0, Skipped: 0
# 未启动 Redis: Tests run: 104, Failures: 0, Errors: 0, Skipped: 8
```

原有的 `HmDianPingApplicationTests`、`ShopCacheTest`、`VoucherOrderControllerTest` 依赖真实的 MySQL/RocketMQ 数据，未纳入上述命令，可在联调环境按需执行。

---

## 已知限制与后续可优化

* 热榜事件是旁路统计，MQ 不可用时只记日志不补录，极端情况会少计，可增加本地重试或事件补偿表。
* `GET /shop/{id}` 的逻辑过期模型在缓存不存在时不会自动回源 DB，依赖预热；如果业务要求首次访问必达，可改为穿透查询兜底。
* 登录态、限流计数、热榜窗口均依赖单机 Redis；生产可考虑 Redis Cluster、限流下沉到网关。`X-Forwarded-For` 默认不信任（`hmdp.rate-limit.trust-forwarded-for=false`），仅可信网关后可开启。
* 尚未接入 Micrometer/Prometheus、GC 与连接池监控；后续可在独立压测机上做阶梯并发（50/100/200/400）找 QPS 拐点，并尝试把限流与秒杀 Lua 合并以减少一次 Redis 往返。

---

## 压测与量化效果

压测工具使用 **JMeter 5.6.3（非 GUI 模式）**，脚本与复现说明在 [`loadtest/`](loadtest/README.md)。单机环境：MySQL 8.0.46 + Redis 8.8 + RocketMQ 5.5.1 + 应用 8081（JDK 8，`-Xms256m -Xmx512m`），三轮线程组串行执行，共 14,300 次请求；数据在**预热一轮、重置后再正式记录**。

| 接口 | 并发 × 请求 | 业务成功 | 吞吐（1s 峰值） | P50 / P90 / P95 / P99 |
|---|---|---|---|---|
| `GET /shop/1`（多级缓存 + 限流 + 异步事件） | 32 × 6400 | 6400 / 6400 | 1172.6 /s（1436 /s） | 13 / 28 / 33 / 42 ms |
| `GET /shop/hot/rank?limit=10`（Redis 快照） | 32 × 6400 | 6400 / 6400 | 2080.6 /s（2163 /s） | 1 / 1 / 1 / 2 ms |
| `POST /voucher-order/seckill/888`（库存 100） | 150 × 1500 | 100 成功，1400 预期拒绝 | 782.1 /s | 4 / 7 / 9 / 13 ms |

**结果解读**

* **零超卖、零丢单**：1500 次抢购中恰好 100 单成功并落库，对应 100 个不同用户、全部为未支付；DB 库存 0、Redis 库存 0、`stream.orders` pending 0。其余 1400 次为业务拒绝（库存不足 1000、不能重复下单 400），符合“一人一单 + 库存 100”的预期。
* **读链路**：热榜读 Redis 快照，P99 仅 2ms；商铺详情经过 Token 刷新、限流 Lua、缓存读取和异步事件发送，P99 42ms，仍明显快于回源数据库。
* **限流确实在生效**：压测初期没有加随机 `X-Forwarded-For` 时，单 IP 的 6400 次请求只有约 20 次/秒成功，其余 6221 次返回限流拒绝（HTTP 200）；压测环境开启 `hmdp.rate-limit.trust-forwarded-for=true` 并给每个请求模拟不同客户端 IP 后 6400 次全部成功（默认配置仍为不信任该请求头）。
* **异步化小优化**：热榜事件发送由同步 `convertAndSend` 改为 `asyncSend` 后，同机小流量脚本中 `/shop/1` 吞吐约 1229 → 1306 QPS、P50 25.7 → 23.5ms（仅供参考，以带业务断言的 JMeter 数据为准）。

**压测过程中暴露的三个问题**

1. **假吞吐**：业务失败也返回 HTTP 200，早期统计把限流/库存不足都算成成功；后来在每个请求加 Groovy JSON 断言，把业务结果写入 JTL 的 `responseMessage`，按 `BIZ_SUCCESS` / 拒绝原因分开统计。
2. **JIT 冷启动**：同一计划首次运行时秒杀 P99 约 175ms，预热后降到 13ms，所以正式数据必须在预热后采集。
3. **Outbox NOGROUP**：清空 `stream.orders` 会让消费组丢失，中继一直报 NOGROUP，导致预占成功但订单不入库；修复后中继会自动重建组并重放，数据恢复一致。

> 以上数据均为单机同机压测（压测客户端与应用、MySQL、Redis、RocketMQ 共享 CPU 与内存），适合看趋势和验证正确性，不等同于生产容量；生产评估需要独立压测机、阶梯并发和 JVM/GC/连接池监控。
