# CommunityHub

一个基于 Spring Boot 的社群生活服务平台（黑马点评深度改造版）。在原有商户查询、优惠券秒杀、探店博客、关注签到等功能之上，重点补齐了高并发场景下的四个核心能力：**多级缓存与缓存一致性**、**秒杀可靠链路（零超卖、零丢单）**、**订单生命周期闭环**、**商家热榜**，并配套自动化测试与 JMeter 压测脚本。

## 核心功能与实现

| 模块 | 实现要点 | 测试 |
|---|---|---|
| 缓存优化 | Caffeine L1 本地缓存 + Redis 逻辑过期（L2，30 分钟）；空值占位防穿透；互斥锁异步重建；更新后本机 L1 失效 + RocketMQ 广播各节点失效 + 延迟双删，MQ 异常降级直接删 Redis | 26 |
| 秒杀模块 | Lua 原子预占库存与一人一单并写入 Redis Stream（Outbox）→ `SeckillOutboxRelay` 消费者组读取，投递 RocketMQ 成功才 ACK，失败留 pending 重试，NOGROUP 自动重建组 → 消费端幂等落库（订单号/一人一单/唯一索引） + DB 库存 CAS，失败回滚 Redis 预占 | 22 |
| 订单模块 | 下单写入支付截止时间 `expire_time` 快照；支付/关单基于「状态 + 到期时间」条件更新互斥；关单回补 DB 库存并释放 Redis 秒杀配额；RocketMQ 延迟消息 + DB 定时扫描双保险 | 11 |
| 商家热榜 | 浏览/下单/支付事件经 RocketMQ 异步采集（`asyncSend`）；`eventId` SETNX 去重；PV/UV 分维（UV 按 userId 在窗口内并集去重）；1 分钟分桶 × 5 分钟滑动窗口，热度 = PV×1 + UV×3 + 下单×10 + 支付×50；Redis 原子快照 + DB 事件表兜底重建 | 13 |
| 配置校验 | `application.yaml` 根级配置结构 + `RocketMQProperties` 绑定校验 | 2 |
| 接口限流 | `@RateLimiter` AOP + Redis 滑动窗口 Lua，支持 global / ip / user 维度（商铺详情 20 次/秒/IP，秒杀 5 次/秒/用户） | 由集成测试与压测覆盖 |
| 基础功能 | 手机号验证码登录（Redis Token）、商铺查询/更新/地理附近查询、探店博客与点赞、关注 Feed 流、签到统计、优惠券管理、文件上传 | 既有 3 个手工/联调测试 |

## 技术栈

- 语言与框架：Java 8、Spring Boot 2.3.12、Spring MVC、AOP
- 持久层：MyBatis-Plus 3.4.3、MySQL 8
- 缓存与中间件：Redis（Lettuce）、Redisson、Caffeine、RocketMQ 5.x（`rocketmq-spring-boot-starter` 2.2.3）
- 工具：Hutool、Lombok、JUnit 5 + Mockito + H2（测试）、JMeter 5.6（压测）

## 系统架构

秒杀主链路：

```mermaid
flowchart LR
    U["客户端"] -->|"POST /voucher-order/seckill/{id}"| C["VoucherOrderController"]
    C --> S["VoucherOrderServiceImpl.seckillVoucher"]
    S -->|"seckill.lua 原子预占库存/一人一单 + XADD"| R[("Redis Stream stream.orders")]
    R -->|"消费者组读取，投递成功才 ACK"| P["SeckillOutboxRelay"]
    P -->|"同步投递"| M[["RocketMQ seckill-order-topic"]]
    M -->|"幂等落库，异常重试"| L["SeckillVoucherListener"]
    L --> DB[("MySQL 库存 / 订单")]
    L -->|"延迟消息"| T[["RocketMQ order-timeout-topic"]]
    T -->|"到期未支付则条件关单"| O["OrderTimeoutListener"]
    O -->|"回补库存 + 释放 Redis 配额"| DB
```

目录结构：

```
src/main/java/com/hmdp
├── annotation / aspect     # @RateLimiter 与滑动窗口限流切面
├── config                  # MVC、MyBatis-Plus、Redisson、全局异常
├── controller              # 用户 / 商铺 / 秒杀订单 / 博客 / 关注 / 上传等接口
├── dto / entity / mapper   # 请求响应、实体与 MyBatis-Plus Mapper
├── interceptor             # Token 刷新与登录拦截
├── listener                # 秒杀订单、超时关单、缓存失效、热榜事件消费者
├── mq                      # SeckillOutboxRelay（Stream Outbox 中继）
├── service（impl）          # 业务实现，含 ShopHotRankService 等
└── utils                   # CacheClient、本地缓存、缓存失效器、ID 生成、约束等
src/main/resources
├── application.yaml        # 主配置（rocketmq、mybatis-plus、logging 均在根级）
├── db/hmdp.sql             # 全量建表与基础数据
├── db/migration/           # 存量库增量脚本（V20261226__order_lifecycle.sql、V20261226__shop_hot_rank.sql）
├── mapper/                 # MyBatis XML
└── *.lua                   # seckill / seckill_rollback / seckill_release / sliding_window / unLock
src/test/java/com/hmdp       # 14 个自动化测试类（74 个用例）
loadtest/                    # JMeter 压测计划、准备/解析脚本、README
```

## 快速开始

### 环境要求

- JDK 8、Maven 3.8+
- MySQL 8.0、Redis 6+（本地 6379）
- RocketMQ 4.9+ / 5.x（NameServer `127.0.0.1:9876`，Broker `127.0.0.1:10911`）

### 1. 初始化数据库

新建数据库并导入全量脚本（`hmdp.sql` 已包含最新表结构）：

```bash
mysql -h127.0.0.1 -u root -p -e "CREATE DATABASE IF NOT EXISTS dingping DEFAULT CHARACTER SET utf8mb4;"
mysql -h127.0.0.1 -u root -p --default-character-set=utf8mb4 dingping < src/main/resources/db/hmdp.sql
```

已有旧库升级时，额外执行 `src/main/resources/db/migration/` 下的两个迁移脚本：

- `V20261226__order_lifecycle.sql`：订单表增加 `expire_time`、一人一单唯一索引 `uk_user_voucher`、扫描索引 `idx_status_expire`，回填历史订单截止时间
- `V20261226__shop_hot_rank.sql`：新增热榜事件表 `tb_shop_hot_event`

### 2. 修改配置

编辑 `src/main/resources/application.yaml`（或启动时用命令行参数覆盖）：

- `spring.datasource.*`：MySQL 连接信息
- `spring.redis.*`：Redis 地址
- `rocketmq.name-server`、`rocketmq.producer.group`：**必须位于 YAML 根级**（缩进到 `spring` 下会导致配置失效）
- `mybatis-plus`、`logging` 同样位于根级

不要提交真实密码，例如启动时传入：

```bash
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar \
  --spring.datasource.password=your_password
```

### 3. 构建与运行

```bash
mvn clean package -DskipTests
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
# 默认端口 8081
```

说明：`GET /shop/{id}` 走「逻辑过期」缓存（缓存不存在返回“店铺不存在”，过期时返回旧值并异步重建），首次查询前需要预热 `cache:shop:{id}`；可使用 `loadtest/prepare_data.py` 一键预热，或在业务中先写缓存。

### 4. 准备秒杀压测/演示数据

`hmdp.sql` 默认只有普通券，可使用压测脚本自动创建秒杀券 `888`、300 个测试登录 token 并预热商铺缓存：

```bash
python loadtest/prepare_data.py --mysql-bin mysql --mysql-port 3306 --mysql-user root --db dingping --redis-port 6379
```

## 主要接口

| 方法 | 路径 | 说明 | 鉴权 / 限流 |
|---|---|---|---|
| POST | `/user/code`、`/user/login` | 发送验证码、登录返回 token | 放行 |
| GET | `/user/me`、`/user/info/{id}`、`/user/{id}` | 当前用户、用户详情 | 登录 |
| POST / GET | `/user/sign`、`/user/sign/count` | 签到、连续签到统计 | 登录 |
| GET | `/shop/{id}` | 商铺详情（多级缓存） | IP 20 次/秒 |
| GET | `/shop/of/type` | 按类型 + 经纬度附近商铺分页 | 放行 |
| PUT | `/shop` | 更新商铺并触发缓存失效广播 | 放行（演示） |
| GET | `/shop/hot/rank?limit=10` | 商家热榜 Top N | 放行 |
| POST | `/voucher-order/seckill/{id}` | 秒杀下单（返回订单号，异步落库） | 登录 + 用户 5 次/秒 |
| POST | `/voucher-order/pay/callback/{orderId}` | 支付回调（条件更新 + 发布支付热榜事件） | 登录（模拟支付回调） |
| GET | `/blog/hot`、`/blog/{id}`、`/blog/likes/{id}` | 热门博客、详情、点赞榜 | 放行 |
| PUT | `/blog/like/{id}`、POST `/blog` | 点赞/取消、发布探店 | 登录 |
| GET | `/blog/of/follow` | 关注用户 Feed 流滚动分页 | 登录 |
| GET / POST | `/voucher/list/{shopId}`、`/voucher/seckill` | 优惠券列表、新增秒杀券 | 放行（演示） |

## 关键设计说明

### 1. 多级缓存与一致性

- **读链路**：Caffeine L1（逻辑过期 30s）→ Redis L2（逻辑过期 30 分钟，`RedisData` 包装）→ DB。
- **防穿透**：DB 不存在时写入空字符串占位（2 分钟）；重建拿到空值时也写占位，避免把 `null` 写进逻辑过期对象导致后续 NPE。
- **防击穿**：逻辑过期命中后返回旧值，仅抢到 `lock:shop:{id}` 的线程提交异步重建；修复了「释放锁误删缓存 key 导致锁只能等 10s 过期」的问题。
- **写一致性**：商铺更新提交后，本机 L1 立即失效 → `asyncSend` 广播 `cache-delete-topic`（`onException` 降级直接删本机 Redis）→ 各节点消费者失效 L1 并删 Redis（失败抛异常由 MQ 重试）→ 延迟 500ms 再删一次 Redis（延迟双删）。

### 2. 秒杀链路：零超卖、零丢单

- `seckill.lua` 原子完成：库存校验、重复下单校验（优先于库存校验）、扣库存、记录下单用户、`XADD stream.orders` 写入 Outbox，并显式 `return 0`（避免把 XADD 返回的消息 ID 当结果）。
- 请求线程只做 Lua 预占并返回订单号，不再同步发 MQ，消除“已扣库存但 MQ 发送失败”的丢单窗口。
- `SeckillOutboxRelay` 以消费者组读取 Stream，`convertAndSend` 成功才 `XACK`；失败消息留 pending-list 下一轮重试；识别 `NOGROUP`（Stream 被删除/flush）自动重建消费者组并从 0 重放。
- 消费端 `handleSeckillOrder` 在事务内完成：订单号已存在 / 用户已购则幂等忽略 → DB 库存 CAS 扣减（`stock > 0`）→ 保存未支付订单；库存不足则执行 `seckill_rollback.lua` 归还 Redis 预占；`uk_user_voucher` 唯一索引兜底并发。
- 超时关单：延迟消息按支付超时自动映射 RocketMQ 延迟级别（默认 15 分钟 → 20 分钟档），并由 `@Scheduled` 的 DB 扫描（默认 60s、每批 200）兜底。
- 支付与关单互斥：`payCallback` 条件 `status=1 AND expire_time > now`；`closeTimeoutOrder` 条件 `status=1 AND expire_time <= now`，关单成功才回补库存，并用 `seckill_release.lua` 释放 Redis 库存与用户购买标记。

### 3. 商家热榜

- 事件：浏览 `view:{uuid}`、下单 `order:{orderId}`、支付 `pay:{orderId}`，统一经 `asyncSend` 投递 `shop-hot-event-topic`，发送异常只记日志不影响主流程。
- 消费：`hot:dedupe:{eventId}` SETNX 去重；事件落 DB 副本 `tb_shop_hot_event`；Redis 1 分钟分桶统计 PV / 下单 / 支付（ZSET）与 UV（SET 按 userId）。
- 快照：默认每 30s 聚合 5 个活跃桶（PV 求和、UV 跨桶并集），按加权热度排序后使用临时 key + `RENAME` 原子替换快照（`hot:rank:data` / `hot:rank:zset` / `hot:rank:time`）。
- 查询：`GET /shop/hot/rank` 读 Redis 快照；快照不存在时触发重建；Redis 窗口数据丢失时自动回源 `tb_shop_hot_event` 按窗口重算，保证可恢复。权重与窗口可通过 `hmdp.hot.*` 配置。

### 4. 限流

`@RateLimiter(key, windowSeconds, count, dimension)` 通过 AOP + `sliding_window.lua` 实现滑动窗口限流；`dimension` 支持 `global / ip / user`，IP 取 `X-Forwarded-For` 第一段或 `remoteAddr`。超限返回 `Result.fail("操作过于频繁，请稍后再试")`。

## 测试

共 14 个测试类、**74 个用例**（均通过）：

```bash
mvn test -Dtest='ApplicationConfigTest,CacheClientTest,ShopLocalCacheTest,ShopCacheInvalidatorTest,CacheDeleteListenerTest,ShopServiceImplCacheTest,VoucherOrderSeckillTest,SeckillOutboxRelayTest,SeckillVoucherListenerTest,SeckillLuaRedisTest,OrderLifecycleIntegrationTest,ShopHotRankIntegrationTest,ShopHotRankServiceTest,ShopHotEventListenerTest'
# Tests run: 74, Failures: 0, Errors: 0, Skipped: 0
```

- 纯单元测试（Mockito）：缓存穿透/击穿重建/失效广播、秒杀结果码与幂等落库、Outbox 中继（投递失败重试、NOGROUP 重建）、热榜事件去重与发布、配置绑定校验。
- 集成测试（`@ActiveProfiles("test")`）：H2 内存库（`src/test/resources/schema-test.sql`）+ 本地 Redis（6379），排除 RocketMQ 自动配置并 mock MQ/Redisson；覆盖订单条件更新与并发互斥、DB 扫描、热榜窗口聚合/快照/DB 重建。
- `SeckillLuaRedisTest`：真实 Redis 上 40 线程并发抢 5 库存，验证不超卖且 Outbox 消息数一致；本地 Redis 未启动时自动跳过。
- 仓库原有 3 个依赖真实 MySQL/RocketMQ 环境的测试（`HmDianPingApplicationTests`、`ShopCacheTest`、`VoucherOrderControllerTest`）未纳入上述命令，按需在联调环境运行。

## 压测

压测套件在 [`loadtest/`](loadtest/README.md)，包含 JMeter 5.6 计划、数据准备与结果解析脚本。三阶段串行：

| 接口 | 并发 × 请求 | 业务成功 | 吞吐（峰值） | P50 / P95 / P99 |
|---|---|---|---|---|
| `GET /shop/1` | 32 × 6400 | 6400/6400 | 1172.6/s（1436/s） | 13 / 33 / 42 ms |
| `GET /shop/hot/rank` | 32 × 6400 | 6400/6400 | 2080.6/s（2163/s） | 1 / 1 / 2 ms |
| `POST /voucher-order/seckill/888` | 150 × 1500 | 100 成功 + 1400 预期拒绝 | 782.1/s（775/s） | 4 / 9 / 13 ms |

秒杀落库核对：100 单、100 个不同用户、全部未支付；DB 与 Redis 库存均为 0，Outbox pending 0——无超卖、无丢单。

压测注意事项：

- 数据来自**单机同机压测**（JMeter、应用、MySQL、Redis、RocketMQ 同机），用于验证链路与相对趋势，不代表生产容量；正式容量评估需独立压测机与资源监控。
- `GET /shop/{id}` 按 IP 限流 20 次/秒，压测计划为每个请求随机设置 `X-Forwarded-For` 模拟多客户端，否则大量请求会被限流（HTTP 200 但业务失败）；生产环境应只信任可信网关写入的该请求头。
- 记录数据前先预热（冷启动 JIT 会显著抬高峰值延迟，实测首轮秒杀 P99 约 175ms，预热后 13ms）。
- 压测过程中发现并修复了 Outbox 消费者组丢失（NOGROUP）后中继不恢复的问题（见 `SeckillOutboxRelay` 与对应单测）。

## 已知限制与后续可优化

- 热榜事件为旁路统计，MQ 不可用时只记日志不补录，极端情况下会少计；可增加本地重试/事件落库补偿。
- 登录态、限流计数等强依赖单机 Redis；生产可考虑 Redis Cluster / 限流下沉网关。
- 秒杀高并发下瓶颈在同机资源与「限流 Lua + 秒杀 Lua」两次脚本调用，可合并脚本或把限流前置到网关。
- 尚未接入 Micrometer/Prometheus 指标与链路追踪；后续可补充压测时的 JVM/GC/连接池监控与阶梯并发拐点测试。
