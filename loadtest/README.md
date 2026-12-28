# Loadtest

CommunityHub 压测脚本（JMeter 5.6+）。用于验证三接口的吞吐/延迟，以及秒杀「零超卖、零丢单」的业务一致性。

## 场景

| Thread Group | 接口 | 并发 | 次数 | 说明 |
|---|---|---|---|---|
| TG1 | `GET /shop/1` | 32 | 200/线程（6400） | 商铺详情，走 L1 Caffeine + Redis 逻辑过期缓存 + 限流 Lua + 异步热榜事件；每个请求带随机 `X-Forwarded-For` 模拟不同客户端 IP |
| TG2 | `GET /shop/hot/rank?limit=10` | 32 | 200/线程（6400） | 读 Redis 热榜快照 |
| TG3 | `POST /voucher-order/seckill/888` | 150 | 10/线程（1500） | token 取自 `tokens.csv`（300 个用户 × 5 行），CSV 参数化 |

三个阶段在 Test Plan 中串行执行；每个请求都带 **Groovy JSR223 业务断言**：

- `success=true` 且（秒杀接口）存在 `data` 订单号 → 在 JTL 的 `responseMessage` 记 `BIZ_SUCCESS`；
- 业务返回 `success=false` 且 `errorMsg` 属于预期拒绝（`库存不足` / `不能重复下单` / `操作过于频繁，请稍后再试` / `秒杀券不存在`）→ 把 `errorMsg` 写入 JTL 的 `responseMessage`，样本仍算通过（`parse_result.py` 汇总各业务结果数量）；
- 非 JSON、缺少 `success` 字段、或非预期业务失败 → JMeter 记为失败。

## 0. 前置条件

- 本地或测试环境已启动 MySQL / Redis / RocketMQ，并且应用以 `--hmdp.rate-limit.trust-forwarded-for=true` 运行在 `127.0.0.1:8081`（TG1 使用随机 `X-Forwarded-For` 模拟多客户端 IP；应用默认不信任该请求头，不开启会全部按 `127.0.0.1` 限流）。
- 已执行数据库脚本 `src/main/resources/db/hmdp.sql` 与 `src/main/resources/db/migration/` 下的迁移脚本。
- 索引/库存等初始数据由下一步准备脚本写入（不会影响其他优惠券）。

## 1. 准备压测数据

```bash
python loadtest/prepare_data.py \
  --mysql-bin mysql --mysql-port 3306 --mysql-user root --mysql-password "" --db dingping \
  --redis-host 127.0.0.1 --redis-port 6379 \
  --voucher 888 --stock 100 --users 300 --repeat 5 --out loadtest/tokens.csv
```

脚本会：
- 确保秒杀券 `888` 存在并把 `tb_seckill_voucher.stock` 重置为 100（同时清空该券历史订单、热榜事件）；
- 清理 Redis 中 `hot:*`、`seckill:order:888`，写入 `seckill:stock:888=100`（不会删除 `stream.orders`，避免连带删除 RocketMQ 中继的消费者组）；
- 写入 300 个登录 token（`login:token:loadtoken0001` ~ `0300`）；
- 预热 14 家商铺的 `cache:shop:{id}` 逻辑过期缓存；
- 生成 `tokens.csv`（300 × 5 = 1500 行，无表头）。

## 2. 运行 JMeter（非 GUI）

在仓库根目录执行（`jmeter` 需在 PATH 中，或写完整路径）：

```bash
jmeter -n -t loadtest/communityhub.jmx -l loadtest/result.jtl -e -o loadtest/report \
  -Jtokens.csv=loadtest/tokens.csv
```

- `-n` 非 GUI；`-l` 保存 JTL；`-e -o` 生成 HTML 报告（`loadtest/report/index.html`）。
- `tokens.csv` 默认路径为 `loadtest/tokens.csv`，可用 `-Jtokens.csv=...` 覆盖。

## 3. 解析结果

```bash
python loadtest/parse_result.py loadtest/result.jtl
```

输出每个接口的样本数、JMeter 错误率、HTTP 状态分布、时长、吞吐、峰值、平均并发、min/p50/p90/p95/p99/max 延迟，以及业务结果分布（`BIZ_SUCCESS` / `库存不足` / `不能重复下单` / `操作过于频繁`）。

## 4. 业务一致性核对（秒杀）

```sql
SELECT COUNT(*) AS orders, COUNT(DISTINCT user_id) AS users, SUM(status = 1) AS unpaid
FROM tb_voucher_order WHERE voucher_id = 888;
SELECT stock FROM tb_seckill_voucher WHERE voucher_id = 888;
```

```bash
redis-cli GET seckill:stock:888        # 期望 0
redis-cli XPENDING stream.orders seckill-order-relay   # 期望 pending 0
```

期望：`orders = stock 初始值 = 100`、`users = 100`、`unpaid = 100`、`stock = 0`；HTTP 全部 200，业务结果中 `BIZ_SUCCESS = 100`，其余为 `库存不足` / `不能重复下单` 等预期拒绝。

## 注意事项

- 单机同机压测（JMeter 与被测服务、MySQL、Redis、RocketMQ 在同一台机器）时，客户端/资源竞争会拉低绝对吞吐，适合看前后对比与稳定性；正式容量评估请将压测机独立部署，并配合 CPU/GC/连接池/慢查询监控。
- `GET /shop/{id}` 的限流维度是 IP（20 次/秒/IP）。TG1 为每个请求随机生成 `X-Forwarded-For` 模拟不同客户端 IP，否则单 IP 压测时几乎全部请求会被限流返回「操作过于频繁，请稍后再试」，测不到缓存/下游服务真实性能。应用默认 `hmdp.rate-limit.trust-forwarded-for=false`（不信任该头、按 `remoteAddr` 限流），压测时必须显式加 `--hmdp.rate-limit.trust-forwarded-for=true` 启动应用；生产环境只有在可信网关之后才可开启。
- **先预热再记录数据**：JVM 冷启动/JIT 编译和连接池初始化会显著抬高尾部延迟（实测同一计划首次运行秒杀 P99 约 175ms，预热后约 19ms）。正式采集前建议先低负载或完整跑一轮预热，再执行 `prepare_data.py` 重置数据后正式压测。
- Test Plan 中线程 ramp-up 分别 3s / 3s / 2s，报告里的总吞吐包含爬坡阶段，峰值按 1s 窗口统计。
- 压测产生的 `result.jtl`、`report/` 已在 `.gitignore` 中忽略。
