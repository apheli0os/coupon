# 优惠券 & 秒杀平台（mall-coupon-platform）

Java 17 多模块商城项目，覆盖领券、秒杀、普通购买、用券、支付和退款。领取请求可以持久登记原券号，购买独立受理，确认支付时核对券号和最终金额。使用原请求键恢复领取或购买结果。[交易服务与受理模式](docs/交易服务与受理模式.md) · [数据库升级](docs/已有数据库升级与续跑.md)

**历史 SQL 受理压测。** 数字仅适用于原测试构建，不能直接推算当前带券支付吞吐。 单主机、单热门活动，开启保护的 30 秒阶梯中，200 QPS 的 6,000 笔全部受理，受理 P99 为 20 ms，订单可见 P99 为 202 ms。升至 300 QPS，9,000 次到达中有 523 次被网关拒绝。500 QPS 三轮的受理率为 43.30%～56.25%，成功受理样本的可见 P99 为 306～657 ms。旧版 Redis 预占协议曾在 900 QPS 档全部受理。[原测试记录](perf/chain/runs/capacity-9c5790f75948430abf0b9fd6f19ebad6.json) · [历史构建](perf/chain/capacity-failover-results.json)

默认使用 `redis-sharded`。启用 `sql-durable` 或 `redis-kafka-durable` 前，请核对服务配置、消息副本和迁移条件。现有 Kubernetes 部署入口支持 `redis-sharded` 和 `sql-durable`。

> **MQ 选型变更说明**：项目最初用 RocketMQ 事务消息，本机压测时 Broker 被 OOM Kill（`OOMKilled=true`），导致事务半消息超时；此前误判为「WSL2 网络兼容性问题」。现已整体切换到 Kafka，用「Redis Token + 幂等消费 + 定时对账」替代事务消息，并用定时扫描替代延迟消息关单。详见 `perf/README.md` 第 6 节。

---

## 1. 技术栈

| 层次 | 选型 | 用途 |
| --- | --- | --- |
| 语言/框架 | Java 17、Spring Boot 3.2、Spring Cloud 2023 | 基础框架 |
| 接入层 | Spring Cloud Gateway | 统一鉴权、令牌桶限流、路由、CORS |
| 微服务治理 | Spring Cloud Alibaba Nacos | 服务注册发现、配置中心 |
| 流量治理 | Sentinel + Gateway RateLimiter | 网关与服务双层限流 |
| 远程调用 | OpenFeign + Resilience4j | 服务间调用与降级 |
| 数据层 | MySQL 8、MyBatis-Plus、Flyway、ShardingSphere 5.5 | 持久化、数据库版本管理、2 库×4 表分片 |
| 缓存/并发 | Redis 7、Redisson、Lua、Caffeine | 多级缓存、领券预占、秒杀库存投影、分布式锁 |
| 消息队列 | Kafka 3.7（KRaft） | 削峰、异步落库、Token 幂等、死信队列、定时关单 |
| 可观测性 | Actuator + Prometheus + Grafana + Alertmanager | 业务指标、health/liveness/readiness、Dashboard、告警分级路由 |
| 前端 | Vue 3 + TypeScript + Vite + Element Plus | 运营管理台（券模板/领券/秒杀/订单/监控中心） |
| 接口文档 | Springdoc OpenAPI 3 | Swagger UI |
| 基础设施 | Docker Compose、Kubernetes | 本地 demo、HA 验证与生产编排 |

## 2. 模块划分

```
mall-coupon-platform
├── mall-gateway             网关        :8080  JWT 鉴权、限流、路由、跨域
├── mall-common              公共模块          统一响应/异常、JWT、上下文、多级缓存、Lua、雪花ID、指标、MQ 消息体
├── mall-coupon-service      优惠券服务  :8081  券模板、领券（Kafka 异步落库）、核销、过期
├── mall-seckill-service     秒杀服务    :8082  活动发布、MySQL 抢购回执与库存、Redis 库存投影、Kafka 投递
└── mall-order-service       订单服务    :8083  Kafka 消费落单、幂等、定时关单、死信兜底
```

每个服务**独立 schema**（`mall_coupon` / `mall_seckill` / `mall_order`），符合微服务数据私有权原则。

## 3. 核心链路

### 3.1 优惠券领取

新接口用 `Idempotency-Key` 登记领取，服务将签发流水与领取资格关联，按用户分片写入钱包。收到 `PENDING` 后用原键查询到账状态。下图说明兼容旧接口的投递路径。

```mermaid
sequenceDiagram
    participant U as 用户
    participant C as coupon-service
    participant R as Redis(Lua)
    participant MQ as Kafka
    participant D as MySQL

    U->>C: POST /api/coupon/claim/{templateId}
    C->>C: Sentinel 限流 + 时间窗校验
    C->>R: 校验与预扣，保存领取快照及到期索引
    R-->>C: {code, 剩余库存}
    alt 预扣成功
        C->>R: 标记开始投递
        C->>MQ: 以领取 ID 发送消息
        MQ-->>C: 记录落盘
        C-->>U: 领取成功（异步落库）
        MQ->>D: CouponClaimConsumer 批量 INSERT IGNORE + 累加 received
    else 发送未获确认
        C->>R: 检查消费者认领状态，仲裁是否归还
        C-->>U: 根据仲裁结果应答
    end
```

**为什么用 Lua？** 「查库存 → 判断 → 扣减」如果在客户端分多条命令执行，并发下必然超发。Lua 在 Redis 内原子执行，是单机/单 slot 内防超发的标准解法。

**旧接口受理后为什么还要查领取状态？** 接口可以在 Kafka 确认后返回。用户券要等消费者或恢复任务写入数据库后才能查询。发送超时时，若消费者已经认领，仍按同一个券 ID 完成；若能够确认无人认领，生产者才归还名额。消费者按主键去重，模板的已领数只增加实际新增的行数。[普通领券故障恢复](docs/普通领券故障恢复.md)

### 3.2 秒杀抢购（SQL 持久受理示例）

```mermaid
sequenceDiagram
    participant U as 买家
    participant S as 秒杀服务
    participant A as 受理库
    participant R as Redis
    participant K as Kafka
    participant O as 订单服务
    U->>S: POST buy，带 Idempotency-Key
    S->>A: 查原回执，锁库存，登记回执与扣减
    S->>R: Lua 校验并推进版本及 16 桶投影
    S->>A: 提交事务
    S-->>U: 原订单号
    S->>A: 投递任务领取到期回执
    S->>K: 按原订单号发送建单消息
    K->>O: 幂等写订单及待发事件标记
    O->>K: 发送已建单事件
    K->>S: 更新销量贡献，确认建单
```

1. **受理。** 同一活动、用户和幂等键重试返回原订单号。持有库存行锁时检查活动、用户资格和余量，保存回执。Redis 版本或库存桶不匹配时，本次 SQL 变更回滚，活动进入核账流程。取消后重新购买使用新键。
2. **投递。** SQL 提交后即可返回受理。投递任务领取带租约的回执，向 `seckill-admission-v2` 发送消息。收到 Kafka 确认后还需等待订单库提交及创建事件，租约到期可按原号重投。
3. **可见与取消。** 订单详情按登录用户定位分片，用户凭原号查询。15 分钟仍未支付时，关单、库存归还和券解锁各有幂等依据。用户可在订单页看到库存是否已经归还。

升级早期 Redis 预占活动要先排空旧生产者、核对持有者和原订单，再迁移受理账本。升级单库和分片库的步骤可分别复现。[协议与恢复](docs/秒杀回执故障恢复.md) · [已有数据库升级](docs/已有数据库升级与续跑.md) · [滚动升级演练](docs/交易链路滚动升级.md)

### 3.3 Hash Tag 与 Redis Cluster

所有同一业务实体的 key 都带 `{id}` hash tag，例如：

```
seckill:{2001}:stock
seckill:{2001}:users
seckill:{2001}:status
```

这些 key 位于同一 Redis Cluster slot，Lua 可以原子核对同一活动的状态。一个热门活动的 16 个桶仍由一个主节点服务，不同活动的 hash tag 可以落到不同节点。

## 4. 本地快速启动

### 4.0 一键启停脚本（推荐）

Windows（PowerShell）与 Linux/macOS 均提供了一键脚本，自动完成「启动 Docker 中间件 → 等待端口就绪 → 缺包自动编译 → 启动 4 个微服务 → 等待 `/actuator/health` 变绿」：

```powershell
# Windows PowerShell
.\scripts\mall.ps1 start             # 一键启动（默认 dev profile）
.\scripts\mall.ps1 status            # 查看微服务与中间件状态
.\scripts\mall.ps1 logs gateway      # 实时查看日志（coupon/seckill/order/gateway）
.\scripts\mall.ps1 stop              # 一键停止（加 -Clean 清空数据卷）
```

```bash
# Linux / macOS
./scripts/mall.sh start
./scripts/mall.sh status
./scripts/mall.sh stop
```

### 4.1 手动启动中间件

```bash
docker compose up -d
docker compose ps   # 确认 MySQL/Redis/Kafka/Nacos/Sentinel 健康
```

> **验证高可用**时，用 `docker compose -f docker-compose-ha.yml up -d` 启动 MySQL 主从、Redis 哨兵及 Kafka 三副本，再给应用设置 `--spring.profiles.active=ha`。给网关与三个服务注入同一份随机 `JWT_SECRET`，再向三个业务服务分发独立的共享密钥 `MALL_INTERNAL_KEY`。缺少所需密钥或沿用公开演示值时，应用会在启动阶段报错。[部署与故障转移验证](docs/HA部署与故障转移验证.md)

MySQL 首次启动会自动执行 `sql/init.sql`，示例数据：

- 券模板 `1001`（新人满100减20）、`1002`（全场9折）
- 秒杀活动 `2001`（iPhone 限量秒杀，库存 100）

### 4.2 编译打包

```bash
mvn clean package -DskipTests
```

### 4.3 启动网关和三个业务服务

在 IDE 中分别运行（或 `java -jar`）：

```
com.mall.gateway.GatewayApplication             :8080
com.mall.coupon.CouponServiceApplication        :8081
com.mall.seckill.SeckillServiceApplication      :8082
com.mall.order.OrderServiceApplication          :8083
```

生产环境只暴露网关 8080，业务服务端口不对外。上面的 curl 示例直连业务服务便于调试；走网关时把端口换成 8080 并携带 JWT。

> 不启动 Nacos/Sentinel 也能跑：`fail-fast: false`，只会有连接告警。

### 4.4 联调步骤

> 本机联调使用 `--spring.profiles.active=dev`。项目只在显式的 `local`/`dev` 环境提供演示登录和默认签名密钥。启动服务前设置独立的 `MALL_DEMO_ADMIN_KEY`，并在下方命令所在终端设置相同值。对外部署须为四个进程配置同一份随机 `JWT_SECRET`，三个业务服务另需共享随机 `MALL_INTERNAL_KEY`。

```bash
# 1. 获取管理员与普通用户 token（创建/发布模板与活动需要 ADMIN 角色）
ADMIN_TOKEN=$(curl -s -H "X-Demo-Admin-Key: $MALL_DEMO_ADMIN_KEY" "http://localhost:8081/api/auth/token?userId=1&role=ADMIN" | sed -E 's/.*"data":"([^"]+)".*/\1/')
ADMIN_AUTH="Authorization: Bearer $ADMIN_TOKEN"

TOKEN=$(curl -s "http://localhost:8081/api/auth/token?userId=1001" | sed -E 's/.*"data":"([^"]+)".*/\1/')
AUTH="Authorization: Bearer $TOKEN"

# 2. 发布券活动（管理员预热 Redis 库存）
curl -X POST -H "$ADMIN_AUTH" http://localhost:8081/api/coupon/templates/1001/publish

# 3. 领券
curl -X POST -H "$AUTH" http://localhost:8081/api/coupon/claim/1001

# 4. 查看我的券
curl -H "$AUTH" http://localhost:8081/api/coupon/my

# 5. 发布秒杀活动（管理员）
curl -X POST -H "$ADMIN_AUTH" http://localhost:8082/api/seckill/activities/2001/publish

# 6. 抢购
curl -X POST -H "$AUTH" -H 'Idempotency-Key: demo-buy-001' http://localhost:8082/api/seckill/2001/buy

# 7. 轮询抢购结果（等待 MQ 异步落单）
curl -H "$AUTH" "http://localhost:8082/api/seckill/result?activityId=2001"

# 8. 支付订单
curl -X POST -H "$AUTH" http://localhost:8083/api/orders/<orderId>/pay
```

Swagger UI：<http://localhost:8081/swagger-ui.html>（8082/8083 同理）

## 5. 主要接口

| 服务 | 方法 | 路径 | 说明 |
| --- | --- | --- | --- |
| coupon | POST | `/api/coupon/templates` | 创建券模板 |
| coupon | POST | `/api/coupon/templates/{id}/publish` | 发布并预热库存 |
| coupon | POST | `/api/coupon/claim/{templateId}` | 兼容旧版领取 |
| coupon | POST | `/api/coupon/claim/{templateId}/requests` | 幂等登记领取 |
| coupon | GET | `/api/coupon/claim/{templateId}/receipt` | 查询领取回执 |
| coupon | POST | `/api/coupon/claim/{templateId}/expedite?orderId={orderId}` | 加速确认原有领券资格 |
| coupon | POST | `/api/coupon/templates/{id}/stock-operations` | 增发库存或按原键重查 |
| coupon | GET | `/api/coupon/my` | 我的优惠券 |
| coupon | POST | `/api/coupon/use` | 核销优惠券 |
| seckill | POST | `/api/seckill/activities` | 创建秒杀活动 |
| seckill | POST | `/api/seckill/activities/{id}/publish` | 发布活动 |
| seckill | POST | `/api/seckill/{activityId}/buy` | 抢购 |
| seckill | GET | `/api/seckill/{activityId}/receipt` | 按购买请求键恢复订单号 |
| seckill | GET | `/api/seckill/result?activityId=` | 查询抢购结果 |
| order | GET | `/api/orders` | 我的订单，按状态筛选和游标分页 |
| order | GET | `/api/orders/admin` | 管理员查询全站订单，按状态筛选和游标分页 |
| order | GET | `/api/orders/{orderId}` | 订单详情 |
| order | POST | `/api/orders/{orderId}/pay` | 支付 |
| order | POST | `/api/orders/{orderId}/apply-coupon` | 绑定所选优惠券 |
| order | POST | `/api/orders/{orderId}/pay-confirmed` | 按确认的券号和金额支付 |
| order | POST | `/api/orders/{orderId}/cancel` | 取消 |

## 6. 一致性、容量与故障恢复

- **库存和消息。** 结合所选受理模式核对库存、消息、订单和领取回执。订单事务保存待发事件，消费重试按原订单号核验归属。详见[分片、提交和重放](docs/交易服务与受理模式.md)。
- **分片。** 按 `user_id` 分两库八表。实测用户 13 的查单、支付行锁、支付、用券和取消均落在同一物理表。管理员导出和订单发件箱则需遍历各片。[路由与回切](docs/订单扩分片与回切.md)
- **流量保护。** 网关按用户限流，并按时延和积压反馈调整抢购并发；服务层使用 Sentinel。评估容量时同时看请求数、成功回执率、受理与可见 P99、窗口内落库数。[逐档原始数据](perf/chain/runs/capacity-9c5790f75948430abf0b9fd6f19ebad6.json)
- **故障恢复。** 单主机 100 QPS 演练中强停一个订单实例，294 ms 时已从原网关读到旧订单，45.316 秒时幸存消费者持有全部分区。3,694 个成功回执均有订单，期间 4,489 次抢购返回 503。另一次 MySQL 三节点实验中，已预热 Hikari 池在原 Router 地址恢复写入用了 9.451 秒。[订单接管](perf/chain/runs/ha-69081a5cb66c4a67b903ab040c474bcd.json) · [MySQL 自动选主](docs/MySQL自动选主与客户端恢复.md)
- **支付与对账。** 本地模拟渠道独立提交扣款或退款，订单服务处理通知，按订单核对渠道与商户两份账本。真实商户联调和多主机灾难恢复需要相应的外部环境。[模拟支付与退款](docs/模拟支付与退款.md)
- **工程验证。** 先用 `python -B scripts/verify_changed.py --plan` 查看变更对应的检查，再运行同一命令并省略 `--plan`。本机复用输入一致的成功结果，`--fresh` 可强制重跑。发布脚本在提交前检查主线保护和候选内容，`-FullLocal` 保留完整离线验收。合并前由 [GitHub Actions](.github/workflows/ci.yml) 对当前版本执行全量单测、静态分析、覆盖率、TLA+、真实容器、前端、脚本和密钥检查。本仓库所有者发布到主线的 PR 在六项检查通过后默认自动合并，其他高风险来源保留人工审批。详见[验证流程](docs/verification.md)。

### 6.1 启用分库分表

启动前在当前会话配置三个业务服务共享的 `MALL_INTERNAL_KEY` 和用户认证所需的 `JWT_SECRET`。[密钥准备](docs/HA部署与故障转移验证.md)

```bash
# 1. 初始化分片库表
mysql -uroot -p < sql/sharding-init.sql

# 2. 启动服务时激活 sharding profile
java -jar mall-coupon-service.jar --spring.profiles.active=sharding
java -jar mall-order-service.jar --spring.profiles.active=sharding

# 分片规则见各服务的 sharding.yaml（ds${0..1}.table_${0..3}）
```

订单列表默认每页 20 条，响应中的 `nextCursor` 用于继续读取同一筛选条件下的下一页。已有的非 Flyway 订单库和分片表可执行 `sql/migration-v5.sql` 补齐全站订单查询索引。由 Flyway 管理的单库会自动执行订单服务的 V3 迁移。游标分页谓词在 MySQL 8.0 二级索引主键扩展下的执行计划实测对比见 `docs/游标分页SQL执行计划对比.md`。

库存回补与优惠券对账的复合索引随新建库初始化。存量库按实际布局执行手工 V8，或在各服务独立管理的单库中应用订单 Flyway V9 和券 Flyway V6。[升级与撤回步骤](docs/已有数据库升级与续跑.md#库存回补与优惠券对账索引)

### 6.2 可观测性

各服务（含网关）均暴露 `/actuator/prometheus`（网关依然关闭 `/actuator/gateway` 防无鉴权改路由）。**本地一键启动监控栈**：Windows 执行 `.\scripts\monitor.ps1 start`（Linux/macOS 执行 `./scripts/monitor.sh start` 或 `docker compose -f docker-compose-monitoring.yml up -d`），包含 Prometheus :9090、Alertmanager :9093、Grafana :3000（admin/admin）、Redis/Kafka exporter；Dashboard 12 个面板（服务健康/QPS/P99/5xx/JVM/GC/业务指标/Kafka 积压/ISR）通过 provisioning 自动加载。K8s 环境按 `k8s/prometheus-config.yaml` 配 Pod 发现，告警见 `k8s/alerts.yml`。详见 `docs/监控编排使用说明.md`。

前端管理台在 `web/`（Vue 3 + Vite + Element Plus），`cd web && npm install && npm run dev` 后访问 :5173，提供券模板/领券/秒杀/订单/监控中心界面，详见 `web/README.md`。

## 7. 目录说明

```
sql/init.sql                建库建表 + 演示数据（Docker initdb.d 方式）
sql/sharding-init.sql       分库分表初始化（2 库×4 表）
db/migration/               Flyway 迁移脚本（在各服务 resources 下，按 schema 拆分）
config/checkstyle/          Checkstyle 规则
.github/workflows/ci.yml    GitHub Actions CI 模板（参考）
sql/kafka-migration.sql     RocketMQ→Kafka 增量迁移（seckill_order.stock_bucket）
docker-compose.yml          本地单机 demo 中间件（Kafka 单节点 KRaft）
docker-compose-ha.yml       本地 HA 验证：MySQL 主从 + Redis 哨兵 + Kafka 3 broker
docker-compose-monitoring.yml     可观测性栈：Prometheus/Alertmanager/Grafana/Redis+Kafka exporter
web/                        Vue 3 管理台前端（npm run dev / build）
docker-compose-nacos-cluster.yml   Nacos 3 节点集群（云环境用）
docker-compose-redis-cluster.yml   Redis 3 主 3 从 Cluster（云环境用）
build-images.sh / Dockerfile*     业务镜像构建（多阶段 + 复用 jar 两种）
k8s/                        生产编排：Deployment/Service/HPA/Ingress/Prometheus/告警/deploy.sh
monitoring/                 Prometheus 配置/告警规则 + Alertmanager 路由 + Grafana Dashboard 与 provisioning
perf/                       压测引擎、报告（24 份）与基准结果
docs/API示例.md             完整 curl 示例与压测命令
docs/HA部署与故障转移验证.md  HA 编排、故障转移实测、QPS 下降根因排查
docs/云服务器部署方案.md      云服务器选型、部署、压测、成本
docs/Kafka事务Exactly-Once说明.md  可选事务能力的使用与边界
docs/工程化配置说明.md      Flyway / Lint / CI 的使用方式
docs/监控编排使用说明.md    Prometheus/Grafana/Alertmanager 一键启动与抓取目标
web/README.md              管理台前端启动、功能与部署说明
```

## 8. 环境要求

- 本地 HA 验证：WSL2 建议 `memory=8GB`（`C:\Users\<你>\.wslconfig`）+ `swap=1GB` + `autoMemoryReclaim=gradual`。13 个容器在 6GB 下会 swap thrashing 导致磁盘打满、daemon 假死。
- 压测要在**内存充裕 + 服务预热**状态下做，否则数据失真（详见 HA 文档的 QPS 排查章节）。

---

> 本项目用于学习与工程参考。生产环境请务必替换默认 JWT 密钥、数据库密码，并按实际流量重新评估所有阈值。
