# API 示例与验证

中间件、网关和三个业务服务启动后，业务请求通过 `Authorization: Bearer <JWT>` 鉴权。网关在身份校验失败时返回 HTTP 401。直连业务服务时还应检查 JSON 响应的 `code`，未认证的业务异常可表现为 HTTP 200、业务码 401。

## 1. 公共：签发 Token（仅 `dev` / `local` profile 启用）

```bash
TOKEN=$(curl -s 'http://localhost:8080/api/auth/token?userId=1001&role=USER' | jq -r .data)
ADMIN_TOKEN=$(curl -s -H "X-Demo-Admin-Key: ${MALL_DEMO_ADMIN_KEY:?}" 'http://localhost:8080/api/auth/token?userId=1&role=ADMIN' | jq -r .data)
```

若跳过网关直连服务调试，可将上述地址中的 `:8080` 替换为 `:8081`。

## 2. 优惠券

### 2.1 创建模板（管理员）

```bash
curl -X POST http://localhost:8080/api/coupon/templates \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -d '{
    "name":"双11满200减50",
    "type":1,
    "discountValue":50.00,
    "threshold":200.00,
    "total":1000,
    "perUserLimit":2,
    "validDays":7,
    "startTime":"2026-01-01 00:00:00",
    "endTime":"2026-12-31 23:59:59"
  }'
```

### 2.2 发布（管理员，必须！否则 Redis 无库存）

```bash
curl -X POST http://localhost:8080/api/coupon/templates/{templateId}/publish \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

### 2.3 领取 / 查询 / 核销

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/coupon/claim/{templateId}
curl -H "Authorization: Bearer $TOKEN" 'http://localhost:8080/api/coupon/my?status=0'
curl -X POST -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/coupon/use \
  -H 'Content-Type: application/json' \
  -d '{"userCouponId":123,"orderId":"TEST-001","orderAmount":299.00}'
```

领券为 Kafka 异步落库，返回成功后券记录由消费者批量写入，紧接着查 `/my` 可能有秒级延迟。

**限领验证**：模板 `perUserLimit=2`，同一用户领 3 次，第 3 次应返回 `code=1005`「超出每人限领数量」。

**并发超领验证**：`total=10`、`perUserLimit=1`，10 个不同用户并发领取，Redis 与 DB 最终都应为 10，`received` 不应超过 `total`。

## 3. 秒杀

### 3.1 创建 / 发布（管理员）

```bash
curl -X POST http://localhost:8080/api/seckill/activities \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -d '{
    "name":"限量秒杀",
    "productCode":"SKU-2026-002",
    "productName":"测试商品",
    "seckillPrice":9.90,
    "originalPrice":99.00,
    "totalStock":100,
    "startTime":"2026-01-01 00:00:00",
    "endTime":"2026-12-31 23:59:59"
  }'

curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://localhost:8080/api/seckill/activities/{activityId}/publish
```

### 3.2 抢购 / 查询结果

```bash
BUY_KEY=$(uuidgen)
ORDER_ID=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: $BUY_KEY" http://localhost:8080/api/seckill/{activityId}/buy | jq -er 'select(.code == 0) | .data')
curl -H "Authorization: Bearer $TOKEN" "http://localhost:8080/api/seckill/result?activityId={activityId}&orderId=$ORDER_ID"

curl -H "Authorization: Bearer $TOKEN" "http://localhost:8080/api/seckill/result?activityId={activityId}"
```

用当前登录身份和抢购返回的订单号精确查询。省略订单号会按活动查历史订单，可能返回此前的取消单。

| 响应 | 页面如何处理 |
| --- | --- |
| `code=0` 且 `data.orderId` 匹配 | 展示订单。状态 0、1、2 分别是待支付、已支付、已取消。 |
| `code=0`，`data.receiptOrderId` 匹配并带 `releaseReason` | 结束轮询。`RESERVATION_EXPIRED` 表示超时未认领，`DISPATCH_UNCONFIRMED` 表示投递未确认且预占已释放。此时没有可支付的 `orderId`。 |
| `code=0`，两种结果都没有 | 暂未查到。仍可能正在建单，或正在归档释放原因。 |
| 非零业务码或网络失败 | 本次查询失败，保留原回执，恢复后重查。 |

抢购结果中 `orderStatus=2` 表示订单已经取消。`stockRestored=0` 表示库存归还仍待确认，此时页面保留原回执，继续查询同一订单。`stockRestored=1` 后，用户可以主动发起一笔新购买。查询只返回释放原因、或旧版本服务缺少归还字段时，客户端分别处理释放凭证与未知的归还状态。

如果首次响应丢失，用刚保存的 `BUY_KEY` 查回执或主动重发 POST。键允许 1～64 个英文字母、数字、点、下划线或连字符，作用域是当前用户和活动。保留期内同键命中返回原号，包括已取消订单。SQL 持久回执当前没有定时删除任务，Redis 暂扣的回执映射通常保留到活动结束后七天。取消并确认归还或收到该回执的释放结果后，再次购买要用新键。原购买仍有效时，用新键抢购会收到 `code=2005`。旧客户端可以省略该头。 [并发重试与取消后重购实测](../perf/chain/receipt-identity-results.json)

需要读取回执状态时，抢购和查回执都加 `receiptVersion=2`。省略该参数或传入 `1` 时返回字符串回执，其他版本返回 `code=400`。查回执必须携带 `Idempotency-Key`。

```bash
curl -i -X POST -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: $BUY_KEY" \
  "http://localhost:8080/api/seckill/{activityId}/buy?receiptVersion=2"
curl -i -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: $BUY_KEY" \
  "http://localhost:8080/api/seckill/{activityId}/receipt?receiptVersion=2"
```

| 回执 | POST /buy | GET /receipt |
| --- | --- | --- |
| `data: {"orderId":"9007199254740993","state":"PROVISIONAL"}` | HTTP 202，库存已暂扣，仍可能释放 | HTTP 200，原键已有暂扣回执，继续按精确订单号查结果 |
| `data: {"orderId":"9007199254740993","state":"DURABLY_ACCEPTED"}` | HTTP 200，SQL 权威受理记录已提交，订单由后台生成 | HTTP 200，从持久受理记录返回原号 |
| `code=0`，响应没有 `data` |  | HTTP 200，查询时两处均无可见的原键回执 |

旧版接口仍返回字符串回执号。滚动升级期间收到字符串时，客户端可以查询该回执对应的精确订单或释放结果，回执的持久状态仍未知。存储不可用又未从另一处取到原回执时，查询失败并继续保留原请求键。默认部署模式为 `redis-sharded`。使用 `sql-durable` 需为活动配置相应持久账本，并依据实际 MySQL 复制与接管能力判断故障恢复承诺。

`mall.seckill.success.total`（Prometheus 为 `mall_seckill_success_total`）是历史应用回执路径指标，覆盖 Redis 暂扣和 SQL 受理。持久受理数按权威账本的业务键独立去重计算。HTTP 200、202、历史指标和同键重试次数都不能替代账本计数。

用户活动列表可从 `GET /api/seckill/activities/page?activeOnly=true` 开始，每次最多 50 项，续页按响应中的游标传入 `beforeId`。管理界面省略 `activeOnly` 可分页查看全部状态。`GET /api/seckill/activities/counts` 给仪表盘提供汇总。已有库升级时在秒杀库运行 [V3 活动状态索引迁移](../mall-seckill-service/src/main/resources/db/migration/V3__activity_status_id.sql)。

旧客户端访问 `GET /api/seckill/activities` 仍可取得完整的 `data` 数组，按 `create_time DESC` 排列，同一创建时间内的顺序沿用数据库原有语义。活动的 19 位 ID 仍按字符串输出。此接口在 OpenAPI 标记为弃用，响应的 `Link` 头指向分页入口。整表排序、JSON 大小和客户端下载时间都随活动数增长，小程序或管理页面应读取需要的页数。

旧接口用一条 InnoDB 查询取得同一读视图，Connector/J 逐行读取，Jackson 将结果写入秒杀服务工作卷。服务器关闭游标并归还连接后才开始向 HTTP 客户端传送快照。同一实例最多同时处理两份完整列表，慢客户端会持有一个名额和一个文件。分页接口和计数接口均不建立临时文件。[Connector/J 流式结果集说明](https://dev.mysql.com/doc/connector-j/en/connector-j-reference-implementation-notes.html)

部署时用 `MALL_SECKILL_LEGACY_LIST_DIRECTORY` 指定可写工作卷的绝对路径，例如 `D:\mall-data\activity-lists`。省略时使用应用 JAR 的同级目录 `legacy-activity-lists`；从 Maven 的 `target/classes` 启动时使用模块的 `target/legacy-activity-lists`。从其他盘的终端启动同一个 JAR 仍写入 JAR 所在卷。常规和 HA Kubernetes 清单均为每个秒杀 Pod 挂载独立的磁盘 `emptyDir` 到 `/var/lib/mall-activity-lists`，上限 2 GiB，文件只用于本次下载。每个完整响应的文件上限由 `MALL_SECKILL_LEGACY_LIST_MAX_SIZE` 指定，默认 1 GiB，同时最多使用创建快照时文件系统超出预留空间部分的一半。`MALL_SECKILL_LEGACY_LIST_RESERVE_SPACE` 默认预留 1 GiB。达到额度或两个名额都被占用时，客户端收到业务码 2006，可切换到分页入口。成功、读取失败和下载断开都会关闭并删除对应临时文件。

本地隔离 MySQL 8.0.46 对旧查询给出的计划是 `Table scan on seckill_activity` 后按 `create_time DESC` 排序，传统 EXPLAIN 显示 `Using filesort`。在 20,000 条活动的独立实验里，数据库读取并返回全部 20,000 行，五次执行计划中顶层返回末行的耗时中位数为 13.2 ms。这个数不含 JSON 序列化和下载。CI 另在已有数据上加入 256 条活动，设三个相同时间组。HTTP 用例读回 261 项，核验了完整数组、19 位 ID、逐行读取、下载前归还连接和文件清理。可用下列命令复测，查询计划写入 `mall-seckill-service/target/failsafe-reports/legacy-activity-list-plan.txt`。[两万行执行计划](../perf/mysql-acceptance-2026-11-29.md) · [HTTP 实库用例日志](https://github.com/apheli0os/coupon/actions/runs/46398533584/job/141778655893)

```powershell
mvn -B -pl mall-seckill-service -am "-Dskip.ut=true" "-Dit.test=SeckillSoldIntegrationIT#legacyActivityHttpListStreamsMysqlAndReleasesTheConnectionBeforeDownload" "-Dfailsafe.failIfNoSpecifiedTests=false" verify
```

**超卖验证**。给新活动 100 件，500 个不同用户各抢一次。限流可能让合格请求少于 100，单看成功数不能判断守恒。等队列、预占及取消补偿追平，核对实际受理和订单，并确认有效订单件数加所有桶的余量等于 100。

### 3.3 简单并发脚本

```bash
for i in $(seq 1 200); do
  (
    u_token=$(curl -s "http://localhost:8080/api/auth/token?userId=$i&role=USER" | jq -r .data)
    curl -s -o /dev/null -X POST \
      -H "Authorization: Bearer $u_token" \
      "http://localhost:8080/api/seckill/2001/buy"
  ) &
done
wait
redis-cli MGET seckill:\{2001\}:stock:{0..15}
mysql -h127.0.0.1 -uroot -proot123456 -e \
  'SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=2001;'
```

## 4. 订单

```bash
curl -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/orders
curl -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:8080/api/orders/admin
curl -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/orders/{orderId}
curl -X POST -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/orders/{orderId}/pay
curl -X POST -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/orders/{orderId}/cancel
```

## 5. 控制台

| 组件 | 地址 | 账号 |
| --- | --- | --- |
| Swagger UI（coupon） | <http://localhost:8081/swagger-ui.html> | - |
| Swagger UI（seckill） | <http://localhost:8082/swagger-ui.html> | - |
| Swagger UI（order） | <http://localhost:8083/swagger-ui.html> | - |
| Nacos | <http://localhost:8848/nacos> | nacos/nacos |
| Sentinel Dashboard | <http://localhost:8090> | - |
| Kafka（bootstrap） | localhost:9092 | mall-kafka，topic 由服务启动时自动声明 |
