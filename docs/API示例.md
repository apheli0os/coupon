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

如果首次响应丢失，重发 POST 时沿用刚保存的 `BUY_KEY`。键允许 1～64 个英文字母、数字、点、下划线或连字符，作用域是当前用户和活动。已有映射时返回原回执，随后按订单号查询。活动结束后继续保留映射约七天。新一笔购买使用新键。原购买仍有效时，新的抢购返回 `code=2005`。旧客户端也可以省略该头。

用户活动列表可从 `GET /api/seckill/activities/page?activeOnly=true` 开始，每次最多 50 项，续页按响应中的游标传入 `beforeId`。管理界面省略 `activeOnly` 可分页查看全部状态。`GET /api/seckill/activities/counts` 给仪表盘提供汇总。已有库升级时在秒杀库运行 [V3 活动状态索引迁移](../mall-seckill-service/src/main/resources/db/migration/V3__activity_status_id.sql)。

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
