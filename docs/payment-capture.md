# 单库模拟支付的条件扣款

`mall.order.payment.combined-capture` 默认关闭。开启后，只有单库、用户首次主动发起的逐笔扣款可以把锁后资格查询与写入渠道凭证合成一条 `INSERT … SELECT`。分片环境保持原路径。批量扣款另由 `LocalCaptureBatcher` 控制。

## 保留支付的时间边界

1. 按买家和订单号锁定原单。检查已有渠道凭证，已扣过款的原单重放时不重复扣款。
2. 采用锁后订单快照中的应付金额。没有折扣金额时使用订单总额。写入语句匹配原买家、精确订单号、待付状态以及 `create_time > DATE_SUB(NOW(), INTERVAL 15 MINUTE)`。这条语句在取锁后启动，能够拒绝等锁期间已过期的订单。
3. 只允许插入一行。零行返回订单状态不合法，其他异常行数触发回滚。数据库异常或提交结果未知时，向上抛出错误，不切回普通写入再扣一次。
4. 渠道凭证和商户确认仍由两个独立事务提交。已经发生的外部扣款走原回调路径，即使迟到也要保留事实，继续核账或退款。

## 观测与验证

`mall_order_payment_combined_capture` 反映实际开关。`mall_checkout_optimization_hits_total{path="combined_capture"}` 只记录成功插入一行的 SQL 命中，事务提交前仍可能失败。以渠道记录、商户账本和最终支付结果共同核验。

`LocalPaymentCombinedCaptureTest` 覆盖重放、分片、截止判定及提交异常。`LocalPaymentCaptureCombinedMapperTest` 检查参数绑定和执行次数。`OrderServiceIntegrationIT` 包含真实 MySQL 的时限、锁等待和回滚场景。[LocalChannelPayment](../formal/models/LocalChannelPayment.tla) 核对两种资格判断的一致性、至多一次扣款与退款收敛。
