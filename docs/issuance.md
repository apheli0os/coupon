# 普通领券的受理、加急与到账通知

## 业务边界

首次受理必须先通过买家鉴权、活动与限领校验。签发事务提交后，用户可凭原请求键查到券号。只有钱包写入并完成发行确认后，才能报告 DELIVERED。发券调用超时后使用同一个键查询或重试。收到 PENDING 时不能把该券直接用于支付。

```mermaid
flowchart TD
    Request[登录买家与请求键] --> Admission[按模板和用户桶合批]
    Admission --> Ledger[预留名额并提交签发流水]
    Ledger --> Pending[返回领券回执]
    Ledger --> Dispatch{选择交付路径}
    Dispatch -->|启用进程内派发| Local[有界队列]
    Dispatch -->|默认| Kafka[Kafka 发券主题]
    Local -->|满或关闭| Kafka
    Local --> Wallet[按钱包物理路由批量落库]
    Kafka --> Wallet
    Ledger -->|待支付订单校验通过| Green[加急交付原券号]
    Green --> Wallet
    Ledger -->|首次派发丢失或进程退出| Recovery[定期认领到期任务]
    Recovery --> Wallet
    Wallet --> Confirm[确认发行并在同一事务标记待发事件]
    Confirm --> Relay[租赁并发布到账事件]
    Relay --> Audit[核对签发身份及实际钱包]
    Audit --> Inbox[按券号去重的买家通知和模板统计]
```

库存桶按买家 ID 确定。相同模板、相同桶的受理保持顺序。四桶可以同时处理不同的买家，尾量不足时按既有桶锁顺序调拨。确认仍按模板合并并维护已领取总数。四桶不等于四台独立数据库。钱包跨库时各物理路由单独提交，只有已经写入正确钱包的券才可确认。正常交付、订单加急和补偿共用原 claimId。

## 启用与回退

1. 先按已有发行库升级顺序部署 V9 库存桶。使用 Flyway 的实例自动应用 V10。手工部署可在持有 coupon_claim_issue 的数据库运行 [migration-v15.sql](../sql/migration-v15.sql)。分片环境只在发行库 ds0 执行。新建库使用 [init.sql](../sql/init.sql)，分片部署继续执行 [sharding-init.sql](../sql/sharding-init.sql)。线上新增索引会占用 I/O 和磁盘，先评估窗口和元数据锁。已有通知表应核对主键和索引。
2. 所有节点先部署兼容代码并保持功能关闭。检查 Kafka 主题创建权限、消息保留期、副本数及最小同步副本配置。准备切换桶数前暂停新增领取，待已有工作排空，核对模板总额、历史领取与桶布局。已有分桶布局不可通过修改配置直接重新分桶。
3. [issuance 配置](../mall-coupon-service/src/main/resources/application-issuance.yml) 是可选的组合配置。新布局使用四桶、四个受理工作线程、四条有界交付队列，每条最多 256 项。使用已有布局时显式覆盖相同的 bucket-count。开启事件功能时所有可执行确认的实例要使用相同策略。旧实例完成的确认和历史已到账行不会自动补发通知。可先隔离单独的活动批次完成切换。
4. 回退进程内队列时将 mall.coupon.issue.local-dispatch.enabled 设为 false，保留其余配置和桶数。等待原队列排空或经 Kafka 和恢复任务交付。先暂停新流量，确认事件待办、租约和消费积压已处理，再关闭 credited-events.enabled。代码回退保留新增列和通知表，禁止删除未发送事件。开关关闭时到账通知查询也会关闭。

## 交付与读侧

- 普通领取使用 `POST /api/coupon/claim/{templateId}/requests?receiptVersion=2`。领取与后续查询均携带原始 Idempotency-Key。查询接口为 `GET /api/coupon/claim/{templateId}/receipt?receiptVersion=2`。需要短暂等待时，启用 await-delivery 后可带 awaitDelivery=true。
- 买家准备立即使用时，可调用 `POST /api/coupon/claim/{templateId}/expedite?preferReceipt=true&orderId=...`。对尚未到账的记录验证订单归属、待支付状态及适用条件。加急资源有上限，返回待处理时继续按原键查询，不可重复申请。
- 默认经 coupon-issue-v2 派发。启用本地交付后，工作线程按队列当前可用数量批量取出，不为凑满一批长期等待。若队列满或正在关闭，则使用原 Kafka 路径。未成功处理的任务仍在发行库，恢复任务按租约重拾。应用实例无需交换本地队列状态。
- 启用到账事件后，消息键为十进制 claimId。发布器只读已提交、待发送的记录。每次锁定不超过 256 条，提交 30 秒的租约后在事务外投递。只有收到带偏移量的代理确认且租约仍匹配才能记为已发。失败退避 2 至 60 秒，超时或丢失确认可能重复投递。每轮最多八页，饱和时立即衔接下一轮。
- 消费组 coupon-credit-inbox-v1 校验事件键、已确认流水和钱包中的券号、买家及模板。合法重放命中同一主键。通知仅表示券曾经到账，实际使用时仍需核对钱包状态。不会重复发券或改变订单。无效消息和身份冲突单独计数，避免阻塞合法记录。数据库依赖异常重试该批。
- `GET /api/coupon/credits?limit=20&before=...` 按当前登录用户返回站内到账记录。before 可省略，翻页时用上一页最小的 claimId，limit 为 1 至 100。按券号倒序，后到的通知可刷新首页或重新翻页。ID 用十进制字符串。管理员使用 `GET /api/coupon/credits/templates/{templateId}/count` 查询已核对通知条数。只覆盖启用后投递的账目，可能迟于模板权威计数。没有邮件、短信或外部推送。

## 故障与观测

- 观察 mall_coupon_issue_stage_seconds 的 admission_queue、wallet 和 confirm。mall_coupon_issue_wait_seconds 下的 admission_lane 衡量一批开始处理到交接的用时，ledger_insert、redis_reserve 和 commit_tail 分别覆盖流水写入、预占调用和预占完成到事务结束。区间存在嵌套，不可简单相加。
- 查看本地队列 depth、active、oldest_seconds，以及 fallbacks 和 failures。持续积压优先排查钱包数据库、外部依赖和确认事务，再评估队列容量。扩大容量无法提高单个工作线程每秒的交付量。
- 出现 CouponCreditRelayErrors 时先检查代理、未发送行和租约。出现 CouponCreditAuditConflict 时，核对原始签发记录和用户钱包，只在两份证据完全一致后重放原 Kafka 事件。可从消费者组位点重放保留期内的记录。过期消息需按已核对的 claimId 使用授权运维流程补发，不得修改钱包或二次扣库存。排查以数据库主键统计为准，verified 计数包括重复消费。
- 仅在公开仓库标准托管机器手动执行 Checkout performance 的 component-issuance。两台独立机器分别运行 Kafka 和进程内交付，均采用持久 MySQL、AOF Redis、三副本 Kafka。每组先低流量核账，再运行指定的单档。检查发行、钱包、通知、库存桶、Redis、Kafka 位点及回退次数。固定档要求从计划和实发时刻起算均至少 99% 半秒内确认，全部实发且一秒内排空。到账时刻按发行库字段近似，未计入用户再次查询和屏幕显示。不同宿主的绝对延迟不能直接归因于某一项改动。
