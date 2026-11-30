# 支付截止、订单导出与活动分页的 MySQL 验收

2026-11-29 使用已缓存的 MySQL 8.0.46，执行订单服务 V1–V5 和秒杀服务 V1–V3 的 Flyway SQL。客户端直接执行项目 Mapper 的 SQL。实验覆盖单库 InnoDB，耗时统计来自数据库执行器。HTTP、Java 导出任务、文件下载和跨物理库的一致性需要各自的验证。

## 支付等待行锁时越过截止

会话 A 插入待支付订单，将 `create_time` 设为 `NOW() - INTERVAL 895 SECOND`，提交后开启新事务锁定该行。会话 B 开启支付事务，按 `order_id` 和 `user_id` 执行 `SELECT order_id … FOR UPDATE`。A 在订单满 900 秒之后约 0.2 秒提交。B 获锁后执行下面的支付更新。

```sql
UPDATE seckill_order SET status = 1, pay_time = NOW(), event_flags = event_flags + 2
WHERE order_id = 'accept-lock' AND user_id = 777 AND status = 0
  AND create_time > DATE_SUB(NOW(), INTERVAL 15 MINUTE);
```

| 观测点 | 实测结果 |
| --- | --- |
| B 请求锁前的订单年龄 | 895.4118 秒 |
| B 取得锁后的订单年龄 | 900.2027 秒 |
| 支付更新 | 0 行 |
| 使用 `create_time <= DATE_SUB(NOW(), INTERVAL 15 MINUTE)` 关单 | 1 行，最终 `status=2`、`event_flags=4` |
| 使用相同流程支付刚创建的对照订单 | 1 行 |

MySQL 在每条语句开始时取 `NOW()`。先获得行锁，再发支付更新，使数据库能使用等待完成时的时刻裁决。在这次实验中，两次观测相差约 4.79 秒。

## 导出过程中订单状态变化

准备 513 笔已支付订单，将创建时间都设为 `2090-01-01 00:00:00`，订单号为 `snap-0001` 至 `snap-0513`。读会话以 `REPEATABLE READ`、`START TRANSACTION READ ONLY` 开始，在创建时间区间 `[2090-01-01, 2090-01-02)` 内按 `status=1` 取数。每页按 `create_time DESC, order_id DESC` 排序，最多 256 笔。续页使用严格小于上一页末行时间、订单号二元组的条件。

第一页读完后，另一个连接在同一事务取消 `snap-0001` 并插入已支付的 `snap-0000`，提交后读会话才继续翻页。

| 页 | 行数 | 最后一笔 |
| --- | ---: | --- |
| 1 | 256 | snap-0258 |
| 2 | 256 | snap-0002 |
| 3 | 1 | snap-0001 |

断言将全部结果与原始 513 个订单号降序逐项比较，全部相同，去重后仍为 513 笔。导出结束后新事务读到 `snap-0000.status=1` 和 `snap-0001.status=2`。采用行内时间范围能限定导出量，跨页状态稳定则依赖贯穿所有页的同一数据库读视图。

## 两万条活动的查询计划

删除迁移创建的演示活动，插入 20,000 行。令 `n=1…20000`、`id=100000+n`、`create_time='2026-01-01'+INTERVAL n SECOND`。按 `n MOD 5` 分配状态，余 0 时为 1，余 1、2 时为 0，其余为 2。状态 0、1、2 各有 8,000、4,000、8,000 行。状态 1 中，`n MOD 20=0` 的 1,000 行已过期，余 5 的 1,000 行尚未开始，另 2,000 行可参与。先执行 `ANALYZE TABLE seckill_activity`，每组执行计划预热一次，再独立运行五次。

| 查询 | 访问路径 | 叶子执行节点读取行数 | 顶层输出 | 顶层末行时间中位数 |
| --- | --- | ---: | ---: | ---: |
| 旧活动全集，按创建时间倒序 | 全表扫描 + 排序 | 20,000 | 20,000 | 13.2 ms |
| 中段全状态管理页 | 主键逆向范围 | 51 | 51 | 0.043 ms |
| 当前可参与活动首页 | `idx_activity_status_id` 按状态反向扫描 | 102 | 51 | 0.169 ms |
| 当前可参与活动中段页 | `idx_activity_status_id` 逆向范围 | 101 | 51 | 0.160 ms |
| 中段页同一 SQL，忽略新增索引 | 主键逆向范围 | 505 | 51 | 0.214 ms |

接口每页展示 50 行，SQL 多取第 51 行判断后继页。全集与中段页的叶子读行量相差约 198 倍，两者返回量和排序口径也不同。保持相同结果的索引对照中，`(status,id)` 将中段页的候选行从 505 减到 101。剩余候选仍需要检查活动时间窗口，实际读行量会随可参与活动在 ID 区间中的密度变化。表中的读行数来自执行计划的 `actual rows × loops`，不能据此计算物理磁盘读次数或 HTTP QPS。

```sql
EXPLAIN ANALYZE SELECT * FROM seckill_activity ORDER BY create_time DESC;

EXPLAIN ANALYZE SELECT * FROM seckill_activity
WHERE status = 1 AND start_time <= NOW() AND end_time > NOW() AND id < 110000
ORDER BY id DESC LIMIT 51;

EXPLAIN ANALYZE SELECT * FROM seckill_activity IGNORE INDEX (idx_activity_status_id)
WHERE status = 1 AND start_time <= NOW() AND end_time > NOW() AND id < 110000
ORDER BY id DESC LIMIT 51;
```

旧全集的五次顶层末行时间为 15.8、13.2、12.2、12.4、19.5 ms。有索引的中段页为 0.160、0.201、0.168、0.160、0.155 ms。忽略该索引为 0.214、0.210、0.209、0.324、0.219 ms。

实验仅启动一个无网络、无宿主目录挂载的临时容器，限 1 CPU、448 MiB，无额外 swap，MySQL 缓冲池 64 MiB，数据位于 144 MiB tmpfs。宿主可用内存抽样为启动前 7.45 GiB、就绪时 7.60 GiB、结束时 7.65 GiB。容器内存就绪时 218.1 MiB、结束时 242.9 MiB。实验结束后已核对容器完整 ID 并删除，已缓存镜像保留。
