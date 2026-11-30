# 游标分页 SQL 执行计划对比（MySQL 8.0 实测）

订单列表接口（`GET /api/orders`、`GET /api/orders/admin`）采用基于 `(create_time, order_id)` 的 Keyset 游标分页，对应 `seckill_order` 关键索引如下：

- 主键：`PRIMARY KEY (order_id)`
- 全站订单列表索引：`KEY idx_order_create_time (create_time)`
- 用户订单列表索引：`KEY idx_user (user_id, create_time)`
- 状态筛选索引：`KEY idx_status_create_time (status, create_time)`

排序与限量规则为：

```sql
ORDER BY create_time DESC, order_id DESC LIMIT #{limit}
```

## 1. 两种游标过滤谓词对比

**写法 A（当前生产代码采用，`SeckillOrderMapper.findPage`）**

```sql
WHERE (create_time < #{beforeTime}
    OR (create_time = #{beforeTime} AND order_id < #{beforeId}))
```

**写法 B（常见误区：外层追加上界过滤）**

```sql
WHERE create_time <= #{beforeTime}
  AND (create_time < #{beforeTime} OR order_id < #{beforeId})
```

两者在语义与返回结果上完全等价，但在 MySQL 8.0 InnoDB 存储引擎上的索引区间定位方式截然不同。

## 2. 实测环境与数据集

- **数据库版本**：MySQL `8.0.46`（项目 `mall-preview-mysql` 容器，`use_index_extensions=ON` 默认开启）
- **测试数据集**：`10,000` 行模拟订单，其中 **`5,000` 行集中在同一秒 `'2026-01-01 12:00:00'`**（订单号 `#0001` ～ `#5000`，模拟单秒 5000 单秒杀脉冲），其余 `5,000` 行分布在更早时间；写入后执行 `ANALYZE TABLE seckill_order`。
- **游标条件**：`@bt = '2026-01-01 12:00:00'`、`@bid = '1889000000000000500'`（同一秒内游标上方有 `4,500` 条更新订单 `#5000` ～ `#0501`，目标返回 `#0499` ～ `#0480` 共 20 条）。
- **等价性校验**：两种写法返回完全一致的 20 条记录（`cnt = 20`，`min_id = 1889000000000000480`，`max_id = 1889000000000000499`）。

## 3. 实测执行计划与 5 轮交替基准结果

### 3.1 `EXPLAIN ANALYZE`（走全站索引 `idx_order_create_time`）

写法 A（`OR` 原写法）：

```text
-> Limit: 20 row(s)  (cost=1014 rows=20) (actual time=0.159..0.162 rows=20 loops=1)
    -> Index range scan on seckill_order using idx_order_create_time
       over (create_time < '2026-01-01 12:00:00')
         OR (create_time = '2026-01-01 12:00:00' AND order_id < '1889000000000000500') (reverse),
       with index condition: ...
```

写法 B（`create_time <= ? AND (...)`）：

```text
-> Limit: 20 row(s)  (cost=998 rows=20) (actual time=1.65..1.66 rows=20 loops=1)
    -> Index range scan on seckill_order using idx_order_create_time
       over (create_time <= '2026-01-01 12:00:00') (reverse),
       with index condition: ((create_time <= @bt) and ((create_time < @bt) or (order_id < @bid)))
```

### 3.2 按用户筛选时的 `EXPLAIN FORMAT=TREE`（走 `idx_user`）

写法 A 升级为三列精确区间：

```text
-> Index range scan on seckill_order using idx_user
   over (user_id = 1050 AND create_time < '2026-01-01 12:00:00')
     OR (user_id = 1050 AND create_time = '2026-01-01 12:00:00' AND order_id < '1889000000000000500') (reverse)
```

写法 B 退化为两列前缀 + ICP 过滤：

```text
-> Index range scan on seckill_order using idx_user
   over (user_id = 1050 AND create_time <= '2026-01-01 12:00:00') (reverse),
   with index condition: ...
```

### 3.3 核心指标汇总（Buffer Pool 预热后 5 轮 A/B 交替实测）

| 指标 | 写法 A：原 `OR` 写法 | 写法 B：`create_time <= ? AND (...)` |
| --- | --- | --- |
| B+ 树 Range 定位区间 | 两段精确双列区间 `(create_time, order_id)` | 仅单列前缀区间 `(create_time <= @bt)` |
| B+ 树倒序实际步数（`NO_ICP` 下 `Handler_read_prev`） | `19` 次（1 次定位 + 19 次前移 = 20 条） | `4,520` 次（跳过同秒 `#5000..#0500` 后再读 20 条） |
| 5 轮实测耗时中位数（最小–最大范围） | `0.162 ms`（`0.158–0.350 ms`） | `1.65 ms`（`1.64–2.03 ms`） |

## 4. 根因解析与工程结论

1. InnoDB 所有二级索引叶子节点末尾均隐式附加主键列 `order_id`，`idx_order_create_time (create_time)` 在物理上是有序复合键 `(create_time, order_id)`。
2. 在写法 A 中，`create_time = @bt AND order_id < @bid` 将第一列锁定为等值条件，使 MySQL 8.0 Range Optimizer（`use_index_extensions=ON`）能够切分出双列精确区间，B+ 树倒序扫描时直接定位于 `('2026-01-01 12:00:00', '1889000000000000500')`，完全跳过同一秒内更晚生成的 `4,500` 条秒杀订单。
3. 在写法 B 中，子句 `(create_time < @bt OR order_id < @bid)` 跨两列使用 `OR` 且缺少 `create_time = @bt` 等值锚点，优化器无法利用扩展主键构造双列 Range 边界，只能按外层单列 `create_time <= @bt` 定位到该秒末尾 `('12:00:00', MAX_ID)`，再依赖 ICP（Index Condition Pushdown）在存储引擎内逐条过滤并丢弃同秒更新记录；当高并发秒杀同一秒内存在上千笔订单时，空扫开销随同秒订单密度线性放大。
4. **工程结论**：`SeckillOrderMapper.findPage` 保持写法 A（`OR` 谓词）不变即可。
