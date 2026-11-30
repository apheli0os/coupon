# 高可用部署与故障转移验证

2026-11-29 的补充实验记录了[Redis 落后副本接管后的逐笔差异](../perf/chain/redis-promotion-results.json)和[MySQL 强停旧主到首笔新写入的时间线](../perf/mysql-failover-2026-11-29.md)。

## 两套环境的关系

部署前给网关、券、订单、秒杀四个进程注入同一份随机 `JWT_SECRET`。在 Bash 中可用 `export JWT_SECRET="$(openssl rand -base64 48)"` 将随机密钥存入本次会话；从同一会话启动四个进程，或通过部署环境的密钥管理器分发同一值。无 profile、`ha`、`prod`、`sharding` 和混合部署都会拒绝空值及仓库公开的演示密钥，HMAC 密钥最少 32 字节。只有显式启用 `local` 或 `dev` 才开放演示签发。轮换共享密钥会使旧 JWT 失效，需同步更新四个进程并重新登录。

用户认证和内部调用使用独立密钥。券、订单和秒杀服务还要共享随机的 `MALL_INTERNAL_KEY`，用来验证库存归还、核销等服务间请求。本地 HA 实验可在同一终端执行 `export MALL_INTERNAL_KEY="$(openssl rand -base64 48)"`。无 profile、HA、生产及混合部署缺少该值或沿用公开演示值时会拒绝启动。

Kubernetes 清单从 `mall` 命名空间的 Secret `mall-jwt-signing` 读 `JWT_SECRET`。三个业务服务另从 `mall-service-auth` 读取服务间密钥。首次部署时用下面的命令直接从随机源创建，避免把密钥明文写进 Git、命令参数或 ConfigMap。已有 Secret 由部署系统维护。

```bash
kubectl apply -f k8s/namespace-configmap.yaml
openssl rand -base64 48 | tr -d '\n' | kubectl -n mall create secret generic mall-jwt-signing --from-file=JWT_SECRET=/dev/stdin
openssl rand -base64 48 | tr -d '\n' | kubectl -n mall create secret generic mall-service-auth --from-file=MALL_INTERNAL_KEY=/dev/stdin
```

| 环境 | 编排文件 | 用途 | 是否需要 K8s |
| --- | --- | --- | --- |
| 本地 demo | `docker-compose.yml` | 单节点中间件，跑功能与压测 | 否 |
| 本地 HA 验证 | `docker-compose-ha.yml` | 主从 + 哨兵 + 3 broker，验证故障转移 | 否 |
| 生产多机 | `k8s/*.yaml` + `k8s/deploy.sh` | 多机编排、自愈、弹性、滚动发布 | 是 |

**Docker 是容器运行时，Compose 和 K8s 都是它的编排层。** 本项目本地验证用 Compose 即可，K8s 清单是给真实多机集群准备的可选路径，两者不冲突。

## 一、资源预算（WSL2 memory=8GB）

| 组件 | 实例 | 单实例上限 | 小计 |
| --- | --- | --- | --- |
| MySQL 主 + 从 | 2 | 768m | 1.5 GB |
| Redis 主 + 从 | 2 | 320m | 0.64 GB |
| Redis 哨兵 | 3 | 96m | 0.29 GB |
| Kafka broker | 3 | 700m | 2.1 GB |
| 业务 JVM（3 个） | 3 | -Xmx384m | ~1.5 GB |
| **合计** | | | **~6 GB**，留 2GB 余量 |

## 二、启动 HA 栈

```bash
cd D:/javaRepo/coupon
docker compose -f docker-compose-ha.yml up -d
docker compose -f docker-compose-ha.yml ps    # 确认 11 个容器健康
```

端口（与 demo 完全隔离）：

| 组件 | 宿主机端口 |
| --- | --- |
| MySQL 主 / 从 | 13308 / 13309 |
| Redis 主 / 从 | 16381 / 16382 |
| Redis 哨兵 | 26381 / 26382 / 26383 |
| Kafka broker | 19092 / 19093 / 19094 |

## 三、启动业务服务（HA profile）

```bash
# 三个服务分别执行，激活 ha profile
java -jar mall-order-service/target/mall-order-service-1.0.0-SNAPSHOT.jar --spring.profiles.active=ha
java -jar mall-coupon-service/target/mall-coupon-service-1.0.0-SNAPSHOT.jar --spring.profiles.active=ha
java -jar mall-seckill-service/target/mall-seckill-service-1.0.0-SNAPSHOT.jar --spring.profiles.active=ha
```

`application-ha.yml` 做了三件事：
1. Redis 改用 `spring.data.redis.sentinel`，Redisson 3.34 自动识别（已反编译确认读 `getSentinel().getMaster/getNodes`），分布式锁与缓存同时切换
2. MySQL 指向主库 13308；读分离留给 `-Psharding` 组合，写后读保持强一致
3. Kafka 指向 3 broker，`acks=all` + `enable.idempotence=true` + 服务端 `min.insync.replicas=2`

## 四、故障转移验证步骤

### 4.1 MySQL 主从复制

```bash
docker exec mall-ha-mysql-slave mysql -uroot -proot123456 -e "SHOW REPLICA STATUS\G" | grep -E "Replica_IO_Running|Replica_SQL_Running"
# 两行均为 Yes 即复制正常
```

### 4.2 Redis 主库宕机自动切主

```bash
# 查看当前主节点
docker exec mall-ha-sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name mallredis

# 停掉主库
docker stop mall-ha-redis-master

# 等待 5~10 秒后再次查询，应返回从节点地址
docker exec mall-ha-sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name mallredis

# 恢复
docker start mall-ha-redis-master
```

预期：哨兵在 `down-after-milliseconds=5000` 后判定主观下线，3 哨兵达成多数派后提升从库。**应用侧无需改配置**，Lettuce 与 Redisson 会自动重连新主库。

### 4.3 Kafka broker 宕机分区仍可用

```bash
# 查看 topic 副本分布（每个分区应 3 副本，ISR 3 个）
docker exec mall-ha-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic seckill-topic

# 停掉一个 broker
docker stop mall-ha-kafka-2

# 生产消费仍应正常（acks=all 下 ISR 还有 2 个，满足 min.insync.replicas=2）
```

预期：Leader 自动切换到存活 broker，`acks=all` 生产不受影响。停掉两个 broker 后 `min.insync.replicas=2` 不满足，生产会失败——这是**用可用性换一致性**的正确行为。

## 五、回到 demo 环境

```bash
docker compose -f docker-compose-ha.yml down
docker compose -f docker-compose.yml up -d
```

## 五点五、HA profile 端到端实测（2026-11-19，真实跑通）

**业务服务容器化进入 HA 网络**（关键）：宿主机 JVM 连不上哨兵返回的主节点容器 IP，因此把业务服务也用 `Dockerfile.local` 打成轻量镜像，`docker run --network coupon_default` 进入同一网络。容器名配置：
- `REDIS_SENTINELS=sentinel-1:26379,sentinel-2:26379,sentinel-3:26379`
- `DB_URL=jdbc:mysql://mysql-master:3306/...`
- `KAFKA_BOOTSTRAP=kafka-1:9092,kafka-2:9092,kafka-3:9092`

**验证结果**：
| 项目 | 结果 |
| --- | --- |
| 三服务启动 | 全部 Started，health 200；Redisson 均通过哨兵发现 master + slave |
| 领券压测（HA profile） | 50 并发 15s，成功 5000（库存全发完），0 个 5xx，p99 158ms，平均 QPS 1560 / 峰值 3214 |
| 秒杀压测（HA profile） | 150 并发 15s，成功 3000（库存全售罄），0 个 5xx，p99 1.2s，平均 QPS 380 |
| 数据对账 | 领券：主库 5000 = received 5000 = 从库 5000，Redis 归零；秒杀：订单 3000 = 3000 个不同用户，从库 3000 |
| **HA 秒杀请求吞吐** | 内存紧张时平均 380 次请求/秒，释放内存后的 `acks=all` 组为 2,958，显式预热后的 `acks=1` 组为 4,094。两组分别受理 5,000 笔。测试条件及请求结果分布见下一节。 |
| **运行中切主** | 停 Redis 主库后 15s 内哨兵完成切换（172.23.0.13 → 172.23.0.2），三服务 health 全程 200，业务接口正常返回业务码——应用无感知自动重连 |

**本机资源注意**：WSL2 需 `memory=8GB`（原 6GB 装不下 13+ 容器，触发 swap thrashing 把磁盘打满、daemon 假死）。配置见 `C:\Users\.wslconfig`：`memory=8GB` + `swap=1GB` + `autoMemoryReclaim=gradual`。HA 全套 + 3 业务服务实测稳定在 7.1GB。压测前停掉非必需的 demo 容器可再省 ~700MB。

## 五点六、HA 秒杀短测中的内存、预热和吞吐（2026-11-19）

初测 HA 秒杀为 380 QPS，P99 为 1.2 秒。后续 A、B、C 三组分别创建新活动，使用新用户、300 并发和 5,000 库存。QPS 统计所有请求结果。

| 实验 | 配置 | 平均 QPS | 峰值 | p50 | p99 | 网络错 |
| --- | --- | --- | --- | --- | --- | --- |
| 初测 | acks=all，内存 1.7GB 可用 + swap 用半 | 380 | 900 | 189ms | 1200ms | 142 |
| A | acks=all，停掉非必需服务释放内存 | 2958 | 5035 | 58ms | 377ms | 146 |
| B | acks=1，容器刚重启（未预热） | 1239 | 2939 | 126ms | 503ms | 292 |
| C | acks=1，预热 50 请求后 | 4094 | 6252 | 48ms | 302ms | 144 |

初测时 WSL2 可用内存约 1.7 GB，1 GB swap 已使用约一半。停掉非必需容器后，可用内存升到 2.89 GB，A 组的请求延迟也下降了。初测与 A 组的活动规模及并发不同。B 组刚重启，C 组明确预热了 50 个请求。对比这些组需要同时考虑内存、预热和请求中的售罄比例。

A 组 15.48 秒成功受理 5,000 笔，约 323 笔/秒。C 组 15.52 秒也受理 5,000 笔，约 322 笔/秒。两组总请求速率相差约 28%（以 C 为分母），有效请求均受活动总库存限制。要估算确认机制本身的开销，需要相同预热、充足库存和相同负载，交替切换 `acks`，观察成功受理、Kafka 确认延迟和最终落库。这两份报告可用于说明不同口径会得出多大的数字差异。[A 组原始报告](../perf/reports/seckill_20261119_073436.json) · [C 组原始报告](../perf/reports/seckill_20261119_073638.json)

## 六、实测踩坑（已修复）

| 问题 | 现象 | 修复 |
| --- | --- | --- |
| 哨兵启动竞态 | `Failed to resolve hostname 'redis-master'`，容器反复 Restarting | `sentinel-entry.sh` 轮询等 DNS + PONG 就绪后再启动；`depends_on` 用 `service_healthy` 条件 |
| 哨兵配置只读挂载 | Redis 7 重写 sentinel.conf 失败 | 去掉 `:ro`，允许哨兵持久化状态 |
| MySQL 初始化 SOURCE 路径错 | `Failed to open file '/docker-entrypoint-initdb.d/init.sql'` | 业务表由 `00-init.sql` 单独挂载，复制账号脚本删掉多余的 SOURCE 行 |
| 宿主机 JVM 连不上哨兵返回的主节点容器 IP | Redisson `checkSentinelsList` 校验失败 / Lettuce 连不上 | 业务服务也容器化进入同一网络（`docker run --network coupon_default`），容器 IP 天然互通；`RedissonHaConfig`（仅 ha profile）关闭 `checkSentinelsList` |
| Sentinel 容器权限 | `FileHandler.publish` NPE，ApplicationContext 启动失败 | Sentinel 1.8.6 启动写 `${user.home}/logs/csp`，非 root 用户目录不可写；镜像改为 root 运行（生产应预建可写日志目录） |

## 七、已知边界

- Nacos 仍是单机（`MODE=standalone`）：8GB 下再起 3 节点 Nacos 会挤爆。生产集群请按 Nacos 官方集群模式部署。
- Redis 用哨兵而非 Cluster：哨兵只解决故障切换、不解决容量扩展。本项目 key 均带 hash tag，切 Cluster 无需改 key；本地受 8GB 限制选哨兵。
- MySQL 主从是异步/半同步混合，故障切换存在秒级数据延迟窗口；金融级场景需 MGR 或 InnoDB Cluster。
- 本地 HA 验证的是"中间件层故障转移"，应用多副本 + K8s 自愈需在真实多机集群验证。
### 订单快照在多个副本之间读取

订单服务的三个 Pod 共用 `order-exports` 这个 1 GiB 的 ReadWriteMany 卷，导出文件写在 `/var/lib/mall-shared/exports`。后台生成快照的 Pod 和处理下一次下载请求的 Pod 可以不同。部署时为该 PVC 选择支持跨节点读写、文件锁及一致目录可见性的存储类，并保证各订单副本使用可互相读取快照的同一运行 UID。PVC 必须先成功绑定，才能安排依赖它的 Pod。[部署清单](../k8s/deployments.yaml)

本地双实例演练为两个订单 JVM 配置同一导出目录。在第二实例创建快照，先从第一实例读 READY，停止生成快照的第二实例后，再从第一实例读取原始分块并验证 SHA-256。该实验检验应用的跨进程行为；生产网络文件系统的挂载、锁语义及节点失联仍需在目标集群复核。[双实例演练](../perf/chain/ha-load.cjs)
