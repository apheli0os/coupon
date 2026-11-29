# Kafka 单节点失效演练

## 已完成的三副本演练

在项目根目录执行 `node perf/chain/kafka-leader.cjs`。每次报告带独立运行编号，写入 `target/kafka-leader-runs/`。要将新的成功记录作为仓库样本，执行 `node perf/chain/kafka-leader.cjs --archive`。脚本仅在全部回执一致且清理成功时更新样本。

2026-11-29 在同机 Docker 的独立网络中强停了分区 leader 1。故障时它也承担 KRaft controller。客户端从发出强停命令开始计时，752 ms 确认旧进程退出，10.695 秒首次观测到新分区 leader 2，12.026 秒收到第一笔新写入确认。该笔写入本身等待 11.272 秒。最终 controller 是节点 3，两个幸存副本均进入 ISR。

故障前、后各有 8 条消息收到确认。宿主独立记录 key 和 offset，故障后从头读取分区，16 个 key、值和 offset 逐一匹配。这个样本中已确认记录丢失 0 条，测量范围是单分区、同机的单进程故障。运行中宿主最低可用内存 5.213 GiB，脚本复查了容器和网络清理结果。[原始时间线和逐条回读](chain/kafka-leader-results.json)

第一次带诊断重试时，两个节点在启动 LogManager 时报告 Java 堆内存不足，Docker 的 OOMKilled 标志为 false。将演练 broker 的日志清理去重缓冲区缩至 4 MiB 后，三个 broker 均完成注册。探针还须等待新建 topic 的元数据传播，并通过幸存节点查询最终 controller。复测沿用相同的堆上限、复制因子和确认策略。

## 首次尝试

首次使用缓存镜像 `apache/kafka:3.7.2` 启动三个 KRaft 节点时，客户端在 40 秒内未观测到三个可用 broker。实验在注入故障前退出，已确认写入 0 条。最低宿主可用内存为 4.526 GiB，已清理该轮容器和网络。

清理后，07:33 的宿主采样仅余 4.125 GiB，低于 4.5 GiB 训练预留。至此结束本轮实验，未再启动 Kafka 或叠加整链压测。

探针保留客户端 DNS、broker 退出状态、OOM 标记和错误日志摘要，供复现启动问题时定位。

## 执行方法

从仓库根目录运行 `node perf/chain/kafka-leader.cjs`。使用已启动的 Docker 引擎、缓存镜像、Node.js、JDK 和本地 Maven 缓存中的 `kafka-clients-3.7.2.jar`。可用 `BENCH_JAVAC` 和 `BENCH_KAFKA_CLIENTS_JAR` 指定已有的编译器和 jar。脚本使用 `--pull=never`，建立无宿主端口映射的内部网络，Kafka 日志位于 tmpfs。每个 broker 限 448 MiB，客户端限 192 MiB，WSL 和宿主开销另计。再次运行要求启动时至少有 7.0 GiB 可用，运行中低于 4.75 GiB 会停止并清理，以保护 4.5 GiB 预留。运行窗口最多 150 秒，另加清理时间。

1. 创建单分区 topic，复制因子为 3、`min.insync.replicas=2`，禁用不洁净选主。查询 topic 配置与三个同步副本，再用启用幂等的 `acks=all` producer 顺序写入 8 条消息。每次 broker 返回 offset 后，宿主将业务 key 和 offset 刷入本轮确认日志。
2. 读取该分区**当时的 leader**，同时记录 KRaft controller 的身份。开始轮询分区元数据，再对属于本次演练的 leader 容器发送 `SIGKILL`。分别记录发出 kill 和确认进程退出的时间。旧 leader 的硬故障检测、controller 完成元数据变更、客户端读到新 leader 属于不同事件；轮询只能给出客户端观测时刻。
3. 确认原进程退出后，复用原 producer 发出第一笔新写入，然后继续写满 8 条。客户端等待幸存两个副本进入 ISR，从分区开头重新消费，按预先记录的 key、value、offset 逐一核对 16 条消息，结束后清点本轮带标签的资源。

完整运行后，`new_leader_observed_ms` 和 `first_new_ack_ms` 均从发出 kill 计时。`new_write_latency_ms` 单独表示原 leader 死亡确认后，第一笔新写入从发起到 broker 确认的耗时。元数据序列可能直接从旧 leader 跳到新 leader，无法据此反推出内部精确选主时长。单次同机容器实验只覆盖 Kafka 单分区、单节点故障，端到端订单可见性、跨主机故障和多节点失效各需独立证据。
