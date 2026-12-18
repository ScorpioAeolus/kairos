# 2026-12-17 恢复与可靠投递验收

修复分支 bugfix/recovery_expiry20261108 与功能分支 feature/reliable_delivery20261217 均从 main 的 c0bbf027dc7009ba8140562697f1144c9cf1ea17 开始。两份工作区保留独立变更。下文批量接口和事务投递需使用组合版本或功能分支，恢复分支单独运行时保留单条协议。

## 执行器配置

```yaml
kairos:
  executor:
    reporter:
      concurrency: 16
      batch-size: 100
      batch-budget: 3000
      request-timeout: 2000
      max-pending-results: 20000
      failure-threshold: 5
      cooldown: 5000
      min-free-bytes: 67108864
```

单位为毫秒、文件数或字节。batch-size 是每次从本地读取的文件数。batch-budget 从本地读取完成起计算，限制本轮继续发起上报和等待的时长。已经发出的请求可跨轮完成，仍占并发名额。Starter 的单条结果请求使用独立的 2 秒超时，原始客户端构造方法和批量接口使用 5 秒超时。心跳和执行许可保留原有调用链。

中心连续 5 次返回服务端错误、限流、认证错误或传输故障后，执行器以 draining 状态停止接收新任务，5 秒冷却后由一条待上报结果探测。仍受单条指数退避及扫描周期影响。探测成功解除暂停。认证错误需排查凭据及权限。磁盘可用空间低于 64 MiB 或文件积压达到配置上限的 85% 也会暂停接收，积压低于 50% 且空间足够后恢复。单进程已有的 256 条待确认尝试保护仍然有效。阈值在启动及扫描时采样，不是磁盘预留。持久卷、隔离目录、失败日志及最老未确认结果需独立监控。

## 代码审查和回归

| 等级及状态 | 调用位置 | 实际处理 |
| --- | --- | --- |
| MUST_FIX 已修复 | ExecutorRuntime.flushResults → ResultReporter.flush、deliver | 复用现有 JsonHttp、磁盘 Outbox 和网关，单线程扫描搭配有界并发上报。按 attempt 排他，旧答复缺失、批量部分失败、冷却探测、关机和重启均有回归 |
| BLOCK 已修复 | ResultOutbox.load、acknowledge | 本地筛选故障不再隔离有效文件，空回执不能删除文件。重复、迟到和明确拒绝沿用原有处理 |
| BLOCK 已修复 | JdbcTaskRepository.java 26、318–358、461–505，TaskScheduler.dispatch | 核对任务行、请求、调度提示、目标实例作用域及回调版本，阻止错误派发。仅重建从未开始的 WAITING 提示，异常核实记录保留 UNKNOWN。检查 SCHEDULE_RESTORED 与 SCHEDULE_CONFLICT 事件 |
| ADVISORY 已优化 | JdbcTaskRepository.claim(TaskRef,...) | 本地锁分成 256 个槽，哈希碰撞仍可能串行。组行锁和数据库配额继续作为最终依据。此改动不提供跨节点分片所有权 |
| BLOCK 已提供可选防护 | 功能分支 KairosTemplate.java 50–92、OutboxRelay.java 66–143、ExecutionReceipts.java 34–79 | 现有内存样例无法保障进程退出后的可靠投递，新增业务库 JDBC 模块。已验证事务回滚、拒绝错误数据源、重投、租约接管和重复业务操作。业务应用必须实际接入才能获得保障 |
| BLOCK 生产验收未关闭 | 订单应用与目标数据库 | 未验证真实 InnoDB 锁等待、主库切换、支付竞态、外部系统去重以及生产峰值。现有内存订单样例仍不能直接用于真实业务 |

采用 JDK 17 和 mvn -o clean verify。恢复修复独立副本 180 项，功能工作树 105 项，组合副本 196 项。各套测试有重叠，均无失败、错误或跳过。组合 BurstTest 的 H2 进程内回调耗时 11805 毫秒，包含 10000 条到期任务，不含真实网络、订单库写入及 MySQL 复制。进程退出回归覆盖 9 个用例。未进行生产负载承诺。

## 升级与回退

先备份中心数据和执行器独占结果卷，暂停派发，核实未知结果。先升级中心，再升级支持 EXPIRED 的客户端、Starter 和后台。对已有业务应用保持 JDBC 自动配置关闭，接入时先手工部署可选业务表，再启用。组合版本包含 docs/transactional-delivery.md。回退先排空在途投递，保留业务幂等键、业务凭证和结果文件，回到能识别当前协议的版本，禁止清空 UNKNOWN。

后续按 [生产验收方案](production-readiness-2026-12-16.md) 执行真实 MySQL 故障矩阵。暂未引入调度分片租约、持久配额计数器和跨系统自动对账后台。外部写入需要下游支持幂等或权威查单，平台不自动推断缺失回执的业务可再次执行。
