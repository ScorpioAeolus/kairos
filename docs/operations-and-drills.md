# Kairos 运维与容量验收

## 先看工单，再查时间线

启用后，具有 `task:read` 权限的账号从无路由地址登录，先进入「异常与对账」。选择执行器分组，分别查看最近一次上报和最近一次对账窗口完成时间。超过 30 秒未上报会提示检查。即使近期有上报，也要核实窗口推进与待发送积压。当前页仅展示已同步的异常快照。

例如订单 10:00 创建，10:30 到期。若中心显示成功而业务凭证缺失，工单显示「成功但缺少业务回执」。有 `task:resolve` 且有读权限的同组人员可以认领。点任务 ID 查看最近 100 条事件、相对计划时间、尝试 ID 和迟到结果。尚未关联任务时可用工单 ID 在业务侧查 Outbox。先核查支付状态、订单版本与业务幂等凭证，再决定是否需要业务处置。认领只写负责人及操作审计。业务侧复查通过后上报 RESOLVED，重新打开的工单清空旧负责人。

管理员可在「集群拓扑」检查心跳、上次扫描、待派发数、累计派发失败和执行器列表。每 5 秒采集中心心跳，超过 15 秒标为过期，展示 24 小时内最近 256 条。分片模式显示 64 个槽位，选择槽位可核查持有节点、任期和租约到期时间。心跳只表示监控线程能更新数据库，还要检查最近扫描和积压。运行时 ID 随进程重启变化。

## 手工升级与回滚

先备份并检查写库、DDL 锁等待、磁盘空间和复制延迟。各脚本由运维人员在已选数据库中按需执行。不要重复初始化。先在隔离环境验证。

| 位置 | 操作 |
| --- | --- |
| 中心库 | 全新部署使用 [schema.sql](../scripts/mysql/schema.sql)，已含两个新索引。存量部署检查 [只读 SQL](../scripts/mysql/check-operations.sql) 的分组完整性，并执行一次 [20261218-scan.sql](../scripts/mysql/migrations/20261218-scan.sql)。核对每个运行时分组 ID 与 GroupPolicy.id 一致。|
| 中心库，可选 | 执行 [20261218-operations.sql](../scripts/mysql/migrations/20261218-operations.sql)，对所有中心配置 `kairos.server.operations-enabled=true`。共享模式不需要分片迁移。启用分片另见[分片接管](sharding-and-reconciliation.md)。|
| 业务库，可选 | 按[自动对账](automatic-reconciliation.md)准备业务表，再执行 [20261218-export.sql](../scripts/mysql/migrations/20261218-export.sql)。保留现有对账配置，增加 `kairos.jdbc.reconciliation.export-enabled=true`。|
| 业务凭证 | 同应用凭证需有 `task:read` 及 `audit:report`，原有投递和执行权限按实际用途保留。旧配置凭证没有上报权限。每组只支持一个活动凭证，轮换密钥不改变权限。已有应用需要规划停发窗口、安全更换凭证及执行密钥，验证后再恢复流量。|

中心和 Starter 应使用同一版本。正式接入使用 HTTPS。上报接口 `POST /internal/reconciliation` 复用 KairosClient、JsonHttp 和 ScopeFilter。仅上报作用域、关联 ID、差异码、状态、版本与时间，不上传订单正文、凭证或业务回执内容。每个启用实例在上一轮结束 5 秒后再发一批，每批最多 50 条，空批次刷新心跳。业务端以 observations 和 export_revision 生成待发送标志，中心返回成功后才更新已确认版本。同一应用的上报通过 feed 行串行化，版本较旧或相同的快照不能覆盖新状态。网络请求在业务事务外执行。多实例可能重复提交同一页，中心按版本去重。

工单及监控表独立于调度热表。当前未自动清理工单、历史心跳和业务差异。避免误删仍需重试或等待复查的异常。按租户监控待发送数、最早积压时间、上次完成时间、数据库行数和查询耗时。单实例理论上限约每秒 10 条变更，持续新增高于此值会积压。若出现不合法 ID、时序或状态，整批会被拒绝并重试，需核查业务库原始差异。中心从旧备份恢复后，必须与业务端已确认版本重新核对，不能仅凭心跳判定恢复完整。

回滚时先关闭业务侧 export-enabled，再关闭中心 operations-enabled，可保留新增列、表和索引。回退调度实现前停止同库所有中心，保留原有索引、任务、凭证及事件。分片和 EXPIRED 按各自升级文档协调回退，不可混用不兼容版本。

## 调度与压测

保留时间轮、5 秒预加载、数据库时间、任务版本、分组锁和分片任期校验。原窗口排序要对窗口内候选集排名。IndexedSchedule 用到期与未来两个游标，每次每个窗口轮转最多 32 个分组。先按组取恢复任务和普通任务，再依据上一页末尾的触发时间与任务 ID 续取。扫描周期内复用分组权重。派发按组进入 256 条本地锁中的一条。竞争最终由数据库锁和事务中的活动及预留配额判断。活跃状态用三次等值索引查找参与同一条聚合 SQL。分组数远超 32 时，每组再次扫描的间隔会增加，分片过滤和不可用路由也可能增加实际检查行数。LIMIT 只约束返回行数。应在真实库核对执行计划及慢查询。

在项目根目录使用 JDK 17。普通 verify 跑缩小规模的演练。大样本建议使用独立测试进程。

```sh
mvn -o clean verify
node --check kairos-admin-ui/app.js
node --test kairos-admin-ui/operations.test.mjs
mvn -o -pl kairos-core -am -Dtest=CapacityDrillTest,FaultDrillTest,ShardLeaseTest#twoCentersDrainTenThousandDueTasksAcrossHandoff -Dkairos.drill.inventory=1000000 -Dkairos.drill.burst=100000 -DargLine=-Xmx3g -Dsurefire.failIfNoSpecifiedTests=false test
```

本地 H2 MySQL 模式的组合源码结果如下。两组数据独立生成，测试进程不连接真实 MySQL。

| 场景 | 结果 | 统计边界 |
| --- | --- | --- |
| 100 万调度记录，10 万同一时刻到期 | P50 0.284 ms，P95 0.361 ms，P99 0.493 ms | 单组相同首批 500 条，预热 3 次，采样 100 次，仅扫描 |
| 10 万已到期任务，两个中心接管分片 | 35.938 秒，回调 100000，尝试 100000，成功 100000，UNKNOWN 0，调度残留 0 | 造数后计时，真实仓储和调度器，进程内回调，未计网络和业务写库 |
| 写库断连、执行器离线、开始后丢失响应 | 2 项通过 | H2 连接异常、空目录及超时注入。验证恢复后去重、结果不明时禁止盲重试 |

功能分支与含过期恢复的组合版分别执行全量测试，143 项和 234 项通过，均无跳过。组合版含 9 项进程退出恢复测试。开发中未优化的两次功能分支演练在 1000 秒超时，剩余 47266 和 10719 条。线程栈和 H2 EXPLAIN ANALYZE 显示配额聚合曾扫描同组历史数据。两种版本间的对照仅用于定位瓶颈，不能作为 MySQL 吞吐承诺。

## 真实故障演练步骤

测试源码里的 RecoveryProbe 复用正式客户端。只在专用、可恢复的预发集群手工运行，使用两个中心、同一权威写库和专用无业务副作用的 `kairos.drill` v1 处理器。处理器应按业务键持久记录调用和去重后的效果次数，成功后返回 SUCCESS。凭证仅授权测试组提交与查询。探针只提交和观察任务，不修改网络或数据库拓扑。

1. 在 IDE 使用 kairos-client 测试类路径运行 `io.github.scorpioaeolus.kairos.client.RecoveryProbe`，参数 `--isolated-drill 50`。通过独立环境变量注入 KAIROS_DRILL_URL（HTTPS）、KAIROS_DRILL_NAMESPACE、KAIROS_DRILL_APP（以 drill- 开头）和 KAIROS_DRILL_TOKEN。保护凭证，不写入命令行、日志或仓库。
2. 首轮无故障建立基线。以后每轮只注入一种故障。记录 run、计划时间和 Ready 提示，60 秒内未完成提交则废弃该轮并跟踪残留。任务将在同一时刻触发。探针最多观察约 15 分钟。任何异常状态、提前触发、多次业务开始或未完成都需核查。
3. 写库切换由测试环境 DBA 在触发前执行受控主备切换。记录主库身份、复制位点、旧主隔离、连接池恢复时间和已确认任务集合。出现双写或丢失确认任务立即停止演练。
4. 网络分区由测试环境故障平台隔离一个中心与写库，保持超过分片租期并观察新任期。另起一轮在执行器开始后阻断回传，恢复链路后核查迟到证据和 UNKNOWN。预期出现 UNKNOWN 时探针会以失败退出，必须核实实际业务凭证，禁止自动重放。
5. 执行器下线测试在触发前停止专用实例并等注册超时。确认任务仍可查询，恢复注册后观察积压清空。另测中心全部中断 10 分钟，使用独立 SKIP 策略用例检查过期任务不会关单。探针默认 RUN_ASAP，不能代替这项检查。
6. 使用[检查脚本](../scripts/mysql/check-operations.sql)中对应库的查询，按 run 核验提交、尝试、业务效果、工单和终态。每个业务键最多一次有效副作用。异常时先恢复网络、确认单写权威、停止注入和新提交，保留证据。真实验收须记录提交数、缺失数、重复效果数、触发 P99、最大滞后、数据库 CPU、锁等待、连接池和恢复时间。

## 复核记录

| 等级 | 位置与影响 | 状态 |
| --- | --- | --- |
| BLOCK | ScopeFilter.java:70、OperationsController.java:23、OperationsService.java:40，机器上报和人员认领存在跨组误操作风险 | 已加上报专权、双向作用域匹配、读写分权与组校验。HTTP 与跨组拒绝测试通过 |
| BLOCK | OperationsStore.java:14、AuditExporter.java:40、OperationsService.java:55，乱序、响应丢失及审计失败可能覆盖差异或留下未审计认领 | 已用事务、版本单调更新与条件认领保护，重放和回滚测试通过 |
| MUST_FIX | IndexedSchedule.java:25、JdbcTaskRepository.java 的 withinQuota，窗口排序及同组历史扫描放大了持锁耗时 | 已改用索引扫描与合并统计。H2 复测通过，仍需核实真实 MySQL 执行计划 |
| ADVISORY | ClusterMonitor.java:27、AuditExporter.java:24，心跳和摘要上报不能证明业务效果完整 | 保留上述验收步骤。真实主备切换、分区、业务幂等和持续峰值尚未验证，无远端 CI 结果 |
