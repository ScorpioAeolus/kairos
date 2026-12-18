# 跨中心调度分片与只读对账

本版本包含分片租约、EXPIRED、恢复预算、损坏记录隔离和有界结果上报。分片和业务侧对账可独立启用。

## 一笔订单如何接管

订单 10:00 创建，10:30 应关单。中心 A 已提前 5 秒装入时间轮，随后进程退出。未派发的调度记录仍在 MySQL 中。中心 B 在数据库租约失效后接管分片，下一次扫描仍按 10:30 的原计划处理。A 即使恢复，旧时间轮里的代次也不能在新的所有权下抢占。若 A 已提交 DISPATCHING，B 不会直接重新派发。执行器仍用原令牌申请开始，后续由原尝试的租约和核实流程处理。

中心停机十分钟后，是否继续处理取决于任务策略。订单关单应在业务事务中核对版本、到期时间和支付状态。过时提醒使用 SKIP 和绝对截止。中心和执行器均在开始前复核截止时间。回执丢失时按业务操作键查主库。已付款、已续期和关单成功必须有可区分的业务结果。

## 分片协议与边界

* 现有任务版本和组锁可以协调同一任务的竞争，但不能减少多中心重复预加载。ShardLeases 复用仓储的 JdbcTemplate、TransactionTemplate 与数据库时钟。每个中心使用随机进程 ID。64 个槽由任务 UUID 首字节模 64 决定。同一应用的任务可落在多个中心。
* 每轮扫描在恢复之后刷新租约。-1 行只串行化分配。当前中心获取所有空闲分片，其他中心后续从超额持有者接手，按进程 ID 排序分配余数。正常续租不改变代次。每次转移或过期重领都增加代次。超过 64 个中心的额外实例可能无分片。
* 过期积压、未来窗口和游标查询都在 SQL 内按所持分片过滤。提交接口只把本机有权处理的提示放入时间轮。提交到非持有者可能多等一轮扫描。分片转移后本地快照到下次刷新前可能过时。
* 抢占顺序为本机准入锁、分片行、任务行、分组行。使用 FOR UPDATE 校验 owner、epoch、租期，创建尝试后再核对数据库时间，超时回滚。提交完成后才发送 HTTP。单独传 ID 的旧抢占入口在分片模式拒绝执行。分片切换不能撤销已经发出的业务调用。
* 租期 10 秒，默认扫描间隔 1 秒，分片模式最多 2500 毫秒。故障接管还受扫描时长、锁等待、数据库恢复和积压影响。10 秒不构成恢复时限。过期收敛和失联尝试恢复仍由全局扫描及逐任务锁保护。分组游标扫描的实际检查行数与单一热门组配额锁等待仍需在 MySQL 上实测。
* 假定所有中心使用同一权威写库。主库切换丢已提交事务、多主同时可写、数据库时钟大幅回拨超出当前保证。执行幂等与业务凭证仍不可省略。

## 启用与回退

默认关闭。无需 Redis。未启用时沿用现有表结构。严禁在旧版中心运行期间在线切换。新版启动会检查分片表和配置的一致性，旧版没有这项防护。维护前备份并停掉所有中心，核实数据库指向、DDL 权限、建索引空间和锁等待。先在独立 MySQL 8 验证环境演练。脚本不创建数据库，应用不执行 DDL。

先核对调度 ID。异常行应查明来源并处理，不能直接删除。

```sql
SELECT task_id FROM kairos_schedule
WHERE CHAR_LENGTH(task_id)<2 OR LEFT(task_id,2) NOT REGEXP '^[0-9a-f]{2}$'
LIMIT 100;
```

一次性手工执行 [中心分片迁移](../scripts/mysql/migrations/20261217-shards.sql)。检查分片表共有 65 行，包含 -1 和 0 至 63，再在全部中心配置以下参数。

```yaml
kairos:
  server:
    sharding-enabled: true
    scan-millis: 1000
```

分批启动同版本中心。观察 kairos.shards.owned、kairos.shards.rejected、kairos.scan.last.success.epoch.millis、kairos.tasks.oldest.overdue.millis。指标需要接入受控监控系统。稳定后用[中心只读检查](../scripts/mysql/check-scheduling.sql)的最后一条确认 64 个有效租约。本机计数可能滞后，不能单凭相加判断分片丢失。其余语句按命名参数绑定租户和毫秒时间窗，仅供授权运维执行。单次最多返回 100 行，先核对查询计划。

回退时停全部中心，确认旧进程不会复活，保留任务表和所有尝试。可将 kairos_scheduler_shard 重命名为独立备份表，关闭所有中心的开关再重启。生成列、约束和索引可以保留。再次启用前停所有中心，恢复原分片表并核对代次，避免重复跑迁移或重置 epoch。部分 DDL 失败需逐项检查实际结构。

## 只读对账

按[可靠投递接入](transactional-delivery.md)启用业务库发件箱和执行凭证。新表脚本包含两个对账索引。已安装旧表的环境只补以下索引，先检查是否存在。

```sql
CREATE INDEX idx_outbox_audit ON kairos_outbox(namespace,application,scheduled_at,id);
CREATE INDEX idx_receipt_task ON kairos_execution_receipt(namespace,application,task_id);
```

通过 Spring 注入 DeliveryReconciler，或手工传入 KairosTemplate 和 client::find。账号需具备同一应用的任务查询权限。由业务控制台或定时作业在业务事务外调用，默认不自动轮询。可选用[自动巡检与异常复查](automatic-reconciliation.md)。

```java
List<DeliveryReconciler.Observation> page =
    reconciler.inspect(fromMillis, untilMillis, lastCursor, 25);
```

时间窗左闭右开，首次游标传 null。每页 1 至 100 行，使用最后一项的 cursor 续查，空页结束。遇到 CENTER_UNAVAILABLE 提前返回，记录故障并退避，修复后从故障项之前的游标重查。跨系统读取不在同一快照，定期回扫重叠时间窗。复用 KairosClient 查询、业务库请求校验和 JSON 解析。输出只含时间游标、记录 ID 和分类，不输出载荷或业务结果原文。

| 结果 | 处理 |
| --- | --- |
| NOT_SENT、DEAD、INVALID_OUTBOX | 排查投递延迟、拒绝原因、请求完整性。保留原记录 |
| CENTER_UNAVAILABLE、NOT_FOUND_OR_PURGED、CENTER_CONFLICT | 核对权限、连接、历史保留策略和原始任务身份。404 不能证明从未执行 |
| WAITING、ACTIVE、UNKNOWN、FAILED、TERMINAL | 分别核查等待、在途、未决、失败及其他非成功终态。超出处理预算后按订单主库核实 |
| RECEIPT_UNCONFIRMED | 已有成功凭证，中心尚未显示成功。检查迟到结果、尝试和核实记录 |
| SUCCESS_WITHOUT_RECEIPT、RECEIPT_CONFLICT | 核实业务幂等键、人工重跑、凭证损坏或重复，禁止据此自动重放 |
| CONFIRMED | 对应任务的请求相符，中心成功且存在一份匹配业务键和类型的成功凭证。不能据此断言订单实际被关闭 |

对账从 Outbox 出发，只按同一应用和任务 ID 查执行凭证。无法发现从未写 Outbox 的订单，也无法自动关联复用旧操作键的新任务。业务方须补充订单主表与 Outbox 的缺失对账。外部库存、通知、支付等系统的结果需各自核实。

## 验证与审查

在 Java 17 下执行 mvn -o clean verify。ShardLeaseTest 覆盖两个中心分担扫描、三个中心并发分配、旧代次、抢占期间过期回滚、接管在途执行、损坏分片和双中心一万任务。TransactionalDeliveryTest 包含事务一致性、中心未确认、凭证缺失或冲突、跨应用过滤、分页和中心不可用。H2 进程内回调只验证本次测试条件。

| 等级 | 位置和状态 |
| --- | --- |
| BLOCK 已修复 | ShardLeases.java 154–165 与 JdbcTaskRepository.claim。旧时间轮由持有者和代次复核拦截。抢占超租约回滚 |
| MUST_FIX 已修复 | JdbcTaskRepository.java 351–375。备用 load 入口曾让双中心读出两份完整集合，已统一过滤并复测 |
| MUST_FIX 已修复 | 20261217-shards.sql 3–11。异常分片前缀可能导致解析错误，新增数据库约束和回归 |
| ADVISORY | DeliveryReconciler.java 39–91。逐条读取中心，每页限量，中心超时后提前返回。大窗口需限速并观测查询负载 |
| BLOCK 生产验收未关闭 | ShardLeases.java 69–110、154–165 与 ExecutionReceipts.java 34–79。需在目标 InnoDB 上验证迁移、索引、锁等待、主库切换与提交丢回包。还需在真实订单系统验证支付及续期竞态、下游幂等、重复投递和停机恢复 |

验收时同时做单中心、双中心不分片和双中心分片对照，保持并发数、回调耗时和连接池相同。记录到期至授权与业务提交的分位延迟、扫描行数、锁等待、未决数和对账差异。不能仅凭本地完成数推断生产吞吐或行业排名。
