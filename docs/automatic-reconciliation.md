# 业务库自动对账与异常复查

## 一笔 30 分钟超时订单

订单 10:00 创建，Outbox 记录 10:30 到期。按默认配置，10:31 之后的巡检窗口会纳入它。若中心显示 SUCCEEDED，但订单库没有对应的成功凭证，巡检记录 SUCCESS_WITHOUT_RECEIPT。之后补齐凭证并核对通过，异常转为 RESOLVED。若中心改为取消，异常保留为 CENTER_CONFLICT。整个过程不执行关单、不重提任务、不修改 Outbox 或凭证。

这项能力运行在有权读取订单业务库的应用中。调度中心无需访问订单库。默认只向中心发起已授权的任务详情查询。启用[摘要上报](operations-and-drills.md)后，还会发送当前应用的差异摘要与对账进度。巡检进度和异常摘要存放在同一个业务写库。没有接入业务凭证的应用应保持关闭。

## 部署

1. 先完成[事务投递和业务凭证接入](transactional-delivery.md)。老表补齐[对账索引](sharding-and-reconciliation.md)。中心凭据需要同应用任务查询权限。确认业务库使用统一时区和同一权威写库。
2. 手工在业务库执行一次 [business-reconciliation.sql](../scripts/mysql/business-reconciliation.sql)。只增加进度表和异常表，不创建数据库。为应用提供这两张表的 SELECT、INSERT、UPDATE 权限。不得让不同中心环境共用同一个 namespace 和 application 的进度。
3. 在已有 Spring Boot 配置上按需开启。仅开启巡检不需要分片迁移。已启用 JDBC 投递的应用应先确认 Outbox 中的存量记录，投递线程与巡检独立运行。

```yaml
kairos:
  jdbc:
    enabled: true
    receipts-enabled: true
    reconciliation:
      enabled: true
      interval-millis: 1000
      grace-millis: 60000
      lookback-millis: 3600000
      overlap-millis: 60000
      page-size: 25
```

巡检默认关闭。开启时先检查所需表和列，缺失时应用启动失败。关闭巡检并重启即可回退，保留两张表及所有未决记录。调用方若穷举 Finding 枚举，需处理新增的 FAILED 和 OUTBOX_MISSING。原任务协议、中心接口和执行器不变。

## 运行机制

- 首次扫描截止点为业务库当前时间减去宽限期，默认往前查一小时。按计划时间和 Outbox ID 排序，范围左闭右开。每页最多 100 条。已打开的窗口上界固定，重启后从已保存游标续查。时间单位均为毫秒。
- 扫完整个窗口后回退一个重叠区间，等待约半个重叠区间后推进上界。即使停机时间超过初始回看长度，后续扫描仍从上次边界继续。晚于重叠期才插入的历史记录、更早的存量记录需要手工补查。没有写入 Outbox 的订单无法从本表发现。
- 同一作用域每页竞争一次 30 秒租约。HTTP 期间不持有数据库事务，10 秒后停止发起新查询，已经发出的请求仍可占用时间。写入时锁定进度行，核对随机所有者和租约，异常与游标同事务提交。中途退出可能重复读取，失去所有权的旧实例不能覆盖新进度。
- 遇到 CENTER_UNAVAILABLE 时本页停止。只有异常与进度共同落库后才越过故障记录。连续失败的页间退避从 5 秒增加至最多 60 秒。未决异常按重试时间复查，间隔从 1 分钟逐步增加至 1 小时。新窗口与复查轮转，空页可继续复查。重叠扫描也可能提前看到同一异常。
- 异常按应用和 Outbox ID 去重，存首次与最近结论、次数、时间和任务标识。正常成功不逐单存档。已有异常需要成功凭证时，中心取消不能消除矛盾。FAILED、UNKNOWN、业务成功而中心未确认等情况均需人工关注。WAITING 和 ACTIVE 表示超过宽限期仍未完成，可能仍在合法重试或执行。
- 手工重跑沿用旧操作键时，凭证可能属于原任务。需结合业务操作键查原始交易。CONFIRMED 只说明中心与任务级成功凭证相符，不能证明实际关单、支付或库存变更。

## 人工复查

通过业务系统中受权限保护的入口注入 ReconciliationWorker。Java 接口作用域固定为本应用，外层系统负责身份认证、审批与操作审计。没有新增公网管理端点。

```java
var page = worker.openIssues(null, 25);
if (!page.isEmpty()) {
    var last = page.get(page.size() - 1);
    var nextPage = worker.openIssues(last, 25);
}
boolean queued = worker.requestRecheck(outboxId);
```

人工复查只把本应用一条 OPEN 记录的下次查询时间提前。返回 false 表示无可更新记录或已排队。查询可能已经在执行，重复请求会合并。禁止据此自动重放订单。查询页按首次发现时间和 Outbox ID 排序，返回空页结束。未做自动删除或人工强制销案。定期统计异常表增长和未决时长，按审计保留要求单独安排已解决记录的归档。

## 监控与排障

应用已有 Micrometer MeterRegistry 时注册下列进程指标，不添加订单号或任务 ID 标签。未引入 Micrometer 时仍能巡检，日志只输出汇总数和异常类型。外部告警通道由部署方接入。

| 指标 | 解读 |
| --- | --- |
| kairos.audit.issues.opened / resolved | 新增或重新打开、已解决的累计数量 |
| kairos.audit.pages.committed / stale | 已提交轮次及失去所有权的轮次，含空轮次 |
| kairos.audit.poll.errors | 后台轮询异常次数 |
| kairos.audit.center.unavailable | 已记录的中心查询不可用次数 |
| kairos.audit.last.commit.millis | 本进程最近一次提交时间，待命实例可能为 0 |

监控所有实例时取最近提交时间的最大值，并结合数据库 last_complete_at 和 window_until 判断窗口是否推进。已提交空轮次不能证明没有积压。以下 SQL 参数由业务查询工具绑定。

```sql
SELECT cursor_at, window_until, last_commit_at, last_complete_at,
       consecutive_errors, next_at, lease_until
FROM kairos_audit_progress WHERE namespace=? AND application=?;

SELECT finding, COUNT(*) AS total, MIN(first_seen_at) AS oldest
FROM kairos_audit_issue WHERE namespace=? AND application=? AND state='OPEN'
GROUP BY finding;
```

## 实施审查与验收

沿用 KairosTemplate 的写库时钟、DeliveryReconciler 的身份与凭证核验、KairosClient.find 及现有 Spring JDBC 事务。投递租约管理单笔发送，不能保护跨页进度与异常的原子提交，因此增加 ReconciliationStore。未引入中心侧业务库连接或第二套 HTTP 实现。

| 等级与状态 | 证据及影响 |
| --- | --- |
| BLOCK 已修复 | DeliveryReconciler.java 129–137，ReconciliationStore.java 148–181。失败任务单独分类，异常成功证据与取消冲突时保持未决 |
| BLOCK 已防护 | ReconciliationStore.java 108–145。旧租约写入与游标跨过未落库异常会造成漏报，使用行锁及同一事务。测试覆盖旧实例回写和第二条异常写入失败 |
| MUST_FIX 已修复 | ReconciliationWorker.java 73–89。空扫描页可处理已到期复查。开启前检查所需列，避免结构不完整时持续轮询失败 |
| ADVISORY | DeliveryReconciler.java 46–67。任务查询仍按条串行，积压时观察窗口延迟、中心负载和数据库索引命中率 |
| BLOCK 生产验收未关闭 | ReconciliationStore.java 49–70、108–145 依赖业务写库锁和提交持久性。真实 MySQL 迁移、锁等待、主库切换、提交回包丢失、订单支付及续期竞态仍需在授权环境演练 |

使用 JDK 17 和 mvn -o clean verify。ReconciliationTest 通过 H2 与 Spring 上下文覆盖多实例、时窗、重启、复查、告警指标和兼容性。投递和凭证测试见 TransactionalDeliveryTest。真实生产负载与外部系统幂等性需要独立验收。
