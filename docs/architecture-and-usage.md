# Kairos 项目架构与使用说明

2026-12-18 更新。本文面向接入业务的开发人员和运行调度中心的运维人员，描述当前代码已实现的能力。详细配置与限制见 [运维说明](operations.md)，接口权限见 [管理 API](../kairos-admin/README.md)。

## 1. 项目定位

Kairos 是中心化的一次性延迟任务平台。例如订单创建30分钟后，中心触发业务应用中的 `order.timeout` 回调；具体是否关闭订单，由业务根据订单状态、版本和支付事实决定。

中心独立部署，负责保存任务、计时、竞争抢占和派发。业务应用引入客户端 Starter，负责执行本地 Java Handler 和回报结果。客户端不是本地调度中心，不扫描任务表，也不在业务应用中维护计时时间轮。旧本地SDK调度方案已归档。

当前使用 Java17、Spring Boot3.3.13、MySQL 和 Netty 时间轮，不依赖 Redis，不包含 Cron 或脚本执行。设计基线为一小时5,000～10,000个任务；集中到期时的延迟取决于数据库、执行器及下游业务吞吐，不保证所有任务在同一毫秒执行，也不承诺分布式副作用恰好一次。

## 2. 总体架构

```mermaid
flowchart LR
    P[业务应用] -->|同一事务写订单和发件箱| B[(业务 MySQL)]
    B --> R[OutboxRelay]
    R -->|幂等提交| C[调度中心集群]
    P -->|直接提交、查询或取消| C
    C <-->|任务、调度索引、尝试、租约| D[(中心 MySQL)]
    C -->|未来 5 秒| W[Netty 时间轮]
    W -->|到期抢占| C
    C -->|有界异步 HTTP 派发| E[Starter 执行器]
    E -->|开始许可与心跳| C
    E --> H[业务 Handler]
    H -->|条件更新和执行凭证| B
    E --> O[实例独占的持久结果目录]
    O -->|批量回执与迟到证据| C
    B --> Q[业务侧对账线程]
    Q -->|查询中心任务、可选上报差异摘要| C
    A[管理后台] -->|会话、CSRF 与分组权限| C
```

中心 MySQL 保存任务事实。内存时间轮只保存可以重建的调度提示。共享模式下多个中心可能装载同一任务，抢占事务通过锁和任务版本判定派发权。开启[分片模式](sharding-and-reconciliation.md)后，中心只加载自己持有的槽位，抢占时还需校验租约和任期。所有中心必须共用一个权威写库。

### 三个需要分别处理的故障窗口

| 发生故障的时机 | 恢复依据 | 应用侧的责任 |
| --- | --- | --- |
| 订单已提交，中心还没收到任务 | 业务库内与订单同事务写入的 Outbox | 使用同一请求、绝对时间和幂等键重投 |
| 已进入时间轮，中心进程退出 | 中心库调度索引和尝试租约 | 根据业务语义选择补执行或过期跳过 |
| 业务已完成，中心尚未收到成功回执 | 执行器持久结果目录、业务执行凭证与订单状态 | 先只读核实，避免重复关单或重复通知 |

直接提交可以独立使用。订单等关键流程建议接入[事务发件箱和执行凭证](transactional-delivery.md)。业务应用访问自己的写库。中心只接收任务、回执及可选的差异摘要，无需订单库连接权限。

## 3. 工程模块与依赖

| 模块 | 职责 | 关键入口 |
|---|---|---|
| `kairos-common` | 任务、策略、执行尝试及结果协议 | `TaskRequest`、`TaskPolicy`、`Execution`、`TaskResult` |
| `kairos-core` | 仓储、时间轮装载、抢占、恢复、归档与清理 | `TaskScheduler`、`TaskRepository`、`JdbcTaskRepository` |
| `kairos-client` | 提交客户端、Handler、执行器运行时、结果outbox | `KairosClient`、`DelayTaskHandler`、`ExecutorRuntime` |
| `kairos-spring-boot-starter` | 业务自动装配、注册和执行HTTP入口 | `KairosAutoConfiguration`、`ClientProperties` |
| `kairos-spring-jdbc` | 可选的事务投递、执行凭证、对账与摘要上报 | `KairosTemplate`、`ExecutionReceipts`、`ReconciliationWorker`、`AuditExporter` |
| `kairos-admin` | 管理员、会话、角色、分组授权、凭证及审计 | `AdminService`、`AdminController`、`AdminBootstrap` |
| `kairos-server` | 中心启动、机器API、后台API及各模块装配 | `KairosServerApplication`、`ServerConfiguration` |
| `kairos-admin-ui` | 中文后台页面，原生ES模块与CSS | `index.html`、`app.js`、`styles.css` |
| `kairos-samples` | 订单过期、条件更新及业务outbox内存样例 | `OrderBook`、`OrderTimeoutHandler` |

依赖关系为 server 组合 core/client/admin/common，starter 组合 client/common。基础接入引入 starter，业务库集成额外引入同版本的 kairos-spring-jdbc。MySQL 实现在 core 仓储层，不按数据库产品额外拆模块。

前端资源在构建时进入中心 JAR 的 `static/admin`，无需单独启动 Node 或部署前端服务。

## 4. 一个任务如何执行

1. 提交方指定分组、回调名称与版本、业务标识、幂等键、业务参数和触发时间。中心在事务内保存任务、调度索引及幂等记录，提交后尝试立即装载近期待执行任务。
2. 默认每1秒扫描，滚动预加载未来5秒。时间轮默认50毫秒 tick、最多20,000个内存项；积压与未来任务有分别的装载预算。
3. 时间到达后，中心锁定任务、取得分组准入锁，再检查当前版本、状态和组/实例配额，创建独立尝试。普通一致性读取在组锁后执行，避免 MySQL 默认 RR 隔离级别的旧快照突破配额。
4. 中心通过有界异步HTTP派发到支持相应回调版本的执行器。执行器快速接收或返回 BUSY，业务逻辑不占用中心线程。
5. 执行器向中心申请开始许可并核对尝试状态、租约与绝对执行截止时间。不能确认许可与期限时，不执行回调。
6. 执行器在工作线程调用 Handler。业务结果先写持久结果outbox，再向中心上报；响应丢失可安全重传。
7. 中心校验尝试令牌和当前任务状态，记录结果。明确RETRY进入下次调度；失联或业务结果不明进入UNKNOWN。终态历史可在保留期后归档。

### 状态含义

| 状态 | 含义与后续处理 |
|---|---|
| `WAITING` | 等待触发 |
| `DISPATCHING` | 已抢占并派发，尚未确认业务开始 |
| `RUNNING` | 已取得开始许可 |
| `RETRY_WAIT` | 等待一次已明确允许的重试 |
| `UNKNOWN` | 无法确认业务结果；默认等待人工核实 |
| `SUCCEEDED` | 已确认成功 |
| `FAILED` | 已确认失败或结束处理 |
| `CANCELLED` | 待执行任务已取消 |
| `EXPIRED` | 确认当前待执行尝试未开始业务且超过允许开始时间/处理预算；与业务执行失败分开 |

待执行状态允许取消，取消不能撤回已经发生的业务副作用。终态不原地重新激活；后台“创建新的执行任务”生成新任务、新幂等键并保留来源审计。

### 三种不同时间

| 时间 | 用途 |
|---|---|
| `scheduledAt` | 业务期望触发的绝对UTC时间戳，毫秒 |
| 执行租约 | 判断当前执行器是否仍可联系，通过心跳维持 |
| `executionDeadlineAt` | 当前业务执行的绝对截止时间，心跳不能延长 |

默认执行上限30秒，总自动处理预算24小时。策略还可配置迟到处理、重试退避和UNKNOWN核实次数。完整字段见 [TaskPolicy](../kairos-common/src/main/java/io/github/scorpioaeolus/kairos/common/TaskPolicy.java)。

## 5. 数据模型与历史生命周期

基础中心库初始化脚本包含 21 张表。分片模式额外使用 `kairos_scheduler_shard`。运维功能额外使用 `kairos_ops_feed`、`kairos_ops_issue` 和 `kairos_ops_node`。业务库独立部署和升级。

| 表/表组 | 用途 |
|---|---|
| `kairos_task` | 完整任务请求、时间及当前状态 |
| `kairos_schedule` | 待触发索引，与完整业务参数分离 |
| `kairos_task_attempt` | 每次派发、执行令牌、租约、截止时间与结果 |
| `kairos_task_event` | 状态变化事件 |
| `kairos_executor` | 执行器地址、能力与心跳 |
| `kairos_group_runtime` | 跨中心的分组准入锁 |
| `kairos_idempotency` | 独立请求指纹及回执，历史清理后继续防重 |
| `kairos_task_archive` / `kairos_attempt_archive` / `kairos_event_archive` | 终态归档 |
| `kairos_attempt_evidence` | 独立迟到结果证据 |
| `kairos_admin_*`（10张） | 命名空间、用户、角色、权限、授权、会话、分组、凭证和审计 |

同一 namespace 内幂等键唯一。同键同请求返回已有任务或最终回执；同键不同请求拒绝。应让业务事件的键稳定且包含必要业务版本，不要每次提交重试生成随机键。

自动维护默认关闭。启用后默认在完成7天后归档，在归档90天后清理历史，约保留至少97天；两项分别按 `finished_at`、`archived_at` 计算。只处理不可变终态，活跃任务和UNKNOWN保留。按任务短事务、候选数、关联行数和合作式时间预算限制清理负载。

任务列表查询热表；归档期内可按任务ID定位详情。最终清理后历史详情不再可查，过期迟到报告收到REJECTED。紧凑幂等墓碑和审计没有自动删除策略，应监控长期体积，不能用直接删除热任务的SQL绕过仓储事务。

## 6. 构建并启动中心

在仓库根目录使用 JDK 17 和 Maven 3.6.3+。先确认 `mvn -v` 中的 Java 版本，再运行 `mvn clean verify`。测试使用 H2 和本机回环 HTTP。运行中心需要单独准备 MySQL 8.0.17+。

1. 新库由管理员选定空数据库并执行一次 [schema.sql](../scripts/mysql/schema.sql)。已有数据库先检查[迁移与备份要求](operations.md)和[新增索引与可选表](operations-and-drills.md)，避免重复初始化。应用不执行 DDL。
2. 按[启动示例](../README.md#启动)设置数据源和主密钥。只在用户表为空时运行一次 `--initialize-admin admin`。保留主密钥，随后移除临时管理员密码环境变量。
3. 启动中心，等待 `curl -fsS http://127.0.0.1:8090/actuator/health/readiness` 返回 UP。登录[管理后台](http://127.0.0.1:8090/admin/)。本地 HTTP 调试需要 `KAIROS_COOKIE_SECURE=false`，生产使用 HTTPS 和默认安全 Cookie。

## 7. 后台首次配置

1. 在“执行器分组”创建 namespace=`demo`、application=`order-service`，允许主机填 `localhost`，与样例 advertised-address 对应。主机按精确字符串校验，`localhost` 和 `127.0.0.1` 不是同一项；两者都要用时分别填写。
2. 配置接收提交、是否派发、最大在途、每实例上限及调度权重。默认组并发64、单实例16。空主机列表可用于纯提交分组，但不能注册执行器。
3. 在“应用凭证”为分组创建凭证。样例需要 `task:submit`、`task:read`、`task:cancel`、`executor:register`、`executor:report`；只提交的应用可按需缩减。
4. 安全保存一次性展示的 `token` 和 `executionSecret`。前者用于业务到中心，后者用于中心到执行器；Starter应分别配置。
5. 在“角色与授权”创建操作角色，并给用户同时分配权限和分组。普通用户必须同时满足操作权限和数据范围；机器凭证没有人工核实权限。

“延迟任务”可查询、查看详情及取消待执行任务。“待核实任务”用于核对UNKNOWN；确认已完成、确认终止或确认可以安全重试时都需填写依据。取消和核实操作与审计同事务保存。凭证可轮换，旧值过渡时间0～3600秒，期间完成执行器配置更新。

### 可选的异常工单与对账

按[运维手册](operations-and-drills.md)分别启用中心运维和业务侧摘要上报。上报凭证需要 `audit:report`。登录后选择分组，先检查差异、上报时间和对账窗口，再点击任务 ID 查看事件时间线。未关联任务的工单使用 Outbox ID 回查业务库。工单认领只记录负责人和审计，不会触发业务回调。

## 8. Spring Boot业务接入

先将本项目构建产物安装到本机Maven仓库，或发布到团队仓库；当前没有假设已发布公共仓库：

```bash
mvn install
```

业务工程引入：

```xml
<dependency>
  <groupId>io.github.scorpioaeolus</groupId>
  <artifactId>kairos-spring-boot-starter</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

以支持Servlet的Java17/Spring Boot3应用为例：

```yaml
kairos:
  client:
    enabled: true
    center-url: http://127.0.0.1:8090
    namespace: demo
    application: order-service
    token: ${KAIROS_TOKEN}
    executor-token: ${KAIROS_EXECUTOR_TOKEN}
    executor-enabled: true
    advertised-address: http://localhost:8081
    outbox-directory: /var/lib/order-service/kairos-results
    concurrency: 16
```

`advertised-address` 必须从中心可达，与业务HTTP监听端口一致，并在分组主机白名单中。多实例各自使用独占持久outbox目录。仅作为提交客户端时设 `executor-enabled: false`，无需提供执行地址或Handler。

### 提供回调

将 `DelayTaskHandler` 实现注册为Spring Bean；回调按 `name()` 和 `version()` 匹配，业务参数从 `execution.task().request().payload()` 获取。最小结构：

```java
@Component
public class OrderTimeoutHandler implements DelayTaskHandler {
    private final OrderService orders; // 业务自己提供的持久化服务

    public OrderTimeoutHandler(OrderService orders) {
        this.orders = orders;
    }

    public String name() { return "order.timeout"; }
    public int version() { return 1; }

    public TaskResult execute(Execution execution) {
        // 业务侧实现：校验参数版本、订单版本、到期时间和支付状态，
        // 用条件更新关闭，并按查询到的事实返回结果。
        return orders.closeExpiredConditionally(execution.task().request());
    }

    public TaskResult recover(Execution execution) {
        // 只读核实实际结果，不能在UNKNOWN后盲目再次关闭。
        return orders.verifyTimeoutOutcome(execution.task().request());
    }
}
```

这里的 `OrderService` 是业务接口示意，不是Kairos提供的类。可运行实现见 [OrderTimeoutHandler](../kairos-samples/src/main/java/io/github/scorpioaeolus/kairos/samples/OrderTimeoutHandler.java)。

| Handler返回值 | 含义 |
|---|---|
| `TaskResult.success()` | 已确认本次处理成功，包括业务幂等判定无需再处理 |
| `TaskResult.retryAfter(ms, reason)` | 明确可安全重试，受次数与总预算约束 |
| `TaskResult.failure(reason)` | 确认终止，不再自动执行业务 |
| `TaskResult.unknown(reason)` | 事实不确定，进入核实流程 |

未分类异常按未知处理。EXPIRED结果保留给执行器确认未调用Handler的路径；业务Handler返回EXPIRED会降为UNKNOWN，不能靠返回值证明自己未执行。选择 `unknownPolicy=VERIFY` 才会在预算内调 `recover`；默认MANUAL。Handler忽略中断时可能继续产生副作用，框架保留实际线程占用并独立记录迟到证据，不能代替业务幂等。

### 提交、查询与取消

注入 `KairosClient`，下面使用兼容构造器和默认策略：

```java
record TimeoutCommand(String orderId, long expectedVersion) {}
long expiresAt = orderCreatedAt + java.time.Duration.ofMinutes(30).toMillis();
TaskRequest request = new TaskRequest(
    "demo", "order-service", "order.timeout", 1,
    orderId, "order.timeout:" + orderId + ":v1",
    expiresAt, null,
    Json.write(new TimeoutCommand(orderId, 1)), 1, 3);
TaskView submitted = kairosClient.submit(request);
TaskView current = kairosClient.find(submitted.id());
// 仅在业务决定撤销时调用 kairosClient.cancel(submitted.id())
```

示例使用 `io.github.scorpioaeolus.kairos.common.Json` 序列化参数。`scheduledAt` 与 `delayMillis` 必须且只能提供一个；时间戳单位毫秒，payload最多64KiB。`businessKey` 用于查询，不替代 `idempotencyKey`。回调名需与Handler完全一致。

订单应使用固定的 `createdAt + 30min` 绝对时间。生产应在订单事务内写业务outbox，relay使用保存的同一TaskRequest重试；不要用每次 `now + 30min` 重算，也不要仅在订单提交后发一次HTTP就认为可靠。业务outbox与执行器结果outbox用途不同：前者防漏提交，后者防丢结果。

## 9. 运行订单样例

先按第7节创建 `demo/order-service` 分组并生成两种密钥，然后在项目根目录执行：

```bash
export KAIROS_TOKEN='<后台生成的token>'
export KAIROS_EXECUTOR_TOKEN='<后台生成的executionSecret>'
export KAIROS_CENTER_URL='http://127.0.0.1:8090'
export KAIROS_EXECUTOR_ADDRESS='http://localhost:8081'
java -jar kairos-samples/target/kairos-samples-0.1.0-SNAPSHOT.jar
```

另一个终端：

```bash
# 创建订单及30分钟过期事件，relay提交延迟任务
curl -X POST http://localhost:8081/sample/orders/order-001
# 查询订单
curl http://localhost:8081/sample/orders/order-001
# 测试已支付订单不会被超时任务关闭
curl -X POST http://localhost:8081/sample/orders/order-001/pay
```

在后台查看执行器注册、回调 `order.timeout v1` 和对应任务。样例为内存订单/内存业务outbox，重启丢失数据，不能用于生产。详细事务与条件SQL说明见 [样例指南](../kairos-samples/README.md)。

## 10. 集群、容量与常见排查

中心共享MySQL与同一主密钥，业务实例注册不同执行地址并使用独占持久卷。配额在数据库组锁内检查，执行器再按真实物理线程容量拒收；BUSY短退避，网络结果未知不盲目换实例重执行业务。5秒预加载控制驻留量，不能消除大峰值所需的处理时间。

结果outbox要求支持原子rename和目录fsync，坏文件逐个隔离；磁盘失败停止新接收。不要在尚未回传完成时删除outbox或随意更换实例目录。

| 现象 | 优先检查 |
|---|---|
| 无法登录 | 中心日志、数据库连接、管理员状态；HTTP本机调试的Secure Cookie设置 |
| 401 | token是否正确、过期、撤销或已超出轮换过渡期 |
| 403 | 分组与机器权限、用户角色+组授权、CSRF，以及执行器精确主机白名单 |
| 任务一直WAITING | 分组派发开关、回调名称与版本、执行器心跳、扫描成功时间及配额 |
| 派发收到401 | 业务端executor-token是否等于该组当前executionSecret |
| UNKNOWN增长 | 实际业务事实、执行期限、心跳/网络和磁盘；不要直接批量重试 |
| 结果迟迟未同步 | outbox待回传/隔离文件、中心可达性和报告权限 |
| 集中峰值延迟 | 最老逾期、DB锁等待/连接池、组配额、执行器并发及下游耗时 |
| 按业务键查不到旧任务 | 热表列表不包含归档；保留期内使用任务ID定位 |

健康入口包含 `/actuator/health`、`/actuator/health/liveness` 和 `/actuator/health/readiness`，不公开全部指标端点。readiness在调度器尚无成功扫描、停顿或异常终止时不可用。归档与清理开关、指标名、告警建议及真实MySQL集群验收步骤见 [运维说明](operations.md) 与 [验收记录](acceptance.md)。

[容量与故障验收记录](operations-and-drills.md#调度与压测)区分了百万调度记录的索引读取和十万到期任务的双中心派发。真实 MySQL 锁等待、网络分区及业务幂等性仍需在独立预发环境验证。

## 11. 停机与OOM恢复补充

超过触发时间不等于业务失效。默认RUN_ASAP补执行；SKIP必须设置不早于scheduledAt的lateDeadlineAt，中心和执行器开始前复核，失效未执行任务进入EXPIRED。独立过期扫描不依赖执行器/配额，过期列表和详情可单独查询；重跑需新截止、新任务和新幂等键。

内存装载只保存可重建提示，未抢占即崩溃不会删除数据库schedule；未获许可的尝试通过租约回收，已获许可的未知效果保留UNKNOWN。结果已落盘则重启重传，业务已提交但尚未落结果的空窗必须查询业务事实。只读recover不因业务开始期限已过而被禁止，仍受总处理预算限制。

后台提交弹窗可选择补执行或过期跳过，展示最晚业务开始时间。新增EXPIRED需要中心/客户端协调升级，不应把旧JAR直接用于新状态/结果文件。恢复批次、保留未来任务容量、探针、OOM参数与回退步骤见 [运维说明](operations.md#2026-11-08停机恢复失效与进程异常)。
