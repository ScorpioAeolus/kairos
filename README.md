# Kairos

Kairos 是基于 Netty 时间轮和 MySQL 的一次性延迟任务平台。调度中心负责在任务到期后发起回调，业务应用用 Spring Boot Starter 注册 Java 处理器。以订单 30 分钟超时为例，中心通知订单服务检查订单，订单服务根据支付状态、到期时间和版本决定是否关单。

**运行环境** · Java 17 · Spring Boot 3.3.13 · MySQL 8.0.17+ · 无需 Redis

## 从这里开始

| 目标 | 文档 |
| --- | --- |
| 理解部署方式、时序、状态流转与故障恢复 | [架构设计与使用说明](docs/architecture-and-usage.md) |
| 本地跑通订单超时和支付保护 | [构建与启动](#构建) · [订单样例](kairos-samples/README.md) |
| 将订单事务与任务提交绑定，保存业务执行凭证 | [可靠投递与批量回执](docs/transactional-delivery.md) |
| 部署多个中心，配置抢占与分片租约 | [分片接管与回退](docs/sharding-and-reconciliation.md) |
| 检查投递异常与回执差异 | [业务库对账](docs/automatic-reconciliation.md) · [工单、拓扑和故障演练](docs/operations-and-drills.md) |
| 评估生产接入 | [运行边界](#运行边界) · [运维手册](docs/operations.md) · [验收范围](docs/operations-and-drills.md#调度与压测) |

## 任务如何触发

```mermaid
flowchart LR
    P[业务提交方] -->|固定截止时间与幂等键| C[调度中心集群]
    C <-->|任务、调度索引、租约| D[(中心 MySQL)]
    C -->|预加载未来 5 秒| W[Netty 时间轮]
    W -->|到期后校验并抢占| C
    C -->|异步派发| E[业务执行器]
    E -->|申请开始许可、上报结果| C
    E -->|条件更新与幂等凭证| B[(业务数据库)]
    U[管理后台] -->|任务时间线与异常工单| C
```

业务系统应使用稳定的幂等键和条件更新保护副作用。进程退出后，中心从 MySQL 重建调度。已经开始但结果不明的任务进入 `UNKNOWN` 核实流程。过时即无价值的提醒可以配置 `SKIP` 和最晚开始时间。

## 管理后台

默认启用任务查询、执行器管理和权限管理。开启[可选运维功能](docs/operations-and-drills.md)后，可从异常工单进入任务时间线。下图使用演示数据。

![异常工单与对账差异](docs/images/operations.png)

[集群拓扑预览](docs/images/cluster.png) · [手机端预览](docs/images/phone.png)

## 工程结构

```text
kairos-common                 共享模型与 HTTP 协议
kairos-core                   时间轮、仓储、竞争控制、恢复及归档清理
kairos-client                 提交客户端、Handler、执行器、结果 outbox
kairos-spring-boot-starter     业务应用自动配置及执行器入口
kairos-spring-jdbc             业务库事务发件箱、执行凭证及只读对账
kairos-admin                  会话、RBAC、分组、凭证与审计
kairos-server                 独立部署的中心，集成后台 API 与静态页面
kairos-admin-ui               原生 ES modules 管理界面，无 Node 构建依赖
kairos-samples                订单条件过期与业务 outbox 内存示例
scripts/mysql                 人工执行的初始化和升级 SQL
```

业务应用不引入中心的 JDBC 或时间轮。仓储按职责组织，未按 MySQL/Redis 拆模块。本地 SDK 调度方案保留在 [归档](docs/archive/2026-10-22-embedded-sdk-design.md)。早期设计见 [生产技术方案](docs/superpowers/specs/2026-10-24-production-design.md)。

## 构建

Java 17、Maven 3.6.3+，运行使用 MySQL 8.0.17+。当前 Spring Boot 3.3.13。

```bash
mvn clean verify
```

测试使用内存 H2 与本机回环 HTTP，不连接外部 MySQL。测试监听本机端口需要操作系统许可。H2 压测不能代替真实 MySQL 容量验收。

## 初始化中心库

选定空数据库后，手动执行 [schema.sql](scripts/mysql/schema.sql)。它聚合 core/admin 表，不创建数据库、账号或默认管理员。现有 v1 数据库使用 [core 升级](scripts/mysql/migrations/20261024-core.sql) 和 [admin 升级](scripts/mysql/migrations/20261024-admin.sql)，不要重复执行初始化脚本。升级需停中心及旧执行器、备份并核对 SQL，详见 [运维说明](docs/operations.md)。

存量数据库还需核对[扫描索引升级脚本](scripts/mysql/migrations/20261218-scan.sql)。新库已经包含这两个索引。分片、业务库可靠投递和运维看板各自有独立的开关和脚本，默认关闭。

应用 `spring.sql.init.mode=never`，不自动执行 DDL，也没有自动迁移器。初始化与升级脚本均为一次性人工操作。

## 启动

以下示例用于本地空库。先替换占位符，并通过安全方式注入密钥。已有管理员时跳过初始化命令，沿用原主密钥。

```bash
export KAIROS_COOKIE_SECURE=false  # 仅限本地 HTTP 调试
export KAIROS_DB_URL='jdbc:mysql://127.0.0.1:3306/kairos?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&characterEncoding=UTF-8'
export KAIROS_DB_USERNAME='kairos_app'
export KAIROS_DB_PASSWORD='<数据库密码>'
export KAIROS_MASTER_KEY='<Base64 编码的随机32字节AES主密钥>'
export KAIROS_BOOTSTRAP_PASSWORD='<至少12字符且不超过72字节的初始密码>'
java -jar kairos-server/target/kairos-server-0.1.0-SNAPSHOT.jar --initialize-admin admin
unset KAIROS_BOOTSTRAP_PASSWORD
java -jar kairos-server/target/kairos-server-0.1.0-SNAPSHOT.jar
```

初始化命令只写首个管理员，要求用户表为空，不建表、不启动服务。主密钥可通过 `openssl rand -base64 32` 生成，必须安全备份且所有中心一致。

默认端口 8090，访问 `/admin/`。Cookie 默认 Secure，生产通过 HTTPS；仅本机 HTTP 调试可设 `KAIROS_COOKIE_SECURE=false`。登录后创建分组、配置允许注册的执行器主机，再生成应用凭证。API token 与执行器 executionSecret 分开，明文只返回一次；无默认凭证。旧静态凭证默认禁用。

启动后检查 [readiness](http://127.0.0.1:8090/actuator/health/readiness)，再打开[本地管理后台](http://127.0.0.1:8090/admin/)。样例分组使用 `demo/order-service`，允许执行器主机 `localhost`。

业务端使用 `kairos.client.token` 调中心，`kairos.client.executor-token` 校验中心派发。具体配置与订单接入见 [样例](kairos-samples/README.md)。

## 运行边界

- 任务量基线为一小时 5,000～10,000；集中峰值取决于数据库、回调耗时及配额，超出吞吐时有排队延迟。
- 超过计划时间默认恢复补执行；显式 SKIP 配合最晚开始时间，确认未开始的失效任务进入 EXPIRED。已执行或结果未知不直接判为过期。
- 心跳租约与业务执行截止时间独立；超时进入 UNKNOWN，默认人工核实。选择 VERIFY 时调用只读 `recover`，不能盲目重做业务。
- 终态可归档并按保留期清理；UNKNOWN 和活跃数据保留。独立紧凑幂等记录不自动删除，因此仍需监控长期体积。
- 客户端结果 outbox 必须使用实例独占、可持久化、支持原子 rename 与目录 fsync 的磁盘；磁盘异常停止新任务接收。

[运维与生命周期](docs/operations.md) · [验收记录](docs/acceptance.md) · [恢复与失效验收](docs/acceptance-recovery.md) · [管理 API](kairos-admin/README.md)

停机、OOM、过期策略、恢复批次和探针配置见 [异常退出运维说明](docs/operations.md#2026-11-08停机恢复失效与进程异常)。
