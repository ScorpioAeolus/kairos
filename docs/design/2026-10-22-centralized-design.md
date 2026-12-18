> 历史草案：与最新实现不一致时，以 [2026-10-24技术方案](../superpowers/specs/2026-10-24-production-design.md) 及 README 为准。

# Kairos 中心化延迟任务设计草案

日期：2026-10-22（Asia/Shanghai）。状态：已按用户指令进入实现，当前实现与验证见 ../implementation-notes.md。历史本地 SDK 方案已归档至 ../archive/2026-10-22-embedded-sdk-design.md。

## 目标与范围

Kairos 独立部署调度中心，业务通过客户端提交一次性延迟任务，通过业务进程内的执行器接收触发并调用注册 Handler。中心维护持久化任务、时间轮、路由、执行尝试和结果。业务执行器不扫描任务库、不启动时间轮、不直接访问中心数据库。

按每小时 5000～10000 个任务设计，同时验证集中到期峰值。追求较低触发延迟，不承诺未经测量的延迟指标。首版采用 MySQL 与 Netty HashedWheelTimer，保留仓储接口，不实现 Redis、本地调度模式、Cron、广播、脚本执行和完整 Web 管理界面。

## 参考依据

参考 XXL-JOB 的调度中心与执行器分离、执行器注册、远程触发、异步结果回传机制，不依赖或复制其代码，不提供其协议兼容承诺。

- https://github.com/xuxueli/xxl-job
- https://github.com/xuxueli/xxl-job/blob/2.4.1/xxl-job-admin/src/main/java/com/xxl/job/admin/core/thread/JobScheduleHelper.java
- https://github.com/xuxueli/xxl-job/blob/2.4.1/xxl-job-core/src/main/java/com/xxl/job/core/biz/ExecutorBiz.java
- https://github.com/xuxueli/xxl-job/blob/2.4.1/xxl-job-core/src/main/java/com/xxl/job/core/thread/TriggerCallbackThread.java

## 工程与依赖

- kairos-common：共享任务 DTO、状态枚举、协议消息、错误码；无数据库、Netty 时间轮或 Spring 依赖。
- kairos-core：中心调度内核，含时间轮适配、滚动装载、执行尝试状态机、路由、恢复、仓储接口及 MySQL 实现。依赖 common。仓储实现按 repository/mysql、repository/redis 分包，Redis 后续再增加。
- kairos-client：提交、查询、取消客户端，以及执行器、Handler 契约、注册心跳、业务线程池、结果回传。依赖 common，不依赖 core，不访问任务数据库。
- kairos-spring-boot-starter：客户端配置、Handler Bean 发现、执行器生命周期、内部 HTTP 端点。依赖 client。
- kairos-server：可独立启动的 Spring Boot 调度中心，含对外 API、内部协议接口、鉴权、配置与部署资源。依赖 core。
- kairos-samples：业务接入与独立提交方示例。

父工程负责版本和依赖管理，沿用 api-decouper 的 Maven 聚合与 samples 风格。Java 与 Spring Boot 的具体版本在实现计划中确定，不因参考工程而自动沿用旧版本。

## 业务契约

提交内容包括 namespace、application、callback、handlerVersion、businessKey、idempotencyKey、scheduledAt 或 delay、payload 和 payloadVersion。中心生成 taskId。同命名空间内提交幂等键唯一；重复键且输入一致返回原任务，输入不同拒绝。

callback 定位业务进程内的 Handler。执行器注册自身支持的回调及版本，中心只路由到匹配实例。执行器实例 ID 在每次进程启动时重新生成，避免重启后复用旧身份。Handler 返回成功、明确可重试、终止失败；未分类异常与失联进入结果未知处理，不能默认推断副作用未发生。

查询支持任务 ID、业务标识、回调类型、状态和时间范围的有界分页。取消仅允许尚未派发的 WAITING、RETRY_WAIT 任务，以条件更新与派发竞争；已派发或运行中返回不可取消，不承诺中断业务。

## 数据模型

任务表 kairos_task 保存归属、回调、参数、计划时间 scheduled_at、next_trigger_at、状态、版本、当前尝试标识、重试策略、创建及完成时间。单独的执行截止 expire_at 暂不启用，避免与计划到期时间混淆。

执行尝试表 kairos_task_attempt 保存 attempt_id、task_id、execution_token、目标实例、阶段、租约、实际开始结束时间、结果摘要。每次业务重试创建新尝试；同一尝试的网络重发复用原标识。

执行器注册表 kairos_executor 保存实例地址、能力、最后心跳和 draining 状态。任务事件表 kairos_task_event 记录状态变化、人工恢复及取消操作。任务状态与当前执行尝试转换在同一短事务中提交。

候选索引包括任务的 (namespace,status,next_trigger_at,task_id)、(namespace,application,business_key,task_id)，以及尝试的 (status,lease_until,attempt_id)。实际查询计划与索引由 MySQL 集成验证确定。参数和错误摘要限制大小，终态历史提供可配置保留与清理策略，未终结任务不得按历史保留规则删除。

## 时间轮与中心集群

每个中心节点拥有一个时间轮，分页加载未来一小时待调度任务，启动时同时恢复逾期任务。周期补充窗口、遗漏任务和过期执行租约。提交完成后立即装入接收节点的时间轮。调度引用按任务和版本去重；旧引用到期时重新校验仓储。

初始 tick 建议 50ms，可配置，需通过端到端测量确认。时间轮线程仅投递轻量通知；数据库抢占与网络派发使用隔离的有界工作池。容量不足不能丢弃持久化任务，保留后续恢复入口并暴露积压。

多个中心节点共享仓储，各自预加载，到期按任务状态、版本、仓储时间原子抢占。抢占只创建 DISPATCHING 尝试，不因装载而取得所有权。首版不做选主和分片租约，未来可扩展按分片装载。时间轮使用相对等待，仓储校验绝对到期与租约；时钟偏差和校时跳变需要监测及重校准。

## 执行协议

执行器通过 HTTP 注册和心跳，首版轮询选择支持目标 callback/version 的健康实例。中心必须可达执行器内部地址。按应用授权并校验任务归属，使用应用凭证和受保护的网络传输（首版协调重启轮换），拒绝未授权注册与派发。

1. 中心原子抢占任务，持久化 DISPATCHING、attemptId、executionToken 与目标实例后提交事务。
2. 中心发送执行请求；执行器先预留有界执行容量，按 attemptId 去重，重复请求返回现有状态。
3. 执行器准备执行时，向中心申请开始许可。中心校验当前尝试、执行器身份和有效租约，原子转换为 RUNNING。执行器收到许可才调用 Handler；许可响应丢失时查询或重试同一尝试的许可，不直接执行业务。
4. 执行器上报运行心跳，续租必须校验当前尝试与令牌。
5. 执行结果使用相同身份回传。中心幂等写入终态或重试等待，执行器收到确认后清理待回传结果。

执行器提供结果缓冲与重试，首版采用本地文件持久化待回传结果，容器重建可丢失本地文件时必须按结果未知恢复，不能声称结果绝不丢失。本地去重仅辅助减少重复，不能提供跨故障恰好一次。

## 状态与恢复

任务状态：WAITING → DISPATCHING → RUNNING → SUCCEEDED；明确允许重试则进入 RETRY_WAIT，再创建新尝试；明确终止失败进入 FAILED；未派发任务可进入 CANCELLED；无法确认结果进入 UNKNOWN，等待核实或按显式配置的幂等重试策略恢复。

执行器明确拒绝且没有开始许可时，可安全结束该尝试后另选实例。派发超时后先查原实例或重发同一尝试；仅在原尝试被原子撤销、旧令牌不能再获取开始许可后，才创建新尝试。已获开始许可但失联时，不能证明业务未执行，进入 UNKNOWN。任务类型可明确声明允许至少一次重试，否则保留待核实。

旧执行结果不得覆盖新的当前尝试，记录为迟到事件。租约和开始许可不能阻止已经获得许可的旧进程在暂停后恢复执行；业务必须使用稳定 taskId 或业务幂等键保护副作用。Java 中断不保证 Handler 已终止。

## 提交可靠性与事务

中心提交成功表示中心任务事务已提交；客户端超时后用相同幂等键重试或查询。提交重试不可重置原任务的相对延迟，应按原请求一致性规则返回原任务。

业务数据库与中心数据库没有共同本地事务。业务需要订单与任务可靠联动时，采用业务本地 outbox 后转发中心，payload 与绝对 scheduledAt 在业务事务中确定，避免转发延迟延长原定业务超时时间。首版提供接入说明和示例，不自动注入业务 outbox 表。

## 观测与验收

观测到期至派发、到期至实际开始的延迟分位数，窗口装载覆盖、逾期积压、派发失败、结果未知、回传积压、租约恢复和执行器容量。注册心跳间隔与任务运行租约分别配置。

验证集中到期 10000 任务时的积压与延迟；多中心竞争；提交超时幂等；重启恢复；执行器满载；派发成功但响应丢失；开始许可响应丢失；结果回传丢失；旧令牌写回；取消与派发竞争；租约过期后旧进程恢复。测试必须区分调度正确性与业务幂等责任。

## 首版交付边界

交付 Maven 多模块工程、MySQL 建表脚本、独立中心启动与部署配置、客户端 Starter、提交查询取消 API、执行器注册和心跳、Netty 时间轮、结果回传、恢复策略、指标及 samples。完整图形控制台、Redis 实现、Cron、脚本、多语言 SDK、任务迁移和本地化模式留待后续明确需求。
