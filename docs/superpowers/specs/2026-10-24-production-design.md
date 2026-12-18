# Kairos 中心化可靠性与控制台设计

状态：用户在2026-10-24批准最新技术方案并要求继续实施。此文固定执行契约，替代2026-10-22草案中不一致的部分。

## 目标与约束

Java17、Spring Boot3.3.13、MySQL、Netty时间轮，独立中心与业务执行器。每小时5000～10000任务，并验证同秒10000条。无Redis、无自动DDL、无外部数据库操作；仅H2内存测试。当前目录无Git元数据，直接复用，不初始化或推送Git。

业务正确性由业务状态、幂等条件更新及业务outbox保证。框架保存任务和执行证据，不承诺外部副作用恰好一次。

## 已选择的架构

继续中心推送模式，执行器快速接收后异步申请开始许可、执行业务、落盘回传。5秒滚动预加载和1秒扫描；待调度索引与完整任务分开；原子抢占创建执行尝试。中心按组公平派发、限制在途量和失败实例退避。未开始派发明确BUSY时撤销旧尝试、短退避，不再等待30秒；结果未知不盲目换实例。

其他考虑：引入MQ会增加基础设施；按中心分片租约首版不是必要条件，后续测得数据库竞争再添加。保留多中心逐任务竞争，集群配额须在数据库事务内校验，不能仅依赖每节点内存计数。

## 共享协议

TaskRequest保持旧构造器兼容，新增taskType和TaskPolicy。TaskPolicy含executionTimeoutMillis、maxProcessingMillis、lateDeadlineAt、latePolicy(RUN_ASAP/SKIP)、retryBaseMillis、retryMaxMillis、unknownPolicy(MANUAL/VERIFY)、maxRecoveryAttempts。默认30秒执行上限、24小时自动处理预算，未知结果默认人工。绝对deadline优先，订单outbox使用固定scheduledAt。

Execution与TaskRef新增recovery标记，旧构造器默认false。CompletionReceipt有APPLIED、DUPLICATE、LATE_RECORDED、REJECTED；有效迟到结果保存完整证据但不覆盖当前状态。AttemptView用于开始响应丢失后查询当前尝试；含attemptId/taskId/instanceId/state/leaseValid/leaseUntil/executionDeadlineAt/result。

GroupPolicy含accepting、dispatching、maxInFlight、weight、maxPerExecutor。默认允许、组64、权重1、实例16。

## 状态与恢复

WAITING/RETRY_WAIT在schedule中；DISPATCHING/RUNNING不在schedule中。开始许可校验当前令牌、实例和租约，幂等。executionDeadline独立于lease，心跳不能延长执行截止。执行超时或失联转UNKNOWN；声明VERIFY且未超核实次数和总预算时，可派发recovery执行，调用Handler.recover；默认UNKNOWN需后台核实。旧线程可能继续，业务必须幂等，物理执行容量直到线程退出才释放。

## 数据与清理

四张旧表保留，新增schedule、idempotency、group_runtime（共享准入锁和配额）及历史归档。终态不可原地激活；人工重新运行创建关联新任务。同库归档和删除可同短事务；外部归档不得持锁等待网络。清理只处理超过保留时间且不可变的SUCCEEDED/FAILED/CANCELLED，锁任务再关联，限批量/耗时/速率，UNKNOWN保留。独立幂等记录在请求最大重放窗口内继续防重。

## 后台

新增admin模块与随server打包的静态前端。DB会话、BCrypt、HttpOnly cookie、可配置Secure/SameSite与CSRF。角色权限和用户分组共同授权。命名空间、执行器组、用户/角色/授权、应用凭证、审计均持久化。机器凭证不授予后台或人工resolve权限。应用入口凭证哈希；中心到执行器密钥AES-GCM加密，主密钥环境注入；轮换支持过渡期。初始化管理员通过显式CLI；无默认密码，无自动创建。

后台页面：登录、概览、任务列表/详情/核实、分组、执行器、凭证、用户/角色、审计。前端不引入新框架与构建依赖，使用浏览器原生ES模块和CSS，保证可随JAR部署。

## 验证

先回归锁阻塞、文件损坏、迟到结果与许可响应丢失，再验证schedule不漏、BUSY旧令牌失效、deadline、核实预算、分组公平与集群配额、清理幂等、登录CSRF/越权/密钥轮换。最终完整Maven构建、HTTP链路、10000峰值和浏览器桌面/移动检查。真实MySQL、真实支付协议及部署网络仅交付验收脚本/清单，不擅自连接。
