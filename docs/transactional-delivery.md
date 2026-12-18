# 可靠投递与业务执行凭证

业务库由应用团队管理，组件不自动建库或建表。普通 submit 及原有应用无需安装此模块。

## 接入

1. 在订单数据库执行 [business-outbox.sql](../scripts/mysql/business-outbox.sql)。采用执行凭证时一并执行 [business-receipt.sql](../scripts/mysql/business-receipt.sql)。两个脚本使用 MySQL 8 InnoDB，只能由操作人员在目标业务库执行一次。切勿把订单 Outbox 放到另一个数据源。
2. 已使用 kairos-spring-boot-starter 的应用额外添加 io.github.scorpioaeolus:kairos-spring-jdbc，版本与 Starter 保持一致。应用提供 Spring JDBC 事务管理器和写库 DataSource。多数据源应用显式声明 KairosTemplate 与 ExecutionReceipts，指向同一业务库。客户端的 namespace 和 application 与模板一致。
3. 在已有 kairos.client 配置基础上设置 kairos.jdbc.enabled=true。已有可靠业务流水时可设置 kairos.jdbc.receipts-enabled=false 并自定义核实。组件默认关闭。服务启动即会重放待投递记录，首次切换前核对目标中心和应用范围。

## 订单事务

```java
@Transactional
public void create(Order order) {
    orders.insert(order);
    TaskPolicy policy = new TaskPolicy(30000, 86400000, null,
        TaskPolicy.LatePolicy.RUN_ASAP, 200, 30000, TaskPolicy.UnknownPolicy.VERIFY, 3);
    template.submitTransactional(new TaskRequest(
        "shop", "orders", "order.timeout", 1, order.id(),
        "orders:timeout:" + order.id() + ":v" + order.version(),
        order.expiresAt(), null, Json.write(new Command(order.id(), order.version())),
        1, 3, "order.timeout", policy));
}
```

方法应通过 Spring 代理调用。绝对时间为 UTC 毫秒。返回值是本地 Outbox ID。无事务、只读事务、连接自动提交、未绑定本数据源或相对延迟均拒绝写入。不要吞掉提交异常。相同命名空间与幂等键必须保持请求完全相同，冲突时回滚业务事务。订单续期要生成新版本和新键。

提交成功后唤醒投递线程，每秒补扫。每轮最多 100 条，发起新请求预算 3 秒，单个 HTTP 等待可能超过预算。每行竞争 30 秒租约，使用随机所有者标识完成条件回写。超时和回包丢失沿用原始请求重投。HTTP 400、409、413、422 和本地记录损坏进入 DEAD，需人工核对。认证错误应先修复客户端凭据。投递线程按实例串行工作，慢中心下需监控最老积压，未做吞吐承诺。

## 执行与核实

```java
public TaskResult execute(Execution e) {
    Command cmd = validatedCommand(e);
    String key = "orders:close:" + cmd.id() + ":v" + cmd.version();
    return receipts.executeOnce(e, key, () -> orders.closeIfDue(cmd));
}

public TaskResult recover(Execution e) {
    Command cmd = validatedCommand(e);
    return receipts.verify(e, "orders:close:" + cmd.id() + ":v" + cmd.version());
}
```

validatedCommand 应校验作用域、订单号、版本和载荷。executeOnce 拥有最外层本地事务，拒绝嵌套和对核实尝试执行写入。closeIfDue 必须使用同一数据源和线程，禁止 REQUIRES_NEW、异步写库或直接调用外部服务。示例条件更新如下。

```sql
UPDATE orders SET status='CLOSED', version=version+1
WHERE order_no=? AND status='UNPAID' AND version=? AND expire_at<=CURRENT_TIMESTAMP(3)
```

影响零行时读取写库核对已支付、已关闭、已续期和支付处理中状态。已确认无需执行可返回带原因的 SUCCESS，只有真正关单才写库存、优惠券和通知的业务发件箱。各下游分别去重。执行异常和非成功结果均回滚本次本地写入。只在能确认业务调用可安全重试时返回 RETRY。业务操作键由业务方保证唯一，人工重跑必须沿用同一个键。核实只读已提交的成功记录，缺证据返回 UNKNOWN。外部系统写入不在本地事务保障范围内。

## 排障与回退

```sql
SELECT status,COUNT(*) AS total,MIN(created_at) AS oldest
FROM kairos_outbox WHERE namespace=? AND application=? GROUP BY status;

SELECT id,task_id,business_key,status,retry_count,next_retry_at,lease_until,last_error
FROM kairos_outbox WHERE namespace=? AND application=? AND idempotency_key=?;

SELECT task_id,attempt_id,business_key,task_type,completed_at
FROM kairos_execution_receipt WHERE namespace=? AND application=? AND operation_key=?;
```

核对 SENT、中心任务、订单主库与执行凭证。避免批量重置 DEAD 或删除未决记录。未自动清理成功发件箱或执行凭证，保留期须覆盖重投、人工重跑和业务对账窗口。回退先暂停生产者、排空发件箱、保存未决记录和凭证，再关闭自动配置并恢复旧调用方式。

## 批量结果协议

KairosClient.receiveBatch 调用 POST /internal/attempts/results/batch，提交 1 至 50 条 Completion 数组，沿用 executor:report 身份和每次执行的信号。中心按顺序独立验证作用域、实例及令牌。结果数组按位置返回 attemptId、lateEvidence 和 receipt。空 receipt 需要重投，身份错位或条数异常时整批保留，REJECTED 隔离。旧单条接口保留。

执行器自动按最多 10 条一组上报。HTTP 404 或 405 时保留结果，后续使用单条接口直至客户端重建。

## 验证范围

TransactionalDeliveryTest 在两个独立 H2 数据源中覆盖订单与发件箱同事务、提交响应丢失、租约接管、异常回滚、同操作键竞争、核实只读、提交后唤醒和损坏数据。ApiTest 与 BatchDeliveryTest 使用本机 HTTP。真实 MySQL 复制切换、死锁、磁盘故障、外部业务幂等及满载吞吐仍需在隔离环境中验证。
