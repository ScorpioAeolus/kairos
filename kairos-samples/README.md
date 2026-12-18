# 订单超时样例

本模块使用内存订单和内存业务 outbox，仅用于演示和测试；重启会丢失数据，不能用于生产。Kairos 执行器结果 outbox 与订单业务 outbox 是两个独立的数据边界。

先按[样例步骤](../docs/architecture-and-usage.md#9-运行订单样例)配置 `KAIROS_TOKEN` 和 `KAIROS_EXECUTOR_TOKEN`，分别用于向中心提交和验证中心派发。运行 `OrderSampleApplication`。`POST /sample/orders/{id}` 创建订单和超时事件，固定在订单创建时间后 30 分钟触发。重复创建同一 ID 返回原订单，不延后原截止时间。`POST /sample/orders/{id}/pay` 支付，`GET /sample/orders/{id}` 查看状态。后台 relay 每秒尝试提交业务 outbox；网络请求不占用订单锁。

`OrderBook` 在同一临界区写入订单和业务 outbox，模拟数据库事务。生产实现必须在同一数据库事务提交订单行和业务 outbox 行；不能先提交订单，再单独向 Kairos 发请求，否则进程崩溃会漏任务。推荐流程：

1. 订单事务计算并存储 `expires_at = created_at + 30 minutes`，同时写业务 outbox。事件保存完整 TaskRequest，使用绝对 `scheduledAt=expires_at`，不使用相对 `delayMillis`。
2. 独立 relay 在短事务中认领一批 outbox 记录，释放锁后调用 Kairos。确认提交成功后标记事件已发送；失败或响应丢失保留事件，使用相同 payload、scheduledAt 和 idempotencyKey 重试。不要在每次重试时重算 `now + 30 minutes`。
3. 示例幂等键为 `order.timeout:{orderId}:v{version}`。订单延期必须递增版本并在同一事务写入新事件；旧任务保持旧版本，不能关闭新版本订单。业务 outbox 唯一约束和 Kairos 幂等保留窗口必须覆盖提交重放窗口。
4. 处理器用数据库条件更新关闭订单，例如 `UPDATE orders SET status='CLOSED', version=version+1 WHERE id=? AND status='UNPAID' AND version=? AND expires_at<=?`。支付也必须通过条件更新与关闭互斥，且支付渠道最终状态须在业务事务中核实。重复回调、已支付、已关闭、版本过期均不能再次产生关闭副作用。
5. 条件更新返回 0 时，读取权威订单状态区分未到期、已支付、已关闭、版本过期和不存在。未到期可返回 RETRY；不存在或无法核实返回 UNKNOWN。业务锁和幂等条件承担副作用正确性，不能依赖框架恰好一次执行。

`OrderTimeoutHandler.recover` 只查最终业务状态，不再次执行关闭。已支付、已关闭或版本已变更表示旧超时尝试无需继续；仍未支付或订单不存在返回 UNKNOWN，留待人工核实。本样例声明 VERIFY 策略，仅演示有界核实入口，并不把未知结果当成可盲目重执行业务。

运行测试：`mvn -pl kairos-samples -am test`。测试覆盖条件过期、支付保护、重复幂等、旧版本保护、固定绝对截止时间和只读恢复。
