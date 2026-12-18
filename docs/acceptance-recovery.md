# 停机恢复与任务失效验收（2026-11-08）

## 交付范围

分支：`bugfix/recovery_expiry20261108`。稳定基线：`main` / `c0bbf027dc7009ba8140562697f1144c9cf1ea17`。基线指针保持不变，修复保留在工作区，未暂存、未提交、未推送或合并。

- 新增EXPIRED终态和统一时间规则；独立过期扫描不依赖执行器、配额或暂停开关，开始许可与执行器调用前均复核。
- 停机积压、未来任务、租约回收分批处理；组内核实恢复优先、组间跨轮轮转，积压与未来窗口游标独立；时间轮保护恢复位置，单槽到期提示保留派发机会。到期任务直接使用现有有界派发池，避免快扫描反复取消。
- RUNNING/UNKNOWN不被当作安全失效。业务返回EXPIRED降为UNKNOWN；迟到结果保留证据，原结果outbox重传不再次调用业务。
- 中心数据库时间样本与执行器单调耗时预算约束延迟许可；扫描就绪检查识别停顿、异常终止和未完成首次扫描。
- 后台增加失效统计、筛选、详情、SKIP截止设置和更新截止后创建新任务；原任务历史保持不变。
- 复用现有JDBC事务、Netty时间轮、HTTP网关、JSON、结果outbox与归档机制；TaskTiming抽取跨中心/客户端共同规则。无新增中间件或DDL。

## 本次验证

JDK17：`JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home mvn -o clean verify`。

最新结果：**BUILD SUCCESS，145项测试，0失败、0错误、0跳过**，耗时55.834秒。日志：`/tmp/kairos-recovery-accepted-final.log`。

| 模块 | 测试数 |
|---|---:|
| common | 9 |
| core | 61 |
| client | 25 |
| spring-boot-starter | 5 |
| admin | 13 |
| server | 27 |
| samples | 5 |

其中9项进程级测试使用独立子JVM、文件H2与业务事实表、临时持久outbox，覆盖内存加载、派发排队、抢占、开始许可、业务提交、结果落盘及确认窗口的强制退出。包含32MiB子进程真实OOM退出；不是仅调用close的恢复模拟。测试进程均有边界和回收。

关键回归先复现再修复：恢复被旧WAITING积压阻挡、满轮拒绝恢复、慢候选查询造成零推进、业务自行返回EXPIRED、延迟许可响应与慢时钟、离线恢复组阻挡健康组、单槽快扫描慢tick。证据分别见`/tmp/kairos-core-review-red.log`、`/tmp/kairos-client-reserved-expiry-red.log`、`/tmp/kairos-client-clock-red.log`；最终验证已包含这些用例。

`node --check kairos-admin-ui/app.js`通过。隔离H2预览的浏览器验收覆盖登录、无在线执行器的失效收敛、更新截止重跑、旧历史、筛选及就绪探针，桌面与390px手机端无JS错误或页面溢出。概览回归验证实际WAITING/EXPIRED计数。截图见[验收截图](images/overview.png)，独立视觉复核通过。预览18091已停止，未启动用户8090服务，未访问用户MySQL或读取其本地凭证。

## 审计与边界

完整基线差异及新增文件纳入复核；权限过滤、任务→尝试锁顺序、结果幂等、归档墓碑、事务审计和调用前检查为重点。发现的恢复饥饿BLOCK、慢查询零推进MUST_FIX、Service概览SQL分层MUST_FIX均已修复并补回归；新增跨组饥饿也已修复，独立复审确认全部BLOCK/MUST_FIX关闭，未发现新增阻断；记录于实施计划。

EXPIRED只证明当前执行机会未进入业务，不否认此前RETRY尝试的历史副作用。中断不能强制撤销外部事务；订单过期仍必须通过订单状态条件更新和业务幂等保护。核实无结论保持UNKNOWN，不自动盲重跑。

需中心、客户端/Starter及后台协调升级。旧网关缺少serverTime时保留原墙钟兼容路径，不具备新增时钟偏差保障。已有EXPIRED记录/outbox后，不可直接回退不识别该枚举的旧JAR；暂停派发、保全数据并先验证兼容回退。详见[运维与升级说明](operations.md)。

尚未验证真实MySQL隔离级别/锁等待/执行计划、跨机器断网和持久卷故障、多中心集中到期的生产容量及滚动升级。H2回归和本机进程测试不替代上述验收。基线pom已有空白风格问题属于ADVISORY，本轮未修改。

最终集成曾发现queue崩溃恢复测试的旧瞬时内存断言竞争，日志`/tmp/kairos-recovery-final-accepted-verify.log`为失败记录，不能作为通过证据。已将其改为等待原task实际进入派发路径，未来任务仍检查内存提示；数据库事实与无业务副作用检查保持。定向9项进程测试通过，见`/tmp/kairos-crash-dispatch-assertion-green.log`。
