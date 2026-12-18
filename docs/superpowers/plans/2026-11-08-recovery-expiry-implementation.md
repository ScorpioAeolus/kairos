# Recovery and Expiry Implementation Plan

> **For agentic workers:** Use superpowers:subagent-driven-development for independent core/client tasks; root integrates contracts, server/UI, process tests and whole-branch review. User authorization overrides commit steps: NO implementation commits, push or merge.

**Goal:** Recover durable tasks across abrupt process termination while expiring only provably unstarted business and keeping uncertain effects UNKNOWN.
**Architecture:** Shared TaskTiming policy and EXPIRED protocol; authoritative JDBC transitions and bounded independent expiry scanning; executor pre-invocation checks, scheduler readiness and process-level recovery proofs. Retain existing MySQL/Netty/outbox, no new middleware.
**Tech Stack:** Java17 / Boot3.3.13 / JDBC / Netty / H2 / native ES modules.
**Spec:** docs/superpowers/specs/2026-11-08-recovery-expiry-design.md

## Global Constraints

Branch bugfix/recovery_expiry20261108; main=c0bbf027dc7009ba8140562697f1144c9cf1ea17 must not move. No external DB changes, production service start, implementation commits or remote writes. Existing user config/credentials outside repository stay untouched. All tests use H2/local loopback and bounded child processes. Check branch before edits. No DB/HTTP side effects or complex control flow in streams/lambdas added; touched paths use named helpers and loops.

## Review Focus

1. Expiry vs start atomic race and exact boundary; never erase uncertain RUNNING effects.
2. No-executor/full-quota/paused group and long valid prefix cannot starve expiry convergence.
3. Recovery attempts bypass business start deadline but not total budget; expired evidence remains intact.
4. Clock skew / delayed permit / crash after business commit never licenses blind repeat or false confirmed expiry.
5. Abrupt child exit and lost acknowledgement must preserve task/idempotency/outbox truth independently of close hooks.

## Task 1 — Shared contracts (root)

Files common/TaskStatus.java, TaskResult.java; new TaskTiming.java and TaskTimingTest.java.
- [x] RED test exact start boundary, RUN_ASAP, recovery exemption, saturated total deadlines and new SKIP validation without breaking legacy deserialization.
- [x] GREEN add EXPIRED immutable terminal, Outcome.EXPIRED + factory; TaskTiming.processingDeadline(TaskView), startDeadline(TaskView,boolean), expiredBeforeStart(TaskView,long,boolean), validateSubmission(TaskRequest,long).
- [x] Verify common tests; freeze signatures for agents. Existing JSON/Checks reused, no new serializer.

## Task 2 — Authoritative recovery/expiry (core implementer)

Files core repository/interface/scheduler and tests; SQL only if genuinely required.
- [x] RED tests for missing independent expiry, start after cutoff, claim without available quota, recovery exemption, EXPIRED receipt/archive/purge, legacy SKIP diagnostic, bounded progress.
- [x] GREEN TaskRepository.expireDue(int limit,long budgetMillis) default0; JDBC scan cursor with candidate/time bounds and task-then-attempt lock order. Non-recovery unstarted expiry only; EXPIRED completion validated with DB time else UNKNOWN. Add terminal handling everywhere and legacy request validation only on new submit.
- [x] TaskScheduler.configureRecovery(int recoveryBatch,int expiryBatch,long expiryBudgetMillis,int overdueBatch,int futureBatch); scan expiry and leases then separately bounded due/future loading. Provide HealthSnapshot health(long staleMillis,long startupGraceMillis), fields ready/reason/lastSuccess/lastAttempt; distinguish not-started/closed/future-aborted/stale/initial grace.
- [x] Verify core suite including concurrency and new bounds. H2 SQL-order proof is not live-MySQL isolation proof.

## Task 3 — Executor pre-invocation boundary (client implementer)

Files client runtime + tests only (shared contracts root-owned).
- [x] RED reproduce deadline crossing after successful start/status, including callback never entered, total budget and recovery exemption.
- [x] GREEN reuse TaskTiming; no callback after pre-invocation cutoff. Report EXPIRED only known unentered; center independently validates. Ambiguous result continues UNKNOWN, physical slot retained until actual exit. Preserve timeout/late result separate files and retry identities.
- [x] Verify client/starter tests including existing replay/nonblocking constraints; do not add inbound persistent queue.

## Task 4 — Server/UI integration (root)

Files server config/properties/new scheduler health indicator/tests, UI app.js, Dockerfile and operations docs.
- [x] RED readiness semantics and config validation; GREEN configurable per-scan recovery100, expiry100, expiryBudget100ms, overdue1000, future1000; readiness stale30s/grace30s. JVM process diagnostics documented and opt-in deployment exit-on-OOM, no catch-OOM continue loop.
- [x] Integrate EXPIRED count/filter/detail/rerun and explicit SKIP/cutoff fields in submit dialog; users must see failure vs expired separately. Admin rerun uses new task and audit; update touched DB streams to loops.
- [x] Verify server API lifecycle, static JS syntax and bounded real-H2 browser smoke. Do not start user's MySQL-backed service.

## Task 5 — Process crash proofs (root or dedicated test implementer)

Only test fixtures + Maven test support when necessary; use child JVM, file H2 WRITE_DELAY=0, temp outbox and durable business ledger.
- [x] Create barrier-driven child fixtures at wheel loaded, dispatch queue, claimed, start permitted, business committed, result persisted, result acknowledged.
- [x] Kill child forcibly / Runtime.halt rather than close, reopen database/runtime, assert reload, old-token rejection, UNKNOWN after uncertain effect, late/dedup receipt, persisted result replay with no new business invocation. Bound wait and heap/process lifetime, always reap children.
- [x] Add isolated real OOM child where practical; distinguish OOM proof from deterministic forced-exit proofs.

## Task 6 — Acceptance and audit

- [x] Update architecture/operations/acceptance with new behavior, coordinated upgrade, rollback and limitations; no historical results presented as current fixes.
- [x] Full clean verify after implementers freeze, sum actual reports, inspect complete staged/unstaged/untracked diff against main, reuse/call-chain review per code-and-audit.md.
- [x] Fresh independent whole-branch review; close BLOCK/MUST_FIX with reproductions and rerun affected/full tests as needed. Do not recommend merging with open findings.
- [x] Verify main pointer unchanged, repair branch, empty index/no repair commit/no remote. Record ledger with test evidence and rulings.

## Evidence / Rulings

- Baseline clean verify 89 tests green, /tmp/kairos-baseline-20261108.log; main root commit only was expressly authorized.
- Ruling: remain in current checkout on approved branch, no worktree; initial snapshot clean and no user source changes to isolate. Shared writes separated by module.
- Ruling: protocol EXPIRED requires coordinated center/client upgrade, no automatic status translation to old FAILED. No schema enum columns exist; avoid DDL unless tests/evidence require it.

### Implementation ledger (2026-11-08, before final acceptance)

- Contracts RED missing TaskTiming/EXPIRED, GREEN common7 /tmp/kairos-timing-green.log.
- Core RED invalid SKIP accepted / post-claim cutoff start allowed; GREEN core52 + common7 /tmp/kairos-core-expiry-final.log. Added independent bounded cursor, DBtime verification, atomic deadline checks, EXPIRED archive/tombstone and recovery preservation.
- Client RED3 delayed permission budget/cutoff failures, GREEN client18 + common7 /tmp/kairos-client-final.log.
- Server rerun RED EXPIRED rejected; GREEN new deadline+audit and readiness/config/API /tmp/kairos-server-integrated.log. Extracted AdminTaskService and removed touched DB streams, keeping existing Controller constructor compatibility.
- Process crash9 GREEN /tmp/kairos-crash-tests-20261108.log; includes actual32MiB OOM, forced exits, separate business ledger, persistent H2 and original result replay. No production defect RED claimed for already-existing crash invariants.
- Ruling: EXPIRED rerun must explicitly renew SKIP deadline; changing task id alone cannot reactivate an expired business window. Root exposed renewal in API/UI; old history immutable.
- Ruling: first-success scan is required for readiness even during startup grace; grace diagnoses startup without falsely reporting ready. Liveness remains independent.
- Ruling: no DDL required; existing string status columns support EXPIRED. Coordinated protocol upgrade documented, no user MySQL touched.
- Review client/common: no confirmed BLOCK/MUST_FIX; advisory deterministic clock injection/alarm-entry race coverage remains limited. Root full-suite escalation needed for HTTP listener and Mockito attachment; sandbox-denied review-only JsonHttp result is not counted as a passing test.

### Whole-branch audit fix pass

- BLOCK found/closed in task review: Handler-origin EXPIRED could falsely certify unentered business. Client RED2 then GREEN20 /tmp/kairos-client-reserved-expiry-{red,green}.log; normalize both normal and late results before persistence.
- Final reviewer: BLOCK recovery starvation behind samegroup older waiting backlog; MUST_FIX zero expiry cursor progress when candidate query exceeds budget; MUST_FIX Service-level overview SQL. Regressions and fixes in progress, no merge recommendation.
- Ruling: add optional AttemptView.serverTime DBsample and retain legacy8argconstructor/serverTime0; preserve compatibility but legacy gateways retain old clock assumptions. Newclient derives separate entry vs execution monotonic budgets from sent-before-RPC anchor, subtracting full RTT conservatively. Entry includes lease/business/processing/execution, watchdog includes only processing/execution so valid started business and renewed lease are not cut short. Cost: some slow requests conservatively becomeUNKNOWN; cannot extend authority or fake certainty.
- Ruling: EXPIRED describes current unstarted attempt, not absence of historical effects. Prior explicitRETRY attempts remain recorded; UI wording corrected, unknown effects stillneverexpired.
- UI browser RED found missing expired summary and old normalization lowercasing status count keys. Added EXPIRED summary and scoped normalization preserving count enums; existing visual palette unchanged.

### 最终集成验证与复审

- 2026-11-08全量`JAVA_HOME=...jdk-17... mvn -o clean verify`：142项，0失败/错误/跳过，56.840秒，日志`/tmp/kairos-recovery-latest-verify.log`。此结果覆盖此前修复，不作为随后跨组排序修正的最终证据。
- 独立复审确认关闭：Handler返回EXPIRED的BLOCK、慢候选查询零推进MUST_FIX、概览SQL分层MUST_FIX；serverTime单调预算解决原时钟ADVISORY。短事务lambda只包含顺序调用及单if审计，不属于复杂lambda，无需机械抽取。
- 新发现待关闭：全局recovery优先排序可让离线恢复组占满批次，饿死健康组；需保持跨组group_rank优先、同组recovery优先并补回归。
- 浏览器验收及独立视觉复核通过。临时18091预览停止；8090/18091均未监听，用户MySQL未连接。变更及新增文本42路径凭证候选扫描无命中，diff空白检查通过。

- 跨组回归RED：`/tmp/kairos-core-crossgroup-red.log`和`/tmp/kairos-core-crossgroup-cap1-red.log`；GREEN core61/common9，`/tmp/kairos-core-crossgroup-final.log`。due/future独立分组轮转、组内恢复优先、due复用有界派发池，单槽保护到期提示。独立复审确认跨组/快扫描取消饥饿关闭，未新增BLOCK/MUST_FIX；最终全量重跑中。

- 最后跨组修正后全量第一次失败：进程恢复queue窗口的`pendingCount>0`断言依赖到期提示停留，due直接派发后可能已经forget，属于旧测试观察竞态。日志`/tmp/kairos-recovery-final-accepted-verify.log`。测试改为等待原task进入ExecutorDirectory的真实派发屏障；future wheel/OOM仍检查内存提示，数据库事实与零业务副作用断言保留，未削弱恢复语义。

- 最终验收：`/tmp/kairos-recovery-accepted-final.log`，clean verify 145项（common9/core61/client25/starter5/admin13/server27/samples5），0失败/错误/跳过，BUILD SUCCESS，55.834秒。原进程测试竞态已通过定向9项和最新全量重新验证。所有BLOCK/MUST_FIX独立复核关闭；无合并建议或合并授权。
- 交付状态：分支bugfix/recovery_expiry20261108；main/HEAD仍为c0bbf027dc7009ba8140562697f1144c9cf1ea17，index空、无remote、修复未提交。8090/18091均关闭；用户MySQL和本地密钥配置未操作。真实MySQL/跨机/持久卷/容量/升级验收缺口保留。
