package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.jdbc.DeliveryReconciler.*;
import io.github.scorpioaeolus.kairos.common.Checks;
import io.github.scorpioaeolus.kairos.jdbc.ReconciliationWorker.Issue;
import java.util.*;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Only progress and findings share this transaction. Center calls never hold database locks. */
final class ReconciliationStore {
  private static final long LEASE = 30000;
  private static final String SCOPE = " WHERE namespace=? AND application=?";
  private final KairosTemplate template;
  private final JdbcTemplate db;
  private final String ns, app;
  private final ReconciliationSettings settings;
  private final TransactionTemplate tx;

  record Pass(String owner, Cursor cursor, long until, boolean retryTurn, long scanAfter,
      int errors) {}
  record Pending(Cursor cursor, String taskId) {}
  record Result(boolean committed, int opened, int resolved) {}

  ReconciliationStore(KairosTemplate template, ReconciliationSettings settings) {
    this.template = template;
    this.settings = settings;
    db = template.db;
    ns = template.namespace;
    app = template.application;
    tx = new TransactionTemplate(new DataSourceTransactionManager(db.getDataSource()));
    tx.setTimeout(5);
  }

  void checkSchema() {
    db.queryForList("SELECT namespace,application,lease_owner,lease_until,next_at,window_until,"
        + "cursor_at,cursor_id,retry_turn,scan_after,last_commit_at,last_complete_at,"
        + "consecutive_errors FROM kairos_audit_progress WHERE 1=0");
    db.queryForList("SELECT namespace,application,outbox_id,task_id,scheduled_at,state,"
        + "first_finding,finding,requires_proof,first_seen_at,last_seen_at,observations,retry_at,"
        + "resolved_at FROM kairos_audit_issue WHERE 1=0");
    db.queryForList("SELECT namespace,application,id,task_id,scheduled_at,idempotency_key,"
        + "business_key,task_type,request_json,status FROM kairos_outbox WHERE 1=0");
    db.queryForList("SELECT namespace,application,operation_key,task_id,business_key,task_type,"
        + "result_json,completed_at FROM kairos_execution_receipt WHERE 1=0");
  }

  Pass claim() {
    long now = template.now();
    String owner = UUID.randomUUID().toString();
    int taken = db.update("UPDATE kairos_audit_progress SET lease_owner=?,lease_until=?" + SCOPE
        + " AND next_at<=? AND lease_until<=?", owner, now + LEASE, ns, app, now, now);
    if (taken == 0) {
      if (!db.queryForList("SELECT 1 FROM kairos_audit_progress" + SCOPE, ns, app).isEmpty())
        return null;
      long until = now - settings.graceMillis();
      try {
        db.update("INSERT INTO kairos_audit_progress(namespace,application,lease_owner,"
            + "lease_until,window_until,cursor_at,cursor_id) VALUES(?,?,?,?,?,?,'')",
            ns, app, owner, now + LEASE, until, Math.max(0, until - settings.lookbackMillis()));
      } catch (DuplicateKeyException contender) {
        return null;
      }
    }
    List<Pass> acquired = db.query("SELECT cursor_at,cursor_id,window_until,retry_turn,"
        + "scan_after,consecutive_errors FROM kairos_audit_progress" + SCOPE + " AND lease_owner=?",
        (r, n) -> new Pass(owner, new Cursor(r.getLong(1), r.getString(2)), r.getLong(3),
            r.getBoolean(4), r.getLong(5), r.getInt(6)), ns, app, owner);
    return acquired.isEmpty() ? null : acquired.get(0);
  }

  boolean scanDue(Pass pass) {
    return pass.scanAfter() <= template.now();
  }

  long cutoff() {
    return template.now() - settings.graceMillis();
  }

  List<Pending> pending() {
    return db.query("SELECT scheduled_at,outbox_id,task_id FROM kairos_audit_issue" + SCOPE
        + " AND state='OPEN' AND retry_at<=? ORDER BY retry_at,outbox_id LIMIT ?",
        (r, n) -> new Pending(new Cursor(r.getLong(1), r.getString(2)), r.getString(3)),
        ns, app, template.now(), settings.pageSize());
  }

  List<Issue> openIssues(Issue after, int limit) {
    Checks.require(limit >= 1 && limit <= 100, "Invalid issue page size");
    long time = after == null ? 0 : after.firstSeenAt();
    String id = after == null ? "" : Checks.text(after.outboxId(), "outboxId", 36);
    return db.query("SELECT outbox_id,task_id,finding,first_finding,first_seen_at,"
        + "last_seen_at,observations,retry_at FROM kairos_audit_issue" + SCOPE
        + " AND state='OPEN' AND (first_seen_at>? OR (first_seen_at=? AND outbox_id>?))"
        + " ORDER BY first_seen_at,outbox_id LIMIT ?",
        (r, n) -> new Issue(r.getString(1), r.getString(2), r.getString(3), r.getString(4),
            r.getLong(5), r.getLong(6), r.getLong(7), r.getLong(8)), ns, app, time, time, id, limit);
  }

  boolean requestRecheck(String id) {
    Checks.text(id, "outboxId", 36);
    return db.update("UPDATE kairos_audit_issue SET retry_at=0" + SCOPE
        + " AND outbox_id=? AND state='OPEN' AND retry_at>0", ns, app, id) == 1;
  }

  Result finish(Pass pass, List<Observation> page, boolean scanning, boolean complete, long until) {
    return tx.execute(status -> commit(pass, page, scanning, complete, until));
  }

  private Result commit(Pass pass, List<Observation> page, boolean scanning, boolean complete, long until) {
    List<Long> leases = db.queryForList("SELECT lease_until FROM kairos_audit_progress"
        + SCOPE + " AND lease_owner=? FOR UPDATE", Long.class, ns, app, pass.owner());
    long now = template.now();
    if (leases.isEmpty() || leases.get(0) <= now) return new Result(false, 0, 0);
    int opened = 0, resolved = 0;
    for (Observation row : page) {
      int change = record(row, now);
      if (change > 0) opened++;
      if (change < 0) resolved++;
    }
    Cursor next = pass.cursor();
    long scanAfter = pass.scanAfter();
    if (complete) {
      next = new Cursor(Math.max(0, until - settings.overlapMillis()), "");
      scanAfter = now + settings.overlapMillis() / 2;
    } else if (scanning) {
      next = page.get(page.size() - 1).cursor();
      scanAfter = 0;
    }
    boolean down = !page.isEmpty() && page.get(page.size() - 1).finding() == Finding.CENTER_UNAVAILABLE;
    int errors = down ? Math.min(8, pass.errors() + 1) : 0;
    long delay = down ? Math.max(settings.intervalMillis(), Math.min(60000L, 2500L << errors))
        : settings.intervalMillis();
    long finished = template.now();
    if (finished >= leases.get(0)) throw new IllegalStateException("Expired reconciliation lease");
    int changed = db.update("UPDATE kairos_audit_progress SET lease_owner=NULL,lease_until=0,"
        + "next_at=?,cursor_at=?,cursor_id=?,window_until=?,retry_turn=?,scan_after=?,"
        + "last_commit_at=?,last_complete_at=COALESCE(?,last_complete_at),consecutive_errors=?"
        + SCOPE + " AND lease_owner=? AND lease_until>?",
        finished + delay, next.scheduledAt(), next.outboxId(), until, scanning, scanAfter,
        finished, complete ? finished : null, errors, ns, app, pass.owner(), finished);
    if (changed != 1) throw new IllegalStateException("Lost reconciliation lease");
    return new Result(true, opened, resolved);
  }

  private record Previous(String state, String taskId, long scheduledAt, int observations, boolean proof) {}

  private int record(Observation row, long now) {
    String id = row.cursor().outboxId();
    List<Previous> prior = db.query("SELECT state,task_id,scheduled_at,observations,requires_proof"
        + " FROM kairos_audit_issue" + SCOPE + " AND outbox_id=? FOR UPDATE",
        (r, n) -> new Previous(r.getString(1), r.getString(2), r.getLong(3), r.getInt(4), r.getBoolean(5)),
        ns, app, id);
    Previous old = prior.isEmpty() ? null : prior.get(0);
    Finding finding = row.finding();
    if (old != null && (old.scheduledAt() != row.cursor().scheduledAt()
        || old.taskId() != null && !old.taskId().equals(row.taskId())))
      finding = Finding.INVALID_OUTBOX;
    boolean proof = old != null && old.proof() || switch (finding) {
      case SUCCESS_WITHOUT_RECEIPT, RECEIPT_CONFLICT, RECEIPT_UNCONFIRMED, CENTER_CONFLICT,
          FAILED, CONFIRMED -> true;
      default -> false;
    };
    if (proof && finding == Finding.TERMINAL) finding = Finding.CENTER_CONFLICT;
    boolean healthy = finding == Finding.CONFIRMED || finding == Finding.TERMINAL;
    if (healthy && (old == null || old.state().equals("RESOLVED"))) return 0;
    long retry = now + Math.min(3600000L, 60000L << (old == null ? 0 : Math.min(old.observations(), 6)));
    if (old == null) {
      db.update("INSERT INTO kairos_audit_issue(namespace,application,outbox_id,task_id,"
          + "scheduled_at,state,first_finding,finding,first_seen_at,last_seen_at,observations,retry_at,requires_proof)"
          + " VALUES(?,?,?,?,?,'OPEN',?,?,?,?,1,?,?)", ns, app, id, row.taskId(),
          row.cursor().scheduledAt(), finding.name(), finding.name(), now, now, retry, proof);
      return 1;
    }
    db.update("UPDATE kairos_audit_issue SET state=?,task_id=COALESCE(task_id,?),finding=?,"
        + "last_seen_at=?,observations=observations+1,retry_at=?,resolved_at=?,requires_proof=?"
        + SCOPE + " AND outbox_id=?", healthy ? "RESOLVED" : "OPEN", row.taskId(),
        finding.name(), now, healthy ? 0 : retry, healthy ? now : null, proof, ns, app, id);
    if (healthy) return -1;
    return old.state().equals("RESOLVED") ? 1 : 0;
  }
}
