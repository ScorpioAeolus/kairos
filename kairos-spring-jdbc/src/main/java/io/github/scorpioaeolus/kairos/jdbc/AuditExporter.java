package io.github.scorpioaeolus.kairos.jdbc;

import io.github.scorpioaeolus.kairos.common.AuditReport;
import java.util.concurrent.*;
import java.util.function.Function;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Best-effort delivery of durable, versioned snapshots. Never exports order data. */
public final class AuditExporter implements AutoCloseable {
  private static final String SCOPE = " WHERE namespace=? AND application=?";
  private final KairosTemplate template;
  private final Function<AuditReport,Boolean> send;
  private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
    Thread t = new Thread(r, "kairos-audit-export");
    t.setDaemon(true);
    return t;
  });

  AuditExporter(KairosTemplate template, Function<AuditReport,Boolean> send) {
    this.template = template;
    this.send = send;
  }

  public void start() {
    template.db.queryForList("SELECT export_due,export_revision FROM kairos_audit_issue WHERE 1=0");
    timer.scheduleWithFixedDelay(this::tick, 0, 5, TimeUnit.SECONDS);
  }

  private void tick() {
    try {
      publish();
    } catch (RuntimeException failure) {
      System.getLogger(getClass().getName()).log(System.Logger.Level.WARNING,
          "Audit export failed, retrying: " + failure.getClass().getSimpleName());
    }
  }

  int publish() {
    if (TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("Audit export requires an independent thread");
    var db = template.db;
    String ns = template.namespace, app = template.application;
    long complete = db.queryForObject("SELECT COALESCE(MAX(last_complete_at),0) FROM kairos_audit_progress"
        + SCOPE, Long.class, ns, app);
    var items = db.query("SELECT outbox_id,task_id,observations,state,finding,first_seen_at,last_seen_at"
        + " FROM kairos_audit_issue" + SCOPE + " AND export_due=TRUE ORDER BY last_seen_at,outbox_id LIMIT ?",
        (r,i) -> new AuditReport.Item(r.getString(1),r.getString(2),r.getLong(3),r.getString(4),
            r.getString(5),r.getLong(6),r.getLong(7)), ns,app,AuditReport.LIMIT);
    if (!Boolean.TRUE.equals(send.apply(new AuditReport(ns,app,complete,items)))) return 0;
    if (!items.isEmpty())
      db.batchUpdate("UPDATE kairos_audit_issue SET export_revision=?" + SCOPE
          + " AND outbox_id=? AND export_revision<? AND observations>=?",items,AuditReport.LIMIT,
          (statement,item) -> {
            statement.setLong(1,item.revision());
            statement.setString(2,ns);
            statement.setString(3,app);
            statement.setString(4,item.outboxId());
            statement.setLong(5,item.revision());
            statement.setLong(6,item.revision());
          });
    return items.size();
  }

  public void close() {
    timer.shutdownNow();
  }
}
