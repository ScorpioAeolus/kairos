package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.common.AuditReport;
import io.github.scorpioaeolus.kairos.server.OperationsService.*;
import org.springframework.jdbc.core.JdbcTemplate;

final class OperationsStore {
  private static final String SCOPE = " WHERE namespace=? AND application=?";
  private final JdbcTemplate db;

  OperationsStore(JdbcTemplate db) {
    this.db = db;
  }

  void persist(String ns,String app,AuditReport report,long now) {
    // Serialize only reports from the same application. Never hold a lock across HTTP.
    db.update("INSERT INTO kairos_ops_feed(namespace,application,received_at,completed_at)"
        + " VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE received_at=GREATEST(received_at,?),"
        + " completed_at=GREATEST(completed_at,?)",ns,app,now,report.completedAt(),now,report.completedAt());
    for (var item : report.items()) {
      var prior = db.queryForList("SELECT revision FROM kairos_ops_issue" + SCOPE
          + " AND outbox_id=? FOR UPDATE",Long.class,ns,app,item.outboxId());
      if (prior.isEmpty()) {
        db.update("INSERT INTO kairos_ops_issue(namespace,application,outbox_id,task_id,revision,"
            + "state,finding,first_seen_at,last_seen_at) VALUES(?,?,?,?,?,?,?,?,?)",
            ns,app,item.outboxId(),item.taskId(),item.revision(),item.state(),item.finding(),
            item.firstSeenAt(),item.lastSeenAt());
      } else if (prior.get(0) < item.revision()) {
        db.update("UPDATE kairos_ops_issue SET assignee=CASE WHEN state='RESOLVED' AND ?='OPEN'"
            + " THEN NULL ELSE assignee END, task_id=?,revision=?,state=?,finding=?,last_seen_at=?"
            + SCOPE + " AND outbox_id=? AND revision<?",item.state(),item.taskId(),item.revision(),
            item.state(),item.finding(),item.lastSeenAt(),ns,app,item.outboxId(),item.revision());
      }
    }
  }

  Board board(String ns,String app,String state,int offset,long now) {
    var tickets = db.query("SELECT outbox_id,task_id,revision,finding,first_seen_at,last_seen_at,assignee"
        + " FROM kairos_ops_issue" + SCOPE + " AND state=? ORDER BY first_seen_at,outbox_id LIMIT 20 OFFSET ?",
        (r,i) -> new Ticket(r.getString(1),r.getString(2),r.getLong(3),r.getString(4),
            r.getLong(5),r.getLong(6),r.getString(7)),ns,app,state,offset);
    var feed = db.query("SELECT received_at,completed_at FROM kairos_ops_feed" + SCOPE,
        (r,i) -> new Feed(r.getLong(1),r.getLong(2)),ns,app);
    return new Board(tickets,count(ns,app,"OPEN"),count(ns,app,"RESOLVED"),
        feed.isEmpty() ? null : feed.get(0), now);
  }

  private long count(String ns,String app,String state) {
    return db.queryForObject("SELECT COUNT(*) FROM kairos_ops_issue" + SCOPE + " AND state=?",
        Long.class,ns,app,state);
  }

  int assign(String ns,String app,String key,long revision,String actor) {
    return db.update("UPDATE kairos_ops_issue SET assignee=?" + SCOPE
          + " AND outbox_id=? AND revision=? AND state='OPEN' AND assignee IS NULL",
          actor,ns,app,key,revision);
  }
}
