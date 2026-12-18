package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.core.*;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.*;

@org.springframework.stereotype.Component
@EnableScheduling
@ConditionalOnProperty(prefix="kairos.server", name="operations-enabled", havingValue="true")
final class ClusterMonitor {
  private final JdbcTaskRepository repo;
  private final TaskScheduler scheduler;
  private final JdbcTemplate db;

  ClusterMonitor(DataSource ds,JdbcTaskRepository repo,TaskScheduler scheduler) {
    this.repo = repo;
    this.scheduler = scheduler;
    db = new JdbcTemplate(ds);
  }

  record Node(String id,boolean sharded,long lastScan,int pending,long failures,long heartbeat) {}
  record Slot(int id,String owner,long epoch,long leaseUntil) {}
  record Topology(long now,boolean sharded,List<Node> nodes,List<Slot> slots) {}

  @Scheduled(fixedDelay=5000)
  public void publish() {
    long now = repo.now();
    db.update("INSERT INTO kairos_ops_node(node_id,sharded,last_scan,pending,failures,heartbeat)"
        + " VALUES(?,?,?,?,?,?) ON DUPLICATE KEY UPDATE last_scan=?,pending=?,failures=?,heartbeat=?",
        repo.nodeId(),repo.sharded(),scheduler.lastScan(),scheduler.pendingCount(),scheduler.dispatchFailures(),
        now,scheduler.lastScan(),scheduler.pendingCount(),scheduler.dispatchFailures(),now);
  }

  Topology snapshot() {
    long now = repo.now();
    var nodes = db.query("SELECT node_id,sharded,last_scan,pending,failures,heartbeat FROM kairos_ops_node"
        + " WHERE heartbeat>=? ORDER BY heartbeat DESC LIMIT 256",
        (r,i) -> new Node(r.getString(1),r.getBoolean(2),r.getLong(3),r.getInt(4),r.getLong(5),r.getLong(6)),
        now-86400000);
    List<Slot> slots = List.of();
    if (repo.sharded())
      slots = db.query("SELECT shard_id,owner_id,epoch,lease_until FROM kairos_scheduler_shard"
          + " WHERE shard_id BETWEEN 0 AND 63 ORDER BY shard_id",
          (r,i) -> new Slot(r.getInt(1),r.getString(2),r.getLong(3),r.getLong(4)));
    return new Topology(now,repo.sharded(),nodes,slots);
  }
}
