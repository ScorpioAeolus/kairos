package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;
import io.github.scorpioaeolus.kairos.common.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;

class FaultDrillTest extends DatabaseFixture {
  final ExecutorRegistration target = new ExecutorRegistration("test","orders","worker",
      "http://localhost:9090",Set.of(new CallbackKey("order.timeout",1)),false);

  @Test void writerOutageAndWorkerReturn() {
    var connected = new AtomicBoolean(true);
    var visible = new AtomicBoolean(false);
    var calls = new AtomicInteger();
    var source = new DelegatingDataSource(ds) {
      @Override public Connection getConnection() throws SQLException {
        if (!connected.get()) throw new SQLTransientConnectionException("writer unavailable");
        return super.getConnection();
      }
    };
    var center = new JdbcTaskRepository(source);
    var task = due();
    var ref = center.loadFair(-1,center.now(),1).get(0);
    try (var scheduler = new TaskScheduler(center,
        hint -> visible.get() ? Optional.of(target) : Optional.empty(),
        (endpoint,execution) -> {
          calls.incrementAndGet();
          assertTrue(center.start(execution.signal(),30000));
          assertTrue(center.complete(new Completion(execution.signal(),TaskResult.success())));
        },10,10,1,10)) {
      connected.set(false);
      assertThrows(org.springframework.dao.DataAccessException.class,scheduler::scan);
      assertEquals(0,scheduler.lastScan());
      connected.set(true);
      scheduler.dispatch(ref);
      assertEquals(TaskStatus.WAITING,repo.find("test","orders",task.id()).orElseThrow().status());
      visible.set(true);
      scheduler.dispatch(ref);
      scheduler.dispatch(ref);
      assertEquals(1,calls.get());
      assertEquals(1,repo.count(TaskStatus.SUCCEEDED));
    }
  }

  @Test void partitionAfterWorkerStartDoesNotBlindlyReplay() {
    var task = due();
    var calls = new AtomicInteger();
    try (var scheduler = new TaskScheduler(repo,hint -> Optional.of(target),
        (endpoint,execution) -> {
          calls.incrementAndGet();
          assertTrue(repo.start(execution.signal(),30000));
          throw new java.net.SocketTimeoutException("lost response");
        },10,10,1,10)) {
      var hint = repo.loadFair(-1,repo.now(),1).get(0);
      scheduler.dispatch(hint);
      assertEquals(1,scheduler.dispatchFailures());
      new JdbcTemplate(ds).update("UPDATE kairos_task_attempt SET lease_until=0 WHERE task_id=?",task.id());
      repo.recover(10);
      assertEquals(1,repo.count(TaskStatus.UNKNOWN));
      assertTrue(repo.claim(hint,"other",30000).isEmpty());
      assertEquals(1,calls.get());
    }
  }
}
