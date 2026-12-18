package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;

class ShardLeaseTest extends DatabaseFixture {
  private JdbcTemplate db;

  @BeforeEach
  void migrate() throws Exception {
    db = new JdbcTemplate(ds);
    try (var connection = ds.getConnection()) {
      ScriptUtils.executeSqlScript(connection,
          new FileSystemResource("../scripts/mysql/migrations/20261217-shards.sql"));
    }
    repo = new JdbcTaskRepository(ds, true);
  }

  @Test
  void failClosedOnMixedConfigurationOrDamagedTopology() {
    assertThrows(IllegalStateException.class, () -> new JdbcTaskRepository(ds, false));
    db.update("DELETE FROM kairos_scheduler_shard WHERE shard_id=3");
    assertThrows(IllegalStateException.class, repo::refreshShards);
    assertEquals(0, repo.ownedShards());
  }

  @Test
  void twoCentersPartitionBothWindowsAndRejectUnassignedFastPath() {
    for (int i = 0; i < 128; i++) {
      due();
      repo.submit(request("future-" + i, repo.now() + 60000));
    }
    var other = new JdbcTaskRepository(ds, true);
    repo.refreshShards();
    other.refreshShards();
    repo.refreshShards();
    assertEquals(32, repo.ownedShards());
    assertEquals(32, other.ownedShards());
    long now = repo.now();
    checkWindow(other, -1, now);
    checkWindow(other, now, now + 120000);
    var foreign = other.loadFair(-1, now, 128).get(0);
    var task = repo.find("test", "orders", foreign.id()).orElseThrow();
    try (var wheel = new TaskScheduler(repo, r -> Optional.empty(), (t, e) -> {}, 10, 64, 1, 10)) {
      wheel.enqueue(task);
      assertEquals(0, wheel.pendingCount());
      assertTrue(repo.claim(foreign, "executor", 30000).isEmpty());
      assertTrue(repo.claim(task.id(), task.version(), "executor", 30000).isEmpty());
      assertTrue(other.claim(foreign, "executor", 30000).isPresent());
    }
  }

  private void checkWindow(JdbcTaskRepository other, long from, long to) {
    Set<String> seen = new HashSet<>();
    for (var center : List.of(repo, other)) {
      var rows = center.loadFair(from, to, 256);
      assertFalse(rows.isEmpty());
      for (var ref : rows) {
        assertTrue(ref.shardEpoch() > 0);
        assertTrue(seen.add(ref.id()));
      }
    }
    assertEquals(128, seen.size());
  }

  @Test
  void pauseTakeoverAndSelfReacquisitionFenceOldWheelEntries() {
    var task = due();
    repo.refreshShards();
    var stale = repo.loadFair(-1, repo.now(), 1).get(0);
    db.update("UPDATE kairos_scheduler_shard SET lease_until=0");
    assertTrue(repo.claim(stale, "x", 30000).isEmpty());
    var survivor = new JdbcTaskRepository(ds, true);
    survivor.refreshShards();
    assertEquals(64, survivor.ownedShards());
    assertTrue(repo.claim(stale, "x", 30000).isEmpty());
    var survivorRef = survivor.loadFair(-1, survivor.now(), 1).get(0);
    db.update("UPDATE kairos_scheduler_shard SET lease_until=0");
    repo.refreshShards();
    var fresh = repo.loadFair(-1, repo.now(), 1).get(0);
    assertEquals(task.id(), fresh.id());
    assertTrue(fresh.shardEpoch() > survivorRef.shardEpoch());
    assertTrue(repo.claim(stale, "x", 30000).isEmpty());
    assertTrue(survivor.claim(survivorRef, "x", 30000).isEmpty());
    assertTrue(repo.claim(fresh, "x", 30000).isPresent());
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_task_attempt", Integer.class));
    assertTrue(repo.shardRejections() >= 3);
  }

  @Test
  void dispatchedAttemptSurvivesHandoffAndNewOwnerCannotDuplicateIt() throws Exception {
    due();
    var executor = new ExecutorRegistration("test", "orders", "x", "http://localhost:9090",
        Set.of(new CallbackKey("order.timeout", 1)), false);
    var sent = new LinkedBlockingQueue<Execution>();
    try (var wheel = new TaskScheduler(repo, r -> Optional.of(executor),
        (target, execution) -> sent.add(execution), 10, 64, 1, 10)) {
      wheel.scan();
      var execution = sent.poll(3, TimeUnit.SECONDS);
      assertNotNull(execution);
      db.update("UPDATE kairos_scheduler_shard SET lease_until=0");
      var other = new JdbcTaskRepository(ds, true);
      other.refreshShards();
      assertTrue(other.loadFair(-1, other.now(), 1).isEmpty());
      assertTrue(other.start(execution.signal(), 30000));
      assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_task_attempt", Integer.class));
    }
  }

  @Test
  void expiryDuringAdmissionRollsBackEveryChange() {
    var task = due();
    var time = new java.util.concurrent.atomic.AtomicLong(1000);
    var tx = new org.springframework.transaction.support.TransactionTemplate(
        new org.springframework.jdbc.datasource.DataSourceTransactionManager(ds));
    var leases = new ShardLeases(db, tx, time::get);
    leases.refresh();
    var hint = leases.stamp(new TaskRef(task.id(), task.version(), 1, "test", "orders",
        "order.timeout", 1));
    assertThrows(ShardLeases.ExpiredLease.class,
        () -> expireWhileClaiming(tx, leases, hint, time));
    assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM kairos_schedule", Integer.class));
    assertEquals(1, repo.count(TaskStatus.WAITING));
  }

  private void expireWhileClaiming(org.springframework.transaction.support.TransactionTemplate tx,
      ShardLeases leases, TaskRef ref, java.util.concurrent.atomic.AtomicLong time) {
    java.util.function.Supplier<Optional<Execution>> work = () -> simulateAdmission(time);
    tx.execute(status -> leases.authorize(ref, work));
  }

  private Optional<Execution> simulateAdmission(java.util.concurrent.atomic.AtomicLong time) {
    db.update("DELETE FROM kairos_schedule");
    db.update("UPDATE kairos_task SET status='DISPATCHING'");
    time.set(11000);
    return Optional.empty();
  }

  @Test
  void keysetLoaderUsesOwnershipAndRenewsWithoutChangingEpoch() {
    for (int i = 0; i < 256; i++) due();
    repo.refreshShards();
    var other = new JdbcTaskRepository(ds, true);
    other.refreshShards();
    repo.refreshShards();
    var first = repo.load(repo.now(), -1, "", 256);
    var second = other.load(other.now(), -1, "", 256);
    assertEquals(256, first.size() + second.size());
    repo.refreshShards();
    assertEquals(first, repo.load(repo.now(), -1, "", 256));
    assertTrue(repo.claim(first.get(0), "worker", 30000).isPresent());
    assertTrue(other.claim(second.get(0), "worker", 30000).isPresent());
  }

  @Test
  void concurrentCentersRebalanceAndReclaimAfterOneDisappears() throws Exception {
    var centers = List.of(repo, new JdbcTaskRepository(ds, true), new JdbcTaskRepository(ds, true));
    ExecutorService pool = Executors.newFixedThreadPool(3);
    try {
      for (int round = 0; round < 3; round++) {
        List<Future<?>> futures = new ArrayList<>();
        for (var center : centers) futures.add(pool.submit(center::refreshShards));
        for (var future : futures) future.get(5, TimeUnit.SECONDS);
      }
      int total = 0;
      for (var center : centers) {
        total += center.ownedShards();
        assertTrue(center.ownedShards() == 21 || center.ownedShards() == 22);
      }
      assertEquals(64, total);
      db.update("UPDATE kairos_scheduler_shard SET lease_until=0 WHERE shard_id>=0");
      centers.get(1).refreshShards();
      centers.get(2).refreshShards();
      centers.get(1).refreshShards();
      assertEquals(32, centers.get(1).ownedShards());
      assertEquals(32, centers.get(2).ownedShards());
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void twoCentersDrainTenThousandDueTasksAcrossHandoff() throws Exception {
    int count = Integer.getInteger("kairos.drill.burst",10000);
    assertTrue(count >= 1000 && count <= 100000);
    for (int i = 0; i < count; i++) repo.submit(request("sharded-" + i, 1));
    var second = new JdbcTaskRepository(ds, true);
    var target = new ExecutorRegistration("test", "orders", "x", "http://localhost:9090",
        Set.of(new CallbackKey("order.timeout", 1)), false);
    var finished = new CountDownLatch(count);
    var calls = new java.util.concurrent.atomic.AtomicInteger();
    DispatchTransport transport = (endpoint, execution) -> finish(execution, calls, finished);
    long start = System.nanoTime();
    try (var a = wheel(repo, target, transport); var b = wheel(second, target, transport)) {
      a.scan();
      b.start(150);
      a.start(150);
      assertTrue(finished.await(Math.max(90,count / 100), TimeUnit.SECONDS), "Remaining: " + finished.getCount());
      assertEquals(count, repo.count(TaskStatus.SUCCEEDED));
      assertEquals(0, repo.count(TaskStatus.UNKNOWN));
      assertEquals(count, calls.get());
      assertEquals(count, db.queryForObject("SELECT COUNT(*) FROM kairos_task_attempt", Integer.class));
      assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM kairos_schedule", Integer.class));
      System.out.printf("H2 two centers: tasks=%d callbacks=%d attempts=%d elapsedMs=%d%n",
          count, calls.get(), count, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
    }
  }

  private TaskScheduler wheel(JdbcTaskRepository center, ExecutorRegistration target,
      DispatchTransport transport) {
    return new TaskScheduler(center, ref -> Optional.of(target), transport, 10, 4000, 4, 4000);
  }

  private void finish(Execution execution, java.util.concurrent.atomic.AtomicInteger calls,
      CountDownLatch finished) {
    calls.incrementAndGet();
    if (repo.start(execution.signal(), 30000)
        && repo.complete(new Completion(execution.signal(), TaskResult.success())))
      finished.countDown();
  }

  @Test
  void malformedShardPrefixCannotPoisonTheScan() {
    due();
    assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
        this::insertCorruptSchedule);
    repo.refreshShards();
    assertEquals(1, repo.loadFair(-1, repo.now(), 10).size());
  }

  private void insertCorruptSchedule() {
    db.update("INSERT INTO kairos_schedule(task_id,trigger_at,version,namespace,application,"
        + "callback,handler_version,recovery) VALUES ('1z',1,0,'test','orders','close',1,FALSE)");
  }
}
