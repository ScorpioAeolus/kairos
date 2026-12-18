package io.github.scorpioaeolus.kairos.server.crash;

import io.github.scorpioaeolus.kairos.client.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.Connection;
import java.util.*;
import java.util.concurrent.*;
import org.h2.jdbcx.JdbcDataSource;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;

/** Child entry point: deliberately never closes runtime/database at a crash barrier. */
public final class CrashFixture {
  static JdbcDataSource source(Path root, String name) {
    JdbcDataSource source = new JdbcDataSource();
    source.setURL(
        "jdbc:h2:file:"
            + root.resolve(name).toAbsolutePath()
            + ";MODE=MySQL;WRITE_DELAY=0;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE");
    return source;
  }

  static TaskRequest request(String key, long at) {
    return new TaskRequest("crash", "orders", "business", 1, key, key, at, null, "{}", 1, 3);
  }

  static void initialize(Path root) throws Exception {
    try (Connection connection = source(root, "center").getConnection()) {
      ScriptUtils.executeSqlScript(
          connection,
          new ByteArrayResource(Files.readAllBytes(Path.of("../scripts/mysql/core-schema.sql"))));
    }
    new JdbcTemplate(source(root, "business"))
        .execute(
            "CREATE TABLE ledger (business_key VARCHAR(128) PRIMARY KEY, executions INT NOT NULL)");
  }

  static void write(Path root, String name, Object value) throws Exception {
    Files.writeString(root.resolve(name), Json.write(value), StandardCharsets.UTF_8);
  }

  static void barrier(Path root) throws Exception {
    Files.writeString(root.resolve("ready"), "ready");
    new CountDownLatch(1).await();
  }

  public static void main(String[] args) throws Exception {
    Path root = Path.of(args[0]);
    String phase = args[1];
    initialize(root);
    JdbcTaskRepository repo = new JdbcTaskRepository(source(root, "center"));
    if (phase.equals("wheel") || phase.equals("queue") || phase.equals("oom")) {
      schedulerBarrier(root, repo, phase);
      return;
    }
    TaskView task = repo.submit(request("business-key", 1));
    write(root, "task.json", task);
    Execution execution = repo.claim(task.id(), task.version(), "original", 2000).orElseThrow();
    write(root, "execution.json", execution);
    if (phase.equals("claim")) {
      barrier(root);
      return;
    }
    if (!repo.start(
        execution.signal(), phase.equals("result") || phase.equals("ack") ? 30000 : 2000))
      throw new AssertionError("start denied");
    if (phase.equals("start")) {
      barrier(root);
      return;
    }
    new JdbcTemplate(source(root, "business"))
        .update("INSERT INTO ledger(business_key,executions) VALUES(?,1)", "business-key");
    if (phase.equals("business")) {
      barrier(root);
      return;
    }
    ResultOutbox outbox = new ResultOutbox(root.resolve("outbox"));
    Completion completion = new Completion(execution.signal(), TaskResult.success());
    outbox.save(completion);
    if (phase.equals("ack")) {
      if (repo.receive(completion) != CompletionReceipt.APPLIED)
        throw new AssertionError("first result not applied");
      // Center committed, executor has not removed its original durable result.
    }
    barrier(root);
  }

  private static void schedulerBarrier(Path root, JdbcTaskRepository repo, String phase)
      throws Exception {
    boolean queued = phase.equals("queue");
    long at = queued ? 1 : repo.now() + 30000;
    TaskView task = repo.submit(request("scheduled-key", at));
    write(root, "task.json", task);
    CountDownLatch selected = new CountDownLatch(1);
    CountDownLatch block = new CountDownLatch(1);
    ExecutorDirectory directory =
        new ExecutorDirectory() {
          public Optional<ExecutorRegistration> select(TaskRef ref) {
            selected.countDown();
            try {
              block.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            return Optional.empty();
          }
        };
    TaskScheduler scheduler =
        new TaskScheduler(repo, directory, (target, execution) -> {}, 10, 10, 1, 10);
    scheduler.setPreloadMillis(60000);
    if (queued) repo.submit(request("queued-key", 1));
    scheduler.scan();
    if (queued) {
      if (!selected.await(5, TimeUnit.SECONDS)) throw new AssertionError("worker not reached");
      // Observe the real bounded scheduler queue; no production injection/test hook.
      var field = TaskScheduler.class.getDeclaredField("workers");
      field.setAccessible(true);
      ThreadPoolExecutor workers = (ThreadPoolExecutor) field.get(scheduler);
      long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (workers.getQueue().isEmpty() && System.nanoTime() < until) Thread.sleep(10);
      if (workers.getQueue().isEmpty()) throw new AssertionError("queue barrier not reached");
    } else if (scheduler.pendingCount() != 1) throw new AssertionError("wheel not loaded");
    if (phase.equals("oom")) {
      Files.writeString(root.resolve("ready"), "wheel loaded before real heap exhaustion");
      List<byte[]> retained = new ArrayList<>();
      while (true) retained.add(new byte[1024 * 1024]);
    }
    barrier(root);
  }
}
