package io.github.scorpioaeolus.kairos.server.crash;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.client.*;
import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;

@Timeout(30)
class ProcessCrashRecoveryTest {
  @TempDir Path root;

  @AfterEach
  void releaseParentDatabases() throws Exception {
    // Only the parent cleans up after all restart assertions. Child exit bypasses this entirely.
    for (String name : List.of("center", "business")) {
      if (Files.exists(root.resolve(name + ".mv.db"))) {
        try (var connection = CrashFixture.source(root, name).getConnection();
            var statement = connection.createStatement()) {
          statement.execute("SHUTDOWN");
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"wheel", "queue", "oom"})
  void abruptCenterExitReloadsDurableSchedule(String phase) throws Exception {
    crashAt(phase);
    JdbcTaskRepository repo = repository();
    TaskView original = read("task.json", TaskView.class);
    List<TaskRef> loaded = repo.load(repo.now() + 60000, -1, "", 10);
    assertTrue(loaded.stream().anyMatch(ref -> ref.id().equals(original.id())));
    assertEquals(phase.equals("queue") ? 2 : 1, loaded.size());
    assertEquals(
        TaskStatus.WAITING, repo.find("crash", "orders", original.id()).orElseThrow().status());
    CountDownLatch dispatched = new CountDownLatch(1);
    ExecutorDirectory directory =
        ref -> {
          if (ref.id().equals(original.id())) dispatched.countDown();
          return Optional.empty();
        };
    TaskScheduler restarted =
        new TaskScheduler(repo, directory, (target, execution) -> {}, 10, 10, 1, 10);
    try {
      restarted.setPreloadMillis(60000);
      restarted.scan();
      if (phase.equals("queue")) {
        assertTrue(
            dispatched.await(5, TimeUnit.SECONDS),
            "restarted scheduler dispatches due work reconstructed from durable facts");
      } else {
        assertTrue(
            restarted.pendingCount() > 0,
            "restarted scheduler reconstructs future memory hints from facts");
      }
    } finally {
      restarted.close();
    }
    assertEquals(0, sideEffects());
  }

  @Test
  void crashBeforeStartRevokesOldClaimAndAllowsFreshAttempt() throws Exception {
    crashAt("claim");
    JdbcTaskRepository repo = repository();
    Execution old = read("execution.json", Execution.class);
    awaitRecovered(repo, old.task().id(), TaskStatus.WAITING);
    assertFalse(repo.start(old.signal(), 30000));
    TaskView task = repo.find("crash", "orders", old.task().id()).orElseThrow();
    Execution fresh = repo.claim(task.id(), task.version(), "replacement", 30000).orElseThrow();
    assertNotEquals(old.attemptId(), fresh.attemptId());
    assertNotEquals(old.token(), fresh.token());
    assertEquals(0, sideEffects());
  }

  @ParameterizedTest
  @ValueSource(strings = {"start", "business"})
  void uncertainStartedAttemptNeverAutomaticallyRepeatsBusiness(String phase) throws Exception {
    crashAt(phase);
    JdbcTaskRepository repo = repository();
    Execution old = read("execution.json", Execution.class);
    awaitRecovered(repo, old.task().id(), TaskStatus.UNKNOWN);
    assertFalse(repo.start(old.signal(), 30000));
    TaskView unknown = repo.find("crash", "orders", old.task().id()).orElseThrow();
    assertTrue(repo.claim(unknown.id(), unknown.version(), "replacement", 30000).isEmpty());
    assertTrue(repo.load(repo.now() + 60000, -1, "", 10).isEmpty());
    for (int i = 0; i < 3; i++) repo.recover(100);
    assertEquals(
        TaskStatus.UNKNOWN, repo.find("crash", "orders", unknown.id()).orElseThrow().status());
    assertEquals(phase.equals("business") ? 1 : 0, sideEffects());
    assertFalse(Files.exists(root.resolve("outbox")), "no result evidence existed at crash");
  }

  @ParameterizedTest
  @ValueSource(strings = {"result", "ack"})
  void restartReplaysOriginalResultAndPreservesFinalIdempotentReceipt(String phase)
      throws Exception {
    crashAt(phase);
    JdbcTaskRepository repo = repository();
    Execution original = read("execution.json", Execution.class);
    Completion completion;
    try (ResultOutbox pending = new ResultOutbox(root.resolve("outbox"))) {
      assertEquals(1, pending.size());
      completion = pending.load(10).get(0);
      assertEquals(original.signal(), completion.signal());
    }
    RecordingGateway gateway = new RecordingGateway(repo);
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            gateway,
            "crash",
            "orders",
            "http://127.0.0.1:1",
            List.of(new NeverExecuteHandler()),
            root.resolve("outbox"),
            1)) {
      runtime.flushResults();
      assertEquals(0, runtime.pendingResults());
    }
    assertEquals(
        phase.equals("ack") ? CompletionReceipt.DUPLICATE : CompletionReceipt.APPLIED,
        gateway.receipt);
    assertEquals(CompletionReceipt.DUPLICATE, repo.receive(completion));
    assertEquals(
        TaskStatus.SUCCEEDED,
        repo.find("crash", "orders", original.task().id()).orElseThrow().status());
    assertEquals(1, sideEffects());
    assertEquals(1, repo.archiveCompleted(Long.MAX_VALUE, 10, 5000));
    assertEquals(1, repo.purgeArchived(Long.MAX_VALUE, 10, 5000));
    TaskView receipt = repo.submit(CrashFixture.request("business-key", 1));
    assertEquals(original.task().id(), receipt.id());
    assertEquals(TaskStatus.SUCCEEDED, receipt.status());
    assertTrue(repo.load(repo.now() + 60000, -1, "", 10).isEmpty());
    assertEquals(1, sideEffects());
  }

  @Test
  void persistedResultAfterLeaseRecoveryIsRetainedAsLateEvidence() throws Exception {
    crashAt("late");
    JdbcTaskRepository repo = repository();
    Execution original = read("execution.json", Execution.class);
    awaitRecovered(repo, original.task().id(), TaskStatus.UNKNOWN);
    Completion completion;
    try (ResultOutbox pending = new ResultOutbox(root.resolve("outbox"))) {
      completion = pending.load(10).get(0);
    }
    RecordingGateway gateway = new RecordingGateway(repo);
    try (ExecutorRuntime runtime =
        new ExecutorRuntime(
            gateway,
            "crash",
            "orders",
            "http://127.0.0.1:1",
            List.of(new NeverExecuteHandler()),
            root.resolve("outbox"),
            1)) {
      runtime.flushResults();
      assertEquals(0, runtime.pendingResults());
    }
    assertEquals(CompletionReceipt.LATE_RECORDED, gateway.receipt);
    assertEquals(CompletionReceipt.LATE_RECORDED, repo.receive(completion));
    assertEquals(
        TaskStatus.UNKNOWN,
        repo.find("crash", "orders", original.task().id()).orElseThrow().status());
    assertEquals(1, sideEffects());
  }

  private void crashAt(String phase) throws Exception {
    String classpath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    Path output = root.resolve("child.log");
    Process child =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xms16m",
                phase.equals("oom") ? "-Xmx32m" : "-Xmx96m",
                "-XX:+ExitOnOutOfMemoryError",
                "-cp",
                classpath,
                CrashFixture.class.getName(),
                root.toString(),
                phase)
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
      while (!Files.exists(root.resolve("ready")) && child.isAlive() && System.nanoTime() < until)
        Thread.sleep(20);
      assertTrue(
          Files.exists(root.resolve("ready")),
          "child did not reach " + phase + " barrier: " + Files.readString(output));
      if (phase.equals("oom")) {
        assertTrue(child.waitFor(10, TimeUnit.SECONDS), "heap exhaustion must terminate child");
        assertEquals(3, child.exitValue(), "HotSpot ExitOnOutOfMemoryError exit status");
        assertTrue(
            Files.readString(output).contains("OutOfMemoryError"),
            "real OOM must be distinguished from forced termination");
        return;
      }
      assertTrue(child.isAlive(), "child must be killed at barrier, never gracefully closed");
      child.destroyForcibly();
      assertTrue(child.waitFor(5, TimeUnit.SECONDS), "killed child must be reaped");
      assertNotEquals(0, child.exitValue());
    } finally {
      if (child.isAlive()) child.destroyForcibly();
      assertTrue(child.waitFor(5, TimeUnit.SECONDS), "child leaked");
    }
  }

  private JdbcTaskRepository repository() {
    return new JdbcTaskRepository(CrashFixture.source(root, "center"));
  }

  private <T> T read(String name, Class<T> type) throws Exception {
    return Json.read(Files.readString(root.resolve(name)), type);
  }

  private int sideEffects() {
    return new JdbcTemplate(CrashFixture.source(root, "business"))
        .queryForObject("SELECT COALESCE(SUM(executions),0) FROM ledger", Integer.class);
  }

  private static void awaitRecovered(JdbcTaskRepository repo, String id, TaskStatus expected)
      throws Exception {
    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
    do {
      repo.recover(100);
      if (repo.find("crash", "orders", id).orElseThrow().status() == expected) return;
      Thread.sleep(25);
    } while (System.nanoTime() < until);
    assertEquals(expected, repo.find("crash", "orders", id).orElseThrow().status());
  }

  private static final class NeverExecuteHandler implements DelayTaskHandler {
    public String name() {
      return "business";
    }

    public TaskResult execute(Execution execution) {
      throw new AssertionError("business repeated");
    }

    public TaskResult recover(Execution execution) {
      throw new AssertionError("unexpected recovery");
    }
  }

  private static final class RecordingGateway implements CenterGateway {
    private final JdbcTaskRepository repo;
    CompletionReceipt receipt;

    RecordingGateway(JdbcTaskRepository repo) {
      this.repo = repo;
    }

    public void register(ExecutorRegistration registration) {
      throw new AssertionError("no registration");
    }

    public boolean start(AttemptSignal signal) {
      throw new AssertionError("no business restart");
    }

    public boolean heartbeat(AttemptSignal signal) {
      throw new AssertionError("no execution heartbeat");
    }

    public boolean complete(Completion completion) {
      return repo.complete(completion);
    }

    public CompletionReceipt receive(Completion completion) {
      receipt = repo.receive(completion);
      return receipt;
    }
  }
}
