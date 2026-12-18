package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;

class RepositoryTest extends DatabaseFixture {
  @Test
  void duplicateSubmissionPreservesDeadlineAndRejectsConflicts() {
    TaskRequest r =
        new TaskRequest(
            "test", "orders", "order.timeout", 1, "order-1", "same", null, 30000L, "{}", 1, 3);
    TaskView a = repo.submit(r), b = repo.submit(r);
    assertEquals(a.id(), b.id());
    assertEquals(a.scheduledAt(), b.scheduledAt());
    assertThrows(IllegalArgumentException.class, () -> repo.submit(request("same", 1)));
  }

  @Test
  void concurrentClaimHasOneWinner() throws Exception {
    TaskView t = due();
    ExecutorService pool = Executors.newFixedThreadPool(8);
    try {
      List<Future<Boolean>> wins = new ArrayList<>();
      for (int i = 0; i < 16; i++)
        wins.add(pool.submit(() -> repo.claim(t.id(), t.version(), "instance", 30000).isPresent()));
      int n = 0;
      for (Future<Boolean> f : wins) if (f.get()) n++;
      assertEquals(1, n);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void noEarlyExecutionAndCancelCannotRacePastClaim() {
    TaskView future = repo.submit(request("future", System.currentTimeMillis() + 600000));
    assertTrue(repo.claim(future.id(), future.version(), "instance", 30000).isEmpty());
    assertTrue(repo.cancel("test", "orders", future.id()));
    TaskView t = due();
    claim(t);
    assertFalse(repo.cancel("test", "orders", t.id()));
  }

  @Test
  void startAndCompletionAreIdempotentButOldTokensCannotWrite() {
    Execution e = claim(due());
    assertFalse(repo.start(new AttemptSignal(e.attemptId(), "wrong", "instance"), 30000));
    assertTrue(repo.start(e.signal(), 30000));
    assertTrue(repo.start(e.signal(), 30000));
    assertTrue(repo.complete(new Completion(e.signal(), TaskResult.success())));
    assertTrue(repo.complete(new Completion(e.signal(), TaskResult.success())));
    assertEquals(
        TaskStatus.SUCCEEDED, repo.find("test", "orders", e.task().id()).orElseThrow().status());
    assertFalse(repo.start(e.signal(), 30000));
  }

  @Test
  void expiredDispatchRetriesButExpiredRunningBecomesUnknown() {
    Execution dispatch = repo.claim(due().id(), 0, "instance", 1).orElseThrow();
    Execution running = claim(due());
    assertTrue(repo.start(running.signal(), 1));
    awaitExpiry();
    repo.recover(100);
    assertEquals(
        TaskStatus.WAITING,
        repo.find("test", "orders", dispatch.task().id()).orElseThrow().status());
    assertEquals(
        TaskStatus.UNKNOWN,
        repo.find("test", "orders", running.task().id()).orElseThrow().status());
    assertFalse(repo.start(dispatch.signal(), 30000));
    assertFalse(repo.complete(new Completion(running.signal(), TaskResult.success())));
  }

  @Test
  void retryCreatesFreshAttemptAndRejectsOldResult() {
    TaskView t = due();
    Execution first = claim(t);
    repo.start(first.signal(), 30000);
    assertTrue(repo.complete(new Completion(first.signal(), TaskResult.retryAfter(1, "again"))));
    awaitExpiry();
    TaskView next = repo.find("test", "orders", t.id()).orElseThrow();
    Execution second = claim(next);
    assertNotEquals(first.attemptId(), second.attemptId());
    // Retransmission is acknowledged without modifying the new attempt.
    assertTrue(repo.complete(new Completion(first.signal(), TaskResult.retryAfter(1, "again"))));
    assertEquals(
        TaskStatus.DISPATCHING, repo.find("test", "orders", t.id()).orElseThrow().status());
  }

  @Test
  void queryAndCancellationAreScoped() {
    TaskView t = due();
    assertTrue(repo.find("other", "orders", t.id()).isEmpty());
    assertFalse(repo.cancel("test", "other", t.id()));
    assertEquals(
        1, repo.list(new TaskQuery("test", "orders", null, null, null, null, null, 0, 10)).size());
    assertTrue(
        repo.list(new TaskQuery("other", "orders", null, null, null, null, null, 0, 10)).isEmpty());
  }

  @Test
  void unknownRequiresExplicitResolutionAndOldAttemptStaysInvalid() {
    TaskView task = due();
    Execution e = claim(task);
    repo.start(e.signal(), 30000);
    repo.complete(new Completion(e.signal(), TaskResult.unknown("timeout")));
    assertTrue(
        repo.resolve("test", "orders", task.id(), TaskResult.retryAfter(0, "verified safe")));
    TaskView next = repo.find("test", "orders", task.id()).orElseThrow();
    assertEquals(TaskStatus.RETRY_WAIT, next.status());
    assertTrue(repo.claim(next.id(), next.version(), "instance", 30000).isPresent());
    assertFalse(repo.start(e.signal(), 30000));
  }

  @Test
  void cursorIncludesIdWhenCreationTimesAreEqual() {
    for (int i = 0; i < 5; i++) due();
    var first = repo.list(new TaskQuery("test", "orders", null, null, null, null, null, 0, 2));
    TaskView last = first.get(first.size() - 1);
    var next =
        repo.list(
            new TaskQuery(
                "test", "orders", null, null, null, null, null, last.createdAt(), 2, last.id()));
    assertEquals(2, next.size());
    assertTrue(next.stream().noneMatch(t -> first.stream().anyMatch(f -> f.id().equals(t.id()))));
  }

  @Test
  void blankPayloadIsRejectedBeforePersistence() {
    TaskRequest r =
        new TaskRequest("test", "orders", "timeout", 1, "order", "blank", 1L, null, "", 1, 3);
    assertThrows(IllegalArgumentException.class, () -> repo.submit(r));
  }

  @Test
  void concurrentExecutorRegistrationIsIdempotentButScoped() throws Exception {
    JdbcExecutorRegistry registry = new JdbcExecutorRegistry(ds, repo, 15000);
    var registration =
        new ExecutorRegistration(
            "test",
            "orders",
            "race",
            "http://localhost:8081",
            Set.of(new CallbackKey("order.timeout", 1)),
            false);
    ExecutorService pool = Executors.newFixedThreadPool(16);
    CountDownLatch gate = new CountDownLatch(1);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int i = 0; i < 16; i++)
        futures.add(
            pool.submit(
                () -> {
                  try {
                    gate.await();
                  } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                  }
                  registry.register(registration);
                }));
      gate.countDown();
      for (Future<?> f : futures) f.get();
      assertEquals(1, registry.list("test", "orders").size());
      assertThrows(
          IllegalArgumentException.class,
          () ->
              registry.register(
                  new ExecutorRegistration(
                      "test",
                      "other",
                      "race",
                      "http://localhost:8081",
                      registration.callbacks(),
                      false)));
    } finally {
      pool.shutdownNow();
    }
  }
}
