package io.github.scorpioaeolus.kairos.client;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ResultReplayTest {
  @TempDir Path directory;

  private void seed(int size) {
    try (ResultOutbox box = new ResultOutbox(directory)) {
      for (int i = 0; i < size; i++)
        box.save(new Completion(new AttemptSignal("id-" + i, "token", "old"), TaskResult.success()));
    }
  }

  private ExecutorRuntime runtime(CenterGateway gateway) {
    return runtime(gateway, ReporterSettings.defaults());
  }

  private ExecutorRuntime runtime(CenterGateway gateway, ReporterSettings settings) {
    return new ExecutorRuntime(gateway, "test", "orders", "http://localhost:9090",
        List.of(new ExecutorRuntimeTest().handler(e -> TaskResult.success())), directory, 1, settings);
  }

  @Test
  void stalledReceiptDoesNotHoldUpOtherPersistedResults() throws Exception {
    seed(4);
    var slow = new BlockingCenter();
    try (var runtime = runtime(slow)) {
      runtime.start();
      try {
        assertTrue(slow.others.await(1500, TimeUnit.MILLISECONDS));
        assertEquals(1, slow.blocked.getCount());
      } finally {
        slow.blocked.countDown();
      }
    }
  }

  private static final class BlockingCenter extends ExecutorRuntimeTest.Center {
    final CountDownLatch blocked = new CountDownLatch(1), others = new CountDownLatch(3);
    final AtomicBoolean first = new AtomicBoolean(true);

    public boolean complete(Completion completion) {
      if (!first.getAndSet(false)) others.countDown();
      else {
        try {
          blocked.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
      return super.complete(completion);
    }
  }

  @Test
  void repeatedUnavailableResponsesStopFanoutAndRetainAllFiles() {
    seed(64);
    AtomicInteger calls = new AtomicInteger();
    var unavailable = new ExecutorRuntimeTest.Center() {
      public boolean complete(Completion completion) {
        calls.incrementAndGet();
        throw new KairosHttpException(503, "unavailable");
      }
    };
    try (var runtime = runtime(unavailable)) {
      runtime.flushResults();
      int sent = calls.get();
      assertTrue(sent > 0 && sent < 32, "outage requests: " + sent);
      runtime.flushResults();
      assertEquals(sent, calls.get());
      assertEquals(64, runtime.pendingResults());
      assertTrue(runtime.registration().draining());
    }
  }

  @Test
  void shortageOfSpaceRejectsNewWorkButStillDeliversOldResults() {
    seed(1);
    var policy = new ReporterSettings(2, 20, 1000, 10, 2, 100, Long.MAX_VALUE);
    try (var runtime = runtime(new ExecutorRuntimeTest.Center(), policy)) {
      var work = new ExecutorRuntimeTest().execution("new", runtime.instanceId());
      assertEquals(DeliveryReply.Status.BUSY, runtime.accept(work).status());
      runtime.flushResults();
      assertEquals(0, runtime.pendingResults());
      assertTrue(runtime.registration().draining());
    }
  }

  @Test
  void overloadStopsAndThenResumesAdmission() {
    seed(9);
    var policy = new ReporterSettings(2, 3, 1000, 10, 2, 100, 0);
    try (var runtime = runtime(new ExecutorRuntimeTest.Center(), policy)) {
      assertTrue(runtime.registration().draining());
      runtime.flushResults();
      assertTrue(runtime.registration().draining());
      runtime.flushResults();
      assertFalse(runtime.registration().draining());
      assertEquals(3, runtime.pendingResults());
    }
  }

  @Test
  void oneProbeReopensAndDrainsWithoutLosingRetryFiles() throws Exception {
    seed(12);
    var gateway = new RecoveringCenter();
    var policy = new ReporterSettings(2, 20, 200, 20, 1, 100, 0);
    try (var runtime = runtime(gateway, policy)) {
      runtime.flushResults();
      assertTrue(runtime.registration().draining());
      assertEquals(12, runtime.pendingResults());
      Thread.sleep(700);
      gateway.online = true;
      try {
        runtime.flushResults();
        assertEquals(1, gateway.probes.get());
        assertTrue(runtime.registration().draining());
      } finally {
        gateway.unblock.countDown();
      }
      new ExecutorRuntimeTest().await(() -> runtime.pendingResults() == 11);
      runtime.flushResults();
      assertFalse(runtime.registration().draining());
      assertEquals(0, runtime.pendingResults());
      assertEquals(12, gateway.results.size());
    }
  }

  static final class RecoveringCenter extends ExecutorRuntimeTest.Center {
    final CountDownLatch unblock = new CountDownLatch(1);
    final AtomicInteger probes = new AtomicInteger();
    volatile boolean online;

    public boolean complete(Completion c) {
      if (!online) throw new KairosHttpException(503, "unavailable");
      probes.incrementAndGet();
      try {
        unblock.await(5, TimeUnit.SECONDS);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(interrupted);
      }
      return super.complete(c);
    }
  }

  @Test
  void inFlightAttemptIsNeverResubmittedAndLockStaysUntilShutdown() throws Exception {
    seed(5);
    var gateway = new RecoveringCenter();
    gateway.online = true;
    var policy = new ReporterSettings(2, 10, 200, 20, 2, 100, 0);
    try (var runtime = runtime(gateway, policy)) {
      runtime.flushResults();
      runtime.flushResults();
      assertEquals(2, gateway.probes.get());
      assertThrows(java.nio.channels.OverlappingFileLockException.class, () -> new ResultOutbox(directory));
    }
    try (var box = new ResultOutbox(directory)) {
      assertEquals(5, box.size());
    }
  }

  @Test
  void localRetryClassificationCannotQuarantineAValidFile() {
    seed(1);
    try (var box = new ResultOutbox(directory)) {
      assertThrows(IllegalStateException.class, () -> box.load(5, ResultReplayTest::brokenSelector));
      assertEquals(1, box.load(5).size());
    }
  }

  private static boolean brokenSelector(Completion ignored) {
    throw new IllegalStateException("local state failure");
  }

  @Test
  void absentReceiptCannotDeleteAnUnconfirmedFile() {
    seed(1);
    try (var box = new ResultOutbox(directory)) {
      Completion item = box.load(1).get(0);
      box.acknowledge(item, null);
      assertEquals(1, box.size());
    }
  }

  @Test
  void batchKeepsOnlyUnconfirmedResults() {
    seed(3);
    var gateway = new PartialBatch();
    try (var runtime = runtime(gateway)) {
      runtime.flushResults();
      assertEquals(1, runtime.pendingResults());
      assertEquals(1, gateway.calls.get());
    }
    try (var box = new ResultOutbox(directory)) {
      assertEquals("id-1", box.load(3).get(0).signal().attemptId());
    }
  }

  static final class PartialBatch extends ExecutorRuntimeTest.Center {
    final AtomicInteger calls = new AtomicInteger();

    public int resultBatchSize() {
      return 10;
    }

    public List<CompletionReceipt> receiveResults(List<Completion> batch) {
      calls.incrementAndGet();
      List<CompletionReceipt> replies = new java.util.ArrayList<>();
      for (Completion c : batch) {
        replies.add(c.signal().attemptId().equals("id-1") ? null : CompletionReceipt.APPLIED);
      }
      return replies;
    }
  }
}
