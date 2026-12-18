package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.common.*;
import io.github.scorpioaeolus.kairos.core.JdbcTaskRepository;
import java.util.*;
import org.slf4j.*;
import org.springframework.stereotype.Service;

@Service
final class ResultBatchService {
  private static final Logger LOG = LoggerFactory.getLogger(ResultBatchService.class);
  private final JdbcTaskRepository repo;

  ResultBatchService(JdbcTaskRepository repo) {
    this.repo = repo;
  }

  List<BatchReceipt> receive(ServerProperties.ApplicationCredential scope, List<Completion> batch) {
    Checks.require(batch != null && !batch.isEmpty() && batch.size() <= 50,
        "Expected 1..50 results");
    for (Completion item : batch) Checks.require(item != null, "Expected a completion");
    List<BatchReceipt> receipts = new ArrayList<>(batch.size());
    for (Completion item : batch) {
      CompletionReceipt receipt = receiveOne(scope, item);
      receipts.add(new BatchReceipt(item.signal().attemptId(), item.lateEvidence(), receipt));
    }
    return receipts;
  }

  private CompletionReceipt receiveOne(ServerProperties.ApplicationCredential scope, Completion item) {
    try {
      TaskView task = repo.taskForAttempt(item.signal().attemptId()).orElse(null);
      if (task == null || !scope.namespace().equals(task.request().namespace())
          || !scope.application().equals(task.request().application())) return CompletionReceipt.REJECTED;
      return repo.receive(item);
    } catch (RuntimeException failure) {
      LOG.warn("Result not confirmed for attempt {}, error {}", item.signal().attemptId(),
          failure.getClass().getSimpleName());
      return null;
    }
  }
}
