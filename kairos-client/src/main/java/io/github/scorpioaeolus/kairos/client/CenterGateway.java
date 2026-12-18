package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;

public interface CenterGateway {
  void register(ExecutorRegistration registration);

  boolean start(AttemptSignal signal);

  boolean heartbeat(AttemptSignal signal);

  boolean complete(Completion completion);

  default AttemptView attemptStatus(AttemptSignal signal) {
    return null;
  }

  default CompletionReceipt receive(Completion completion) {
    return complete(completion) ? CompletionReceipt.APPLIED : CompletionReceipt.REJECTED;
  }

  /** Legacy transports preserve independent delivery and their original per-item contract. */
  default int resultBatchSize() {
    return 1;
  }

  default java.util.List<CompletionReceipt> receiveResults(java.util.List<Completion> batch) {
    Checks.require(batch.size() == 1, "Single completion expected");
    return java.util.List.of(receive(batch.get(0)));
  }

  default void heartbeatBatch(java.util.List<AttemptSignal> signals) {
    for (AttemptSignal s : signals) heartbeat(s);
  }
}
