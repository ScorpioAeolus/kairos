package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.*;

public interface DispatchTransport {
  default java.util.concurrent.CompletionStage<DeliveryReply> sendAsync(
      ExecutorRegistration target, Execution execution) {
    try {
      send(target, execution);
      return java.util.concurrent.CompletableFuture.completedFuture(
          new DeliveryReply(DeliveryReply.Status.ACCEPTED));
    } catch (Exception e) {
      return java.util.concurrent.CompletableFuture.failedFuture(e);
    }
  }

  void send(ExecutorRegistration target, Execution execution) throws Exception;
}
