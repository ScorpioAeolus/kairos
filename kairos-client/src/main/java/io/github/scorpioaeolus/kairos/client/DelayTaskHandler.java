package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;

public interface DelayTaskHandler {
  String name();

  default int version() {
    return 1;
  }

  default TaskResult recover(Execution execution) throws Exception {
    return TaskResult.unknown("Recovery requires business verification");
  }

  TaskResult execute(Execution execution) throws Exception;
}
