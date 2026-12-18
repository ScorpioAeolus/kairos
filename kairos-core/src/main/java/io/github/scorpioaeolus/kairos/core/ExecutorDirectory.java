package io.github.scorpioaeolus.kairos.core;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.Optional;

public interface ExecutorDirectory {
  Optional<ExecutorRegistration> select(TaskRef task);
}
