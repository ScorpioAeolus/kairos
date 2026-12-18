package io.github.scorpioaeolus.kairos.core;

public interface TimerEngine extends AutoCloseable {
  interface Handle {
    void cancel();
  }

  Handle schedule(Runnable notification, long delayMillis);

  void close();
}
