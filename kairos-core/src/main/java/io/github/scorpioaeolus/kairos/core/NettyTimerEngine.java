package io.github.scorpioaeolus.kairos.core;

import io.netty.util.HashedWheelTimer;
import java.util.concurrent.TimeUnit;

public final class NettyTimerEngine implements TimerEngine {
  private final HashedWheelTimer timer;

  public NettyTimerEngine(long tickMillis) {
    if (tickMillis < 1) throw new IllegalArgumentException("tickMillis must be positive");
    timer =
        new HashedWheelTimer(
            r -> {
              Thread t = new Thread(r, "kairos-wheel");
              t.setDaemon(true);
              return t;
            },
            tickMillis,
            TimeUnit.MILLISECONDS,
            512);
  }

  public Handle schedule(Runnable notification, long delayMillis) {
    var timeout =
        timer.newTimeout(t -> notification.run(), Math.max(delayMillis, 0), TimeUnit.MILLISECONDS);
    return () -> timeout.cancel();
  }

  public void close() {
    timer.stop();
  }
}
