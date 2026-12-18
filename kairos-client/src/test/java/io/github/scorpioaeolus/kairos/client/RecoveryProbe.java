package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;

/**
 * Explicitly invoked against an isolated test application. Only the drill handler is allowed.
 * This probe never changes network settings or database topology.
 */
public final class RecoveryProbe {
  private static String env(String key) {
    return Checks.text(System.getenv(key), key, 512);
  }

  public static void main(String[] args) throws InterruptedException {
    Checks.require(args.length == 2 && args[0].equals("--isolated-drill"), "Explicit drill flag required");
    int count = Integer.parseInt(args[1]);
    Checks.require(count > 0 && count <= 200, "Expected 1..200 tasks");
    String url=env("KAIROS_DRILL_URL"), app=env("KAIROS_DRILL_APP"), ns=env("KAIROS_DRILL_NAMESPACE");
    Checks.require(app.startsWith("drill-") && url.startsWith("https://"), "Use a drill application and HTTPS");
    var client = new KairosClient(url,env("KAIROS_DRILL_TOKEN"),ns,app);
    String run = UUID.randomUUID().toString();
    long at = System.currentTimeMillis()+60000L;
    Map<String,String> tasks = new LinkedHashMap<>();
    System.out.printf("run=%s scheduledAt=%d%n",run,at);
    for (int i=0;i<count;i++) {
      String key = run+"-"+i;
      var request = new TaskRequest(ns,app,"kairos.drill",1,key,key,at,null,"{}",1,1);
      var accepted = client.submit(request);
      Checks.require(request.equals(accepted.request()) && accepted.scheduledAt()==at
          && !tasks.containsKey(accepted.id()), "Invalid acceptance");
      tasks.put(accepted.id(),key);
    }
    Checks.require(System.currentTimeMillis()<at, "Setup exceeded 60 seconds, discard this run");
    System.out.println("Ready for operator fault. Restore the test environment before the deadline.");
    Thread.sleep(Math.max(0,at-System.currentTimeMillis()));
    observe(client,tasks,at);
  }

  static void observe(KairosClient client,Map<String,String> pending,long at) throws InterruptedException {
    int unavailable=0;
    List<Long> lag = new ArrayList<>();
    long until = at + 900000L;
    while (!pending.isEmpty() && System.currentTimeMillis()<until) {
      var iterator = pending.entrySet().iterator();
      while (iterator.hasNext() && System.currentTimeMillis()<until) {
        var row = iterator.next();
        TaskView task;
        try {
          task = client.find(row.getKey());
        } catch (KairosHttpException failure) {
          if (failure.status()<500 && failure.status()!=429) throw failure;
          unavailable++;
          break;
        } catch (IllegalStateException transport) {
          unavailable++;
          break;
        }
        Checks.require(row.getKey().equals(task.id()) && row.getValue().equals(task.request().idempotencyKey())
            && task.scheduledAt()==at, "Wrong task");
        switch (task.status()) {
          case SUCCEEDED -> {
            Checks.require(task.startedAt()!=null && task.startedAt()>=at && task.attempts()==1,
                "Investigate start time or retry count");
            lag.add(task.startedAt()-at);
            iterator.remove();
          }
          case WAITING, DISPATCHING, RUNNING, RETRY_WAIT -> { }
          default -> throw new IllegalStateException("Investigate "+task.id()+" "+task.status());
        }
      }
      if (!pending.isEmpty()) Thread.sleep(2000);
    }
    System.out.printf("success=%d pending=%d unavailablePolls=%d%n",lag.size(),pending.size(),unavailable);
    Checks.require(pending.isEmpty(), "Unfinished tasks");
    Collections.sort(lag);
    System.out.printf("startedP99Ms=%d maxMs=%d%n",lag.get((99*lag.size()-1)/100),lag.get(lag.size()-1));
  }

  private RecoveryProbe() {}
}
