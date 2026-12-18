package io.github.scorpioaeolus.kairos.server;

import io.github.scorpioaeolus.kairos.common.*;
import java.util.*;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("kairos.server")
public record ServerProperties(
    List<ApplicationCredential> applications,
    @DefaultValue("1000") long scanMillis,
    @DefaultValue("50") long tickMillis,
    @DefaultValue("20000") int wheelCapacity,
    @DefaultValue("16") int dispatchConcurrency,
    @DefaultValue("1000") int dispatchQueueCapacity,
    @DefaultValue("30000") long executionLeaseMillis,
    @DefaultValue("15000") long executorTimeoutMillis,
    @DefaultValue("5000") long preloadWindowMillis,
    @DefaultValue("false") boolean legacyCredentialsEnabled) {
  public ServerProperties(
      List<ApplicationCredential> applications,
      long scanMillis,
      long tickMillis,
      int wheelCapacity,
      int dispatchConcurrency,
      int dispatchQueueCapacity,
      long executionLeaseMillis,
      long executorTimeoutMillis) {
    this(
        applications,
        scanMillis,
        tickMillis,
        wheelCapacity,
        dispatchConcurrency,
        dispatchQueueCapacity,
        executionLeaseMillis,
        executorTimeoutMillis,
        5000,
        true);
  }

  @org.springframework.boot.context.properties.bind.ConstructorBinding
  public ServerProperties {
    applications = applications == null ? List.of() : List.copyOf(applications);
    Checks.require(
        preloadWindowMillis >= 1 && preloadWindowMillis <= 60000,
        "preload-window-millis must be 1..60000");
    Checks.require(
        scanMillis >= 10
            && tickMillis >= 1
            && wheelCapacity > 0
            && dispatchConcurrency > 0
            && dispatchQueueCapacity > 0,
        "Invalid scheduling settings");
    Checks.require(
        executionLeaseMillis >= 15000 && executorTimeoutMillis >= 10000,
        "Leases too short for heartbeat protocol");
    Set<String> tokens = new HashSet<>(), scopes = new HashSet<>();
    for (var a : applications) {
      Checks.require(tokens.add(a.token()), "Tokens must be unique");
      Checks.require(
          scopes.add(a.namespace() + "/" + a.application()),
          "One credential per application scope");
    }
  }

  public record ApplicationCredential(
      String namespace, String application, String token, Set<String> executorHosts) {
    @Override
    public String toString() {
      return "ApplicationCredential[namespace=" + namespace + ", application=" + application + "]";
    }

    public ApplicationCredential {
      Checks.text(namespace, "namespace", 64);
      Checks.text(application, "application", 64);
      Checks.text(token, "token", 256);
      Checks.require(token.length() >= 32, "token must be at least 32 characters");
      Checks.require(executorHosts != null, "executor-hosts must be explicitly allowed");
      executorHosts = Set.copyOf(executorHosts);
    }
  }
}
