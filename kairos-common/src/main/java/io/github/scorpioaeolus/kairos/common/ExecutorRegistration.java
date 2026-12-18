package io.github.scorpioaeolus.kairos.common;

public record ExecutorRegistration(
    String namespace,
    String application,
    String instanceId,
    String address,
    java.util.Set<CallbackKey> callbacks,
    boolean draining) {
  public ExecutorRegistration {
    Checks.text(namespace, "namespace", 64);
    Checks.text(application, "application", 64);
    Checks.text(instanceId, "instanceId", 64);
    Checks.text(address, "address", 512);
    java.net.URI uri = java.net.URI.create(address);
    Checks.require(
        ("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
            && uri.getHost() != null
            && uri.getUserInfo() == null
            && uri.getQuery() == null
            && uri.getFragment() == null,
        "address must be HTTP(S) origin");
    Checks.require(
        uri.getPath() == null || uri.getPath().isEmpty() || uri.getPath().equals("/"),
        "address must not contain a path");
    Checks.require(
        callbacks != null && !callbacks.isEmpty() && callbacks.size() <= 200,
        "callbacks required, max 200");
    callbacks = java.util.Set.copyOf(callbacks);
  }
}
