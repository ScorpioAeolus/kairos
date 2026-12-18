package io.github.scorpioaeolus.kairos.admin;

import java.util.Set;

public record ApplicationAccess(
    String namespace, String application, Set<String> permissions, Set<String> executorHosts) {}
