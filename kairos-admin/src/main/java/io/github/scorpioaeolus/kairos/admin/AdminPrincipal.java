package io.github.scorpioaeolus.kairos.admin;

import java.util.Set;

public record AdminPrincipal(
    String id, String username, boolean admin, Set<String> permissions, Set<String> groupIds) {}
