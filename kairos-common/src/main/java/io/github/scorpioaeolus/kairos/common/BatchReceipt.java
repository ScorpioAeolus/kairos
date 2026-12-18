package io.github.scorpioaeolus.kairos.common;

/** A null receipt indicates a transient failure. Keep the original result for replay. */
public record BatchReceipt(String attemptId, boolean lateEvidence, CompletionReceipt receipt) {}
