package io.github.scorpioaeolus.kairos.client;

import io.github.scorpioaeolus.kairos.common.*;
import java.io.IOException;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Dedicated directory per executor process. Pending results survive process restarts on persistent
 * volumes.
 */
public final class ResultOutbox implements AutoCloseable {
  private final Path dir;
  private final FileChannel channel;
  private final FileLock lock;

  public ResultOutbox(Path directory) {
    try {
      dir = directory;
      Files.createDirectories(dir);
      channel =
          FileChannel.open(
              dir.resolve(".lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
      FileLock acquired;
      try {
        acquired = channel.tryLock();
      } catch (RuntimeException e) {
        channel.close();
        throw e;
      }
      if (acquired == null) {
        channel.close();
        throw new IllegalStateException("Outbox is already in use");
      }
      lock = acquired;
    } catch (IOException e) {
      throw new IllegalStateException("Cannot open result outbox", e);
    }
  }

  private Path path(String id) {
    return dir.resolve(UUID.nameUUIDFromBytes(id.getBytes(StandardCharsets.UTF_8)) + ".json");
  }

  static String key(Completion c) {
    return c.signal().attemptId() + (c.lateEvidence() ? ":late" : "");
  }

  public synchronized boolean hasPending(String attemptId) {
    return Files.exists(path(attemptId)) || Files.exists(path(attemptId + ":late"));
  }

  public synchronized void save(Completion c) {
    Path temporary = null;
    try {
      byte[] bytes = Json.write(c).getBytes(StandardCharsets.UTF_8);
      if (bytes.length > 2 * 1024 * 1024) throw new IOException("Result exceeds 2MiB");
      temporary = Files.createTempFile(dir, "result-", ".tmp");
      try (FileChannel file = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
        java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(bytes);
        while (buffer.hasRemaining()) file.write(buffer);
        file.force(true);
      }
      Files.move(
          temporary,
          path(key(c)),
          StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
      // A durable rename requires the parent directory entry to reach stable storage.
      try (FileChannel directory = FileChannel.open(dir, StandardOpenOption.READ)) {
        directory.force(true);
      }
    } catch (IOException | UnsupportedOperationException e) {
      throw new IllegalStateException("Cannot persist result", e);
    } finally {
      if (temporary != null)
        try {
          Files.deleteIfExists(temporary);
        } catch (IOException ignored) {
        }
    }
  }

  public List<Completion> load(int limit) {
    return load(limit, c -> true);
  }

  public synchronized List<Completion> load(
      int limit, java.util.function.Predicate<Completion> eligible) {
    try (var paths = Files.list(dir)) {
      List<Completion> valid = new ArrayList<>();
      var iterator = paths.filter(p -> p.getFileName().toString().endsWith(".json")).iterator();
      int scanned = 0;
      while (iterator.hasNext() && valid.size() < limit && scanned++ < 20000) {
        Path p = iterator.next();
        Completion c;
        try {
          Checks.require(Files.size(p) <= 2 * 1024 * 1024, "Oversized result");
          c = Json.read(Files.readString(p), Completion.class);
          Checks.require(c != null && p.equals(path(key(c))), "Result identity mismatch");
        } catch (IllegalArgumentException | java.nio.charset.MalformedInputException invalid) {
          quarantine(p);
          continue;
        }
        // A failed read or selector must never turn a valid receipt into a rejected one.
        if (c.lateEvidence() && !Files.notExists(path(c.signal().attemptId()))) continue;
        if (eligible.test(c)) valid.add(c);
      }
      return valid;
    } catch (IOException e) {
      throw new IllegalStateException("Cannot scan results", e);
    }
  }

  boolean hasSpace(long reserve) {
    try {
      return Files.getFileStore(dir).getUsableSpace() >= reserve;
    } catch (IOException e) {
      return false;
    }
  }

  public synchronized int size() {
    try (var files = Files.list(dir)) {
      return (int) files.filter(p -> p.getFileName().toString().endsWith(".json")).count();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private void quarantine(Path file) throws IOException {
    Path folder = Files.createDirectories(dir.resolve("quarantine"));
    Files.move(file, folder.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
  }

  public void acknowledge(Completion c, CompletionReceipt receipt) {
    if (receipt != null) acknowledge(c, receipt != CompletionReceipt.REJECTED);
  }

  public synchronized void acknowledge(Completion c, boolean accepted) {
    try {
      if (accepted) Files.deleteIfExists(path(key(c)));
      else quarantine(path(key(c)));
    } catch (IOException e) {
      throw new IllegalStateException("Cannot acknowledge result", e);
    }
  }

  public void close() {
    try {
      lock.release();
      channel.close();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
