package io.github.scorpioaeolus.kairos.core;

import static org.junit.jupiter.api.Assertions.*;

import io.github.scorpioaeolus.kairos.common.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.springframework.jdbc.core.JdbcTemplate;

abstract class DatabaseFixture {
  JdbcTaskRepository repo;
  JdbcDataSource ds;

  @BeforeEach
  void setup() throws Exception {
    ds = new JdbcDataSource();
    ds.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1");
    JdbcTemplate jdbc = new JdbcTemplate(ds);
    String sql = Files.readString(Path.of("../scripts/mysql/core-schema.sql"));
    try (java.sql.Connection c = ds.getConnection()) {
      org.springframework.jdbc.datasource.init.ScriptUtils.executeSqlScript(
          c,
          new org.springframework.core.io.ByteArrayResource(
              sql.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }
    repo = new JdbcTaskRepository(ds);
  }

  TaskRequest request(String key, long time) {
    return new TaskRequest(
        "test", "orders", "order.timeout", 1, "order-1", key, time, null, "{}", 1, 3);
  }

  TaskView due() {
    return repo.submit(request(UUID.randomUUID().toString(), 1));
  }

  Execution claim(TaskView t) {
    return repo.claim(t.id(), t.version(), "instance", 30000).orElseThrow();
  }

  void awaitExpiry() {
    try {
      Thread.sleep(20);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }
}
