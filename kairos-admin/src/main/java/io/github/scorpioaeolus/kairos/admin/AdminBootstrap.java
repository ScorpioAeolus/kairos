package io.github.scorpioaeolus.kairos.admin;

import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Explicit CLI only; never starts Spring or applies DDL. */
public final class AdminBootstrap {
  public static void main(String[] args) {
    if (args.length != 1)
      throw new IllegalArgumentException(
          "Usage: AdminBootstrap <username>; use KAIROS_BOOTSTRAP_PASSWORD, KAIROS_MASTER_KEY,"
              + " KAIROS_DB_URL, KAIROS_DB_USERNAME, KAIROS_DB_PASSWORD environment");
    var ds =
        new DriverManagerDataSource(
            required("KAIROS_DB_URL"),
            required("KAIROS_DB_USERNAME"),
            required("KAIROS_DB_PASSWORD"));
    new AdminService(ds, required("KAIROS_MASTER_KEY"))
        .bootstrap(args[0], required("KAIROS_BOOTSTRAP_PASSWORD"));
  }

  static String required(String name) {
    String v = System.getenv(name);
    if (v == null || v.isBlank()) throw new IllegalArgumentException("Missing " + name);
    return v;
  }
}
