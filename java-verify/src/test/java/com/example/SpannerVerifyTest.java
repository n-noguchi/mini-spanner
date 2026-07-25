package com.example;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Instance;
import com.google.cloud.spanner.InstanceAdminClient;
import com.google.cloud.spanner.InstanceConfigId;
import com.google.cloud.spanner.InstanceId;
import com.google.cloud.spanner.InstanceInfo;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Integration test run by Maven inside the Compose verify profile. */
class SpannerVerifyTest {
  private static final String PROJECT = "test-project";
  private static final String INSTANCE = "java-instance";
  private static final String DATABASE = "java-db";
  private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(90);

  private Spanner spanner;
  private DatabaseClient client;

  @BeforeEach
  void connectAndResetRows() throws Exception {
    // -Dspanner.hosts is deliberately supported for local/CI invocation; Compose uses SPANNER_HOSTS.
    List<String> hosts = Arrays.stream(System.getProperty("spanner.hosts",
            System.getenv().getOrDefault("SPANNER_HOSTS", "node1:9010,node2:9010,node3:9010"))
        .split(","))
        .map(String::trim)
        .filter(host -> !host.isEmpty())
        .toList();
    if (hosts.isEmpty()) {
      throw new IllegalArgumentException("SPANNER_HOSTS or -Dspanner.hosts must contain a host");
    }

    Throwable lastFailure = null;
    long deadline = System.nanoTime() + STARTUP_TIMEOUT.toNanos();
    while (System.nanoTime() < deadline) {
      for (String host : hosts) {
        Spanner candidate = null;
        try {
          candidate = SpannerOptions.newBuilder()
              .setProjectId(PROJECT)
              .setEmulatorHost(host)
              .disableAdministrativeRequestRetries()
              .build()
              .getService();
          ensureFreshResources(candidate, deadline);
          spanner = candidate;
          client = spanner.getDatabaseClient(DatabaseId.of(PROJECT, INSTANCE, DATABASE));
          resetRows();
          System.out.println("[java] connected to Raft leader through " + host);
          return;
        } catch (Throwable failure) {
          lastFailure = failure;
          if (!isRetryable(failure)) {
            closeQuietly(candidate);
            throw rethrow(failure);
          }
          closeQuietly(candidate);
        }
      }
      Thread.sleep(1_000);
    }
    throw new AssertionError("No SPANNER_HOSTS candidate became ready within "
        + STARTUP_TIMEOUT.toSeconds() + " seconds", lastFailure);
  }

  @AfterEach
  void close() {
    closeQuietly(spanner);
    spanner = null;
  }

  @Test
  void officialClientCrudAndTransactions() {
    client.write(List.of(Mutation.newInsertBuilder("Singers")
        .set("SingerId").to(1L).set("FirstName").to("Marc").set("LastName").to("Richards").build()));

    try (ResultSet rows = client.singleUse().read("Singers", KeySet.singleKey(Key.of(1L)),
        List.of("SingerId", "FirstName", "LastName"))) {
      assertTrue(rows.next(), "mutation row should be readable");
      assertEquals(1L, rows.getLong("SingerId"));
      assertEquals("Marc", rows.getString("FirstName"));
      assertEquals("Richards", rows.getString("LastName"));
    }

    client.readWriteTransaction().run(tx -> {
      assertEquals(1L, tx.executeUpdate(Statement.newBuilder(
          "INSERT INTO Singers (SingerId, FirstName, LastName) VALUES (@id, @first, @last)")
          .bind("id").to(2L).bind("first").to("Catalina").bind("last").to("Smith").build()));
      return null;
    });
    try (ResultSet rows = client.singleUse().executeQuery(
        Statement.of("SELECT SingerId FROM Singers ORDER BY SingerId"))) {
      int count = 0;
      while (rows.next()) count++;
      assertEquals(2, count, "query should return both inserted rows");
    }

    client.readWriteTransaction().run(tx -> {
      tx.batchUpdate(List.of(
          Statement.of("INSERT INTO Singers (SingerId, FirstName, LastName) VALUES (3, 'Alice', 'Lee')"),
          Statement.of("UPDATE Singers SET FirstName = 'MarcUpdated' WHERE SingerId = 1")));
      return null;
    });
    try (ResultSet rows = client.singleUse().executeQuery(
        Statement.of("SELECT FirstName FROM Singers WHERE SingerId = 1"))) {
      assertTrue(rows.next());
      assertEquals("MarcUpdated", rows.getString(0));
    }
    try (ResultSet rows = client.singleUse().executeQuery(Statement.of("SELECT COUNT(*) FROM Singers"))) {
      assertTrue(rows.next());
      assertEquals(3L, rows.getLong(0));
    }
  }

  /**
   * Always exercises CreateInstance and CreateDatabase/initial-Ddl. A pre-existing test instance is
   * deleted and recreated; a newly-created instance is used directly.
   */
  private static void ensureFreshResources(Spanner service, long deadline) throws Exception {
    InstanceAdminClient instances = service.getInstanceAdminClient();
    DatabaseAdminClient databases = service.getDatabaseAdminClient();
    // The normal path detects an existing instance from CreateInstance's ALREADY_EXISTS result.
    // The preflight also covers mini-spanner versions that currently implement CreateInstance as
    // an upsert, so repeated verification still starts from a new instance/database.
    boolean instanceExisted = instanceExists(instances, deadline);
    boolean instanceCreated = createInstance(instances, deadline);
    if (!instanceCreated || instanceExisted) {
      // mini-spanner currently retains a database when its parent instance is removed, so remove
      // the dedicated database first to guarantee that the following initial DDL is new.
      dropDatabaseIfPresent(databases, deadline);
      callWithTimeout(() -> {
        instances.deleteInstance(INSTANCE);
        return null;
      }, deadline);
      if (!createInstance(instances, deadline)) {
        throw new TimeoutException("test instance remained after delete: " + INSTANCE);
      }
    }
    databases.createDatabase(INSTANCE, DATABASE, List.of(
        "CREATE TABLE Singers (SingerId INT64 NOT NULL, FirstName STRING(100), LastName STRING(100)) "
            + "PRIMARY KEY (SingerId)")).get(operationTimeoutMillis(deadline), TimeUnit.MILLISECONDS);
  }

  private static void dropDatabaseIfPresent(DatabaseAdminClient databases, long deadline) throws Exception {
    try {
      callWithTimeout(() -> {
        databases.dropDatabase(INSTANCE, DATABASE);
        return null;
      }, deadline);
    } catch (Throwable failure) {
      if (!hasCode(failure, StatusCode.Code.NOT_FOUND)) throw rethrow(failure);
    }
  }

  /** Returns false only for ALREADY_EXISTS; every other error reaches the outer host retry loop. */
  private static boolean createInstance(InstanceAdminClient instances, long deadline) throws Exception {
    try {
      instances.createInstance(InstanceInfo.newBuilder(InstanceId.of(PROJECT, INSTANCE))
        .setInstanceConfigId(InstanceConfigId.of(PROJECT, "regional-default"))
        .setNodeCount(1).setDisplayName("Java Verify").build())
          .get(operationTimeoutMillis(deadline), TimeUnit.MILLISECONDS);
      return true;
    } catch (Throwable failure) {
      if (hasCode(failure, StatusCode.Code.ALREADY_EXISTS)) return false;
      throw rethrow(failure);
    }
  }

  private static boolean instanceExists(InstanceAdminClient instances, long deadline) throws Exception {
    try {
      return callWithTimeout(() -> instances.getInstance(INSTANCE), deadline) != null;
    } catch (Throwable failure) {
      if (hasCode(failure, StatusCode.Code.NOT_FOUND)) return false;
      throw rethrow(failure);
    }
  }

  private static long operationTimeoutMillis(long deadline) throws TimeoutException {
    long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
    if (remainingMillis <= 0) throw new TimeoutException("startup deadline elapsed");
    return Math.min(TimeUnit.SECONDS.toMillis(10), remainingMillis);
  }

  /** Runs a synchronous Admin RPC within the same per-candidate budget as operation futures. */
  private static <T> T callWithTimeout(Callable<T> action, long deadline) throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
      Thread thread = new Thread(runnable, "spanner-verify-admin");
      thread.setDaemon(true);
      return thread;
    });
    Future<T> future = executor.submit(action);
    try {
      return future.get(operationTimeoutMillis(deadline), TimeUnit.MILLISECONDS);
    } catch (TimeoutException timeout) {
      future.cancel(true);
      throw timeout;
    } catch (ExecutionException failed) {
      throw rethrow(failed.getCause());
    } finally {
      future.cancel(true);
      executor.shutdownNow();
    }
  }

  private void resetRows() {
    client.write(List.of(Mutation.delete("Singers", KeySet.newBuilder()
        .addKey(Key.of(1L)).addKey(Key.of(2L)).addKey(Key.of(3L)).build())));
  }

  private static boolean isRetryable(Throwable failure) {
    return failure instanceof TimeoutException
        || hasCode(failure, StatusCode.Code.UNAVAILABLE)
        || hasCode(failure, StatusCode.Code.DEADLINE_EXCEEDED)
        || hasCode(failure, StatusCode.Code.ABORTED)
        || hasCode(failure, StatusCode.Code.FAILED_PRECONDITION);
  }

  private static boolean hasCode(Throwable failure, StatusCode.Code code) {
    for (Throwable current = failure; current != null && current.getCause() != current;
         current = current.getCause()) {
      if (current instanceof ApiException api && api.getStatusCode().getCode() == code) return true;
      if (Status.fromThrowable(current).getCode().name().equals(code.name())) return true;
    }
    return false;
  }

  private static Exception rethrow(Throwable failure) throws Exception {
    if (failure instanceof Exception exception) return exception;
    throw (Error) failure;
  }

  private static void closeQuietly(Spanner service) {
    if (service != null) service.close();
  }
}
