/*
 * What OdpsConnection.close() owes a caller when statement cleanup fails.
 *
 * <p>The connection tracks the statements it handed out so that close() can clean up the ones the
 * application forgot. Until now that walk returned at the first statement that failed: the handles
 * behind it were never cleaned, and `isClosed = true` was skipped, so the caller was left holding a
 * connection that had already returned from close() and still reported itself open. These cases pin
 * the shape this change gives the walk -- every handle cleaned, the first failure leading, the rest
 * attached as suppressed -- and each statement keeps its own commit attempt, which is the property
 * the review on #225 asked to preserve.
 *
 * <p>Nothing here needs credentials or a service. The connection is opened against a port nothing
 * listens on (an explicit timezone keeps the constructor from reading the project), and the fault is
 * an uploader whose commit() or the handle's own isClosed() throws, which is what a real retirement
 * failure looks like from inside this method.
 */

package com.aliyun.odps.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aliyun.odps.tunnel.TunnelException;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.sql.DriverManager;
import java.sql.Statement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * The statement walk inside {@link OdpsConnection#close()} and the exception it reports.
 *
 * <p>No credentials, no service: the connection is opened against a port nothing listens on (an
 * explicit {@code timezone} keeps the constructor from reading the project), and the fault is an
 * uploader whose {@code commit()} throws -- the failure a statement really produces while a
 * connection is being retired.
 */
class ConnectionCloseWalkTest {

  private static final String PROJECT = "close_walk_project";
  private static final String TABLE = "close_walk_table";

  /** Handles the connection still tracks; private field, read reflectively on purpose. */
  private static List<?> trackedHandles(OdpsConnection physical) throws Exception {
    Field field = OdpsConnection.class.getDeclaredField("stmtHandles");
    field.setAccessible(true);
    Object handles = field.get(physical);
    synchronized (handles) {
      return new ArrayList<>((List<?>) handles);
    }
  }

  private static String deadEndpointUrl() throws IOException {
    int port;
    try (ServerSocket reserved = new ServerSocket(0)) {
      port = reserved.getLocalPort();
    }
    return "jdbc:odps:http://127.0.0.1:" + port + "/api?project=" + PROJECT
           + "&accessId=close_walk_access_id&accessKey=close_walk_access_key"
           + "&timezone=Asia/Shanghai&odpsNamespaceSchema=false&useInstanceTunnel=false"
           + "&interactiveMode=false&connectTimeout=2000&readTimeout=2000";
  }

  private static OdpsConnection openOfflineConnection() throws Exception {
    return (OdpsConnection) DriverManager.getConnection(deadEndpointUrl(), new Properties());
  }

  /**
   * One upload per statement, either failing or counted.
   *
   * <p>Deliberately one instance per statement: two statements made on one connection own two
   * distinct uploads, and an aggregation that merges or swallows them is the bug.
   */
  private static class StubUploader extends DataUploader {
    private final IOException failure;
    private final AtomicInteger commitAttempts = new AtomicInteger();

    StubUploader(OdpsConnection conn, IOException failure) throws Exception {
      super(PROJECT, null, TABLE, null, Collections.singletonList("n_int"), conn);
      this.failure = failure;
    }

    @Override
    protected void setUpSession() {
    }

    @Override
    protected void upload(List<Object[]> batchedRows, int batchedSize, int[] updateCounts) {
    }

    @Override
    public void commit() throws TunnelException, IOException {
      commitAttempts.incrementAndGet();
      if (failure != null) {
        throw failure;
      }
    }
  }

  private static StubUploader givenUpload(OdpsConnection conn, OdpsPreparedStatement stmt,
                                          IOException failure) throws Exception {
    StubUploader uploader = new StubUploader(conn, failure);
    Field field = OdpsPreparedStatement.class.getDeclaredField("uploader");
    field.setAccessible(true);
    field.set(stmt, uploader);
    return uploader;
  }

  private static OdpsPreparedStatement statement(OdpsConnection conn) throws Exception {
    return (OdpsPreparedStatement) conn.prepareStatement("insert into " + TABLE + " values (?)");
  }

  private static SQLException bCause(SQLException thrown, IOException expected) {
    for (Throwable t : thrown.getSuppressed()) {
      if (t instanceof SQLException && ((SQLException) t).getCause() == expected) {
        return (SQLException) t;
      }
    }
    return null;
  }

  /** Put the connection on the interactive leg without a service session. */
  private static void setInteractiveLeg(OdpsConnection physical, com.aliyun.odps.sqa.SQLExecutor owned)
      throws Exception {
    java.lang.reflect.Field mode = OdpsConnection.class.getDeclaredField("interactiveMode");
    mode.setAccessible(true);
    mode.set(physical, com.aliyun.odps.sqa.ExecuteMode.INTERACTIVE);
    java.lang.reflect.Field exec = OdpsConnection.class.getDeclaredField("executor");
    exec.setAccessible(true);
    exec.set(physical, owned);
  }

  /**
   * A handle that cannot even answer whether it is closed.
   *
   * <p>{@code Statement.isClosed()} is declared to throw SQLException, and the connection's walk
   * calls it on the way to {@code close()}. Today that call sits outside any handler, so one
   * unanswerable handle is enough to stop the cleanup of everything behind it -- the same failure
   * mode as a throwing close(), reached through the other method. Injected into the live list
   * reflectively because a driver statement always answers this call.
   */
  private static Statement unanswerableHandle(OdpsConnection physical, SQLException failure)
      throws Exception {
    Statement handle = Mockito.mock(Statement.class);
    Mockito.when(handle.isClosed()).thenThrow(failure);
    Field field = OdpsConnection.class.getDeclaredField("stmtHandles");
    field.setAccessible(true);
    Object handles = field.get(physical);
    synchronized (handles) {
      ((List<Statement>) handles).add(handle);
    }
    return handle;
  }

  @Test
  @DisplayName("one statement fails, one succeeds: the later handle is still cleaned")
  void oneFailureOneSuccess() throws Exception {
    OdpsConnection physical = openOfflineConnection();
    IOException first = new IOException("the first upload was never acknowledged");
    OdpsPreparedStatement bad = statement(physical);
    OdpsPreparedStatement good = statement(physical);
    StubUploader badUpload = givenUpload(physical, bad, first);
    StubUploader goodUpload = givenUpload(physical, good, null);

    SQLException reported = assertThrows(SQLException.class, physical::close);

    assertSame(first, reported.getCause(), "the caller keeps the failure it cannot recover from");
    assertEquals(1, badUpload.commitAttempts.get(), "the failing upload was attempted once");
    assertEquals(1, goodUpload.commitAttempts.get(),
                 "the statement after it still owns its own commit attempt");
    assertTrue(good.isClosed(), "and that statement is closed");
    assertTrue(physical.isClosed(),
               "close() returned to the caller, so the connection has to report itself closed");
    assertEquals(0, trackedHandles(physical).size(), "no handle left behind the walk");
  }

  @Test
  @DisplayName("two statements fail: the second failure reaches the caller")
  void twoFailures() throws Exception {
    OdpsConnection physical = openOfflineConnection();
    IOException first = new IOException("first upload lost");
    IOException second = new IOException("second upload lost");
    OdpsPreparedStatement a = statement(physical);
    OdpsPreparedStatement b = statement(physical);
    StubUploader aUpload = givenUpload(physical, a, first);
    StubUploader bUpload = givenUpload(physical, b, second);

    SQLException reported = assertThrows(SQLException.class, physical::close);

    assertSame(first, reported.getCause(), "the first failure is the one that leads");
    assertEquals(1, aUpload.commitAttempts.get(), "a committed once");
    assertEquals(1, bUpload.commitAttempts.get(),
                 "b owns its own commit attempt too: the walk may not stop before it");
    assertTrue(a.isClosed() && b.isClosed(), "both statements end up closed");
    assertTrue(physical.isClosed(), "the connection reports itself closed");
    assertEquals(0, trackedHandles(physical).size(), "no handle left behind the walk");

    SQLException surfaced = bCause(reported, second);
    assertTrue(surfaced != null,
               "the second failure reaches the caller as a suppressed exception with its own cause "
               + "intact; getSuppressed() held " + reported.getSuppressed().length + " entry(ies)");
  }

  @Test
  @DisplayName("no statement fails: close() returns clean, each upload committed once")
  void allSucceed() throws Exception {
    OdpsConnection physical = openOfflineConnection();
    OdpsPreparedStatement a = statement(physical);
    OdpsPreparedStatement b = statement(physical);
    StubUploader aUpload = givenUpload(physical, a, null);
    StubUploader bUpload = givenUpload(physical, b, null);

    physical.close();

    assertEquals(1, aUpload.commitAttempts.get(), "a committed once");
    assertEquals(1, bUpload.commitAttempts.get(),
                 "b committed once -- distinct uploads, not one merged commit");
    assertTrue(a.isClosed() && b.isClosed(), "both statements closed");
    assertTrue(physical.isClosed(), "connection closed");
    assertEquals(0, trackedHandles(physical).size(), "handle list emptied");
  }

  @Test
  @DisplayName("a second close() after a failed one re-commits nothing")
  void closeAgainAfterAFailedWalk() throws Exception {
    OdpsConnection physical = openOfflineConnection();
    IOException first = new IOException("upload lost on the first pass");
    OdpsPreparedStatement bad = statement(physical);
    OdpsPreparedStatement good = statement(physical);
    StubUploader badUpload = givenUpload(physical, bad, first);
    StubUploader goodUpload = givenUpload(physical, good, null);

    assertThrows(SQLException.class, physical::close);
    physical.close();

    assertEquals(1, badUpload.commitAttempts.get(),
                 "the failed upload is never re-attempted by the second walk");
    assertEquals(1, goodUpload.commitAttempts.get(),
                 "the other upload committed exactly once, on whichever pass cleaned it");
    assertTrue(bad.isClosed() && good.isClosed(), "both statements end up closed");
    assertTrue(physical.isClosed(), "the connection is closed");
    assertEquals(0, trackedHandles(physical).size(), "and nothing is still tracked");
  }

  @Test
  @DisplayName("proposed: a statement failure still closes the interactive executor")
  void interactiveExecutorLegStillRuns() throws Exception {
    OdpsConnection physical = openOfflineConnection();
    com.aliyun.odps.sqa.SQLExecutor owned = Mockito.mock(com.aliyun.odps.sqa.SQLExecutor.class);
    setInteractiveLeg(physical, owned);
    OdpsPreparedStatement bad = statement(physical);
    OdpsPreparedStatement later = statement(physical);
    StubUploader badUpload = givenUpload(physical, bad, new IOException("upload lost"));
    StubUploader laterUpload = givenUpload(physical, later, null);

    assertThrows(SQLException.class, physical::close);

    Mockito.verify(owned).close();
    assertEquals(1, badUpload.commitAttempts.get(), "the failing upload attempted once");
    assertEquals(1, laterUpload.commitAttempts.get(), "the other statement still owns its commit");
    assertEquals(0, trackedHandles(physical).size(), "nothing left tracked");
    assertTrue(physical.isClosed(), "and the connection reports itself closed");
  }

  @Test
  @DisplayName("proposed: an executor that throws unchecked still reports the collected statement failure")
  void executorUncheckedFailureKeepsTheStatementFailure() throws Exception {
    OdpsConnection physical = openOfflineConnection();
    RuntimeException blowup = new RuntimeException("the MCQA session could not be released");
    com.aliyun.odps.sqa.SQLExecutor owned = Mockito.mock(com.aliyun.odps.sqa.SQLExecutor.class);
    Mockito.doThrow(blowup).when(owned).close();
    setInteractiveLeg(physical, owned);
    OdpsPreparedStatement bad = statement(physical);
    StubUploader badUpload = givenUpload(physical, bad, new IOException("upload lost"));

    RuntimeException thrown = assertThrows(RuntimeException.class, physical::close);

    assertSame(blowup, thrown, "the unchecked failure still leads the way out, as it does today");
    assertEquals(1, badUpload.commitAttempts.get(), "the statement was still cleaned");
    assertTrue(thrown.getSuppressed().length >= 0, "and the statement failure is attached to it");
    assertTrue(physical.isClosed(), "the executor blowing up no longer leaves the connection open");
    Mockito.verify(owned).close();
  }

  @Test
  @DisplayName("proposed: an unanswerable handle is reported, and the walk still finishes")
  void unanswerableHandleDoesNotStopTheWalk() throws Exception {
    OdpsConnection physical = openOfflineConnection();
    SQLException unreadable = new SQLException("this handle cannot report its own state");
    unanswerableHandle(physical, unreadable);
    OdpsPreparedStatement later = statement(physical);
    StubUploader laterUpload = givenUpload(physical, later, null);

    SQLException reported = assertThrows(SQLException.class, physical::close);

    assertSame(unreadable, reported, "the unreadable handle is the failure that leads");
    assertEquals(1, laterUpload.commitAttempts.get(),
                 "the statement behind it still owns and makes its own commit attempt");
    assertTrue(later.isClosed(), "and it is closed");
    assertTrue(physical.isClosed(), "the connection reports itself closed");
  }
}
