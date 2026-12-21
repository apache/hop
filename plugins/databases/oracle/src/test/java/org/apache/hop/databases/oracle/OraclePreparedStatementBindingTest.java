/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.databases.oracle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Uninterruptibles;
import java.lang.reflect.Proxy;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.types.DatabaseTypeMapper;
import org.apache.hop.core.database.types.IValueBinding;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;

/**
 * Which JDBC call Oracle uses to write a string, per column type.
 *
 * <p>The column type comes from the statement's own parameter metadata, which is what the Oracle
 * driver fills in by parsing the SQL and describing the target table. Every case goes through
 * {@link DatabaseTypeMapper#getBinding}, the same lookup {@code Database.setValue} does, so these
 * also cover the dialect actually declaring the binding.
 */
class OraclePreparedStatementBindingTest {

  private static final String LOG_FIELD = "LOG_FIELD";

  /** Recursion depth that overflows {@link #SMALL_TRANSFORM_STACK} but not the describe stack. */
  private static final int DEEP_PARSE = 50_000;

  private static final long SMALL_TRANSFORM_STACK = 256L * 1024;

  private OracleDatabaseMeta oracleDatabaseMeta;
  private PreparedStatement preparedStatementMock;
  private ParameterMetaData parameterMetaData;

  @BeforeEach
  void setUp() throws SQLException {
    oracleDatabaseMeta = new OracleDatabaseMeta();
    preparedStatementMock = mock(PreparedStatement.class);
    parameterMetaData = mock(ParameterMetaData.class);
    when(preparedStatementMock.getParameterMetaData()).thenReturn(parameterMetaData);
    when(parameterMetaData.getParameterCount()).thenReturn(1);
  }

  /** What the driver describes parameter 1 as. */
  private void column(int sqlType, String typeName) throws SQLException {
    when(parameterMetaData.getParameterType(1)).thenReturn(sqlType);
    when(parameterMetaData.getParameterTypeName(1)).thenReturn(typeName);
  }

  /** Binds through the declared rule, the way the insert path reaches it. */
  private void write(IValueMeta valueMeta, Object value) throws Exception {
    write(preparedStatementMock, valueMeta, value);
  }

  private void write(
      final PreparedStatement statement, final IValueMeta valueMeta, final Object value)
      throws Exception {
    IValueBinding binding = DatabaseTypeMapper.getBinding(oracleDatabaseMeta, valueMeta);
    assertNotNull(binding, "Oracle should declare a binding for strings");
    binding.write(oracleDatabaseMeta, valueMeta, statement, 1, value);
  }

  private Database database() {
    final var meta = mock(DatabaseMeta.class);
    when(meta.getIDatabase()).thenReturn(oracleDatabaseMeta);
    return new Database(null, null, meta);
  }

  @Test
  void defaultDoesNotCacheBindTypes() throws Exception {
    final var valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    column(Types.VARCHAR, "VARCHAR2");
    write(valueMeta, "ordinary");

    column(Types.NVARCHAR, "NVARCHAR2");
    write(valueMeta, "national one");
    write(valueMeta, "national two");

    verify(preparedStatementMock).setString(1, "ordinary");
    verify(preparedStatementMock).setNString(1, "national one");
    verify(preparedStatementMock).setNString(1, "national two");
    verify(preparedStatementMock, times(3)).getParameterMetaData();
  }

  @Test
  void testDatabaseCloseEvictsOnlyTheClosedStatement() throws Exception {
    oracleDatabaseMeta.setCachePreparedStatementParameterTypes(true);
    column(Types.NVARCHAR, "NVARCHAR2");
    final var db = database();
    final var other = mock(PreparedStatement.class);
    when(other.getParameterMetaData()).thenReturn(parameterMetaData);
    final var valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    db.setValue(preparedStatementMock, valueMeta, "first", 1);
    db.setValue(other, valueMeta, "other", 1);

    db.emptyAndCommit(other, false, 0, false);
    db.emptyAndCommit(preparedStatementMock, false, 0, true);
    verify(preparedStatementMock).close();

    // Model a driver handing back the same statement object for a different column.
    column(Types.VARCHAR, "VARCHAR2");
    db.setValue(preparedStatementMock, valueMeta, "reused", 1);
    db.setValue(other, valueMeta, "still open", 1);

    verify(preparedStatementMock).setNString(1, "first");
    verify(preparedStatementMock).setString(1, "reused");
    verify(preparedStatementMock, times(2)).getParameterMetaData();
    verify(other).setNString(1, "other");
    verify(other).setNString(1, "still open");
    verify(other).getParameterMetaData();
    verify(other, never()).close();
  }

  @Test
  void testDatabaseCloseFailureStillEvictsAndPreservesCause() throws Exception {
    oracleDatabaseMeta.setCachePreparedStatementParameterTypes(true);
    column(Types.NVARCHAR, "NVARCHAR2");
    final var db = database();
    final var valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    db.setValue(preparedStatementMock, valueMeta, "first", 1);
    final var closeFailure = new SQLException("close failed");
    doThrow(closeFailure).when(preparedStatementMock).close();

    final var failure =
        assertThrows(
            HopDatabaseException.class, () -> db.closePreparedStatement(preparedStatementMock));
    assertSame(closeFailure, failure.getCause());

    column(Types.VARCHAR, "VARCHAR2");
    db.setValue(preparedStatementMock, valueMeta, "reused", 1);
    verify(preparedStatementMock).setString(1, "reused");
    verify(preparedStatementMock, times(2)).getParameterMetaData();
  }

  @Test
  void testVarchar2UsesSetString() throws Exception {
    column(Types.VARCHAR, "VARCHAR2");
    String data = StringUtils.repeat("*", 10);
    write(new ValueMetaString(LOG_FIELD, 20, 0), data);

    verify(preparedStatementMock, times(1)).setString(1, data);
    verify(preparedStatementMock, never()).setNString(anyInt(), any());
    verify(preparedStatementMock, never()).setCharacterStream(anyInt(), any(), anyLong());
  }

  @Test
  void testNvarchar2UsesSetNString() throws Exception {
    column(Types.NVARCHAR, "NVARCHAR2");
    String data = StringUtils.repeat("*", 10);
    write(new ValueMetaString(LOG_FIELD, 20, 0), data);

    verify(preparedStatementMock, times(1)).setNString(1, data);
    verify(preparedStatementMock, never()).setString(anyInt(), any());
    verify(preparedStatementMock, never()).setCharacterStream(anyInt(), any(), anyLong());
  }

  @Test
  void testNcharUsesSetNString() throws Exception {
    column(Types.NCHAR, "NCHAR");
    String data = "ab";
    write(new ValueMetaString(LOG_FIELD, 2, 0), data);

    verify(preparedStatementMock, times(1)).setNString(1, data);
  }

  /** A driver that reports the national type only by name is still understood. */
  @Test
  void testNationalTypeNameOverridesAVarcharCode() throws Exception {
    column(Types.VARCHAR, "NVARCHAR2");
    String data = StringUtils.repeat("*", 10);
    write(new ValueMetaString(LOG_FIELD, 20, 0), data);

    verify(preparedStatementMock, times(1)).setNString(1, data);
  }

  @Test
  void testClobUsesCharacterStream() throws Exception {
    column(Types.CLOB, "CLOB");
    String data = StringUtils.repeat("*", 10);
    write(new ValueMetaString(LOG_FIELD, DatabaseMeta.CLOB_LENGTH, 0), data);

    verify(preparedStatementMock, times(1)).setCharacterStream(anyInt(), any(), anyLong());
    verify(preparedStatementMock, never()).setString(anyInt(), any());
  }

  @Test
  void testNclobUsesNCharacterStream() throws Exception {
    column(Types.NCLOB, "NCLOB");
    String data = StringUtils.repeat("*", 10);
    write(new ValueMetaString(LOG_FIELD, DatabaseMeta.CLOB_LENGTH, 0), data);

    verify(preparedStatementMock, times(1)).setNCharacterStream(anyInt(), any(), anyLong());
    verify(preparedStatementMock, never()).setString(anyInt(), any());
  }

  /** The same for a LOB, where the column size Oracle reports is 4000 whatever the value holds. */
  @Test
  void testLongClobIsWrittenWhole() throws Exception {
    column(Types.NCLOB, "NCLOB");
    String data = StringUtils.repeat("*", 7000);
    write(new ValueMetaString(LOG_FIELD, 4000, 0), data);

    ArgumentCaptor<Long> length = ArgumentCaptor.forClass(Long.class);
    verify(preparedStatementMock).setNCharacterStream(anyInt(), any(), length.capture());
    assertEquals(7000L, length.getValue());
  }

  /**
   * The value is written whole, however wide the column is: fitting it is Oracle's business, and it
   * says so with ORA-12899 rather than having Hop quietly drop the overflow.
   */
  @Test
  void testValuesAreWrittenWholeRatherThanCutToTheColumnWidth() throws Exception {
    column(Types.NVARCHAR, "NVARCHAR2");
    String data = StringUtils.repeat("*", 100);
    write(new ValueMetaString(LOG_FIELD, 20, 0), data);

    verify(preparedStatementMock, times(1)).setNString(1, data);
  }

  /** A null is still a null: the binding does what ValueMetaBase did, rather than streaming it. */
  @Test
  void testNullBindsAsNullVarchar() throws Exception {
    column(Types.NVARCHAR, "NVARCHAR2");
    write(new ValueMetaString(LOG_FIELD, 20, 0), null);

    verify(preparedStatementMock, times(1)).setNull(1, Types.VARCHAR);
    verify(preparedStatementMock, never()).getParameterMetaData();
    verify(preparedStatementMock, never()).setNString(anyInt(), any());
  }

  /**
   * A driver that cannot describe its parameters -- too old, or a statement its parser does not
   * take -- leaves the value written the way Hop always wrote it. A value out of a CLOB carries
   * CLOB_LENGTH wherever it is going; with no column type to say otherwise there is no reason to
   * believe the target is a LOB, and streaming into a VARCHAR2 is what raises ORA-01461 on a mixed
   * batch.
   */
  @Test
  void testUnknownColumnTypeFallsBackToSetString() throws Exception {
    when(preparedStatementMock.getParameterMetaData())
        .thenThrow(new SQLException("Unsupported feature"));
    String data = StringUtils.repeat("*", 10);
    write(new ValueMetaString(LOG_FIELD, DatabaseMeta.CLOB_LENGTH, 0), data);

    verify(preparedStatementMock, times(1)).setString(1, data);
    verify(preparedStatementMock, never()).setCharacterStream(anyInt(), any(), anyLong());
    verify(preparedStatementMock, never()).setNCharacterStream(anyInt(), any(), anyLong());
  }

  /** A parameter the driver has no type for is bound as before; the others are unaffected. */
  @Test
  void testAParameterWithoutATypeFallsBackToSetString() throws Exception {
    when(parameterMetaData.getParameterType(1)).thenThrow(new SQLException("no type"));
    String data = StringUtils.repeat("*", 10);
    write(new ValueMetaString(LOG_FIELD, 20, 0), data);

    verify(preparedStatementMock, times(1)).setString(1, data);
  }

  /** The statement is described once, however many rows go through it. */
  @Test
  void testColumnTypesAreAskedOncePerStatement() throws Exception {
    oracleDatabaseMeta.setCachePreparedStatementParameterTypes(true);
    column(Types.NVARCHAR, "NVARCHAR2");
    IValueMeta valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    write(valueMeta, "one");
    write(valueMeta, "two");
    write(valueMeta, "three");

    verify(preparedStatementMock, times(1)).getParameterMetaData();
    verify(parameterMetaData, times(1)).getParameterType(1);
    verify(preparedStatementMock, times(3)).setNString(anyInt(), any());
  }

  @Test
  void testEqualStatementWrappersKeepTheirOwnBindings() throws Exception {
    oracleDatabaseMeta.setCachePreparedStatementParameterTypes(true);
    column(Types.NVARCHAR, "NVARCHAR2");
    final var otherDelegate = mock(PreparedStatement.class);
    final var otherMetadata = mock(ParameterMetaData.class);
    when(otherDelegate.getParameterMetaData()).thenReturn(otherMetadata);
    when(otherMetadata.getParameterCount()).thenReturn(1);
    when(otherMetadata.getParameterType(1)).thenReturn(Types.CLOB);

    final var first = equalStatementWrapper(preparedStatementMock);
    final var second = equalStatementWrapper(otherDelegate);
    assertEquals(first, second, "These wrappers compare equal despite different target types");
    final var valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    write(first, valueMeta, "one");
    write(second, valueMeta, "two");
    write(first, valueMeta, "three");
    write(second, valueMeta, "four");

    verify(preparedStatementMock).getParameterMetaData();
    verify(otherDelegate).getParameterMetaData();
    verify(preparedStatementMock).setNString(1, "one");
    verify(preparedStatementMock).setNString(1, "three");
    verify(otherDelegate, times(2)).setCharacterStream(anyInt(), any(), anyLong());
  }

  private static PreparedStatement equalStatementWrapper(final PreparedStatement delegate) {
    return (PreparedStatement)
        Proxy.newProxyInstance(
            OraclePreparedStatementBindingTest.class.getClassLoader(),
            new Class<?>[] {PreparedStatement.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "equals" -> proxy.getClass().isInstance(args[0]);
                  case "hashCode" -> 1;
                  case "toString" -> "INSERT INTO target VALUES (?)";
                  default -> method.invoke(delegate, args);
                });
  }

  @Test
  @Timeout(value = 5, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void testAlreadyInterruptedColdBindCanBeRetried() throws Exception {
    column(Types.NVARCHAR, "NVARCHAR2");
    final var valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);

    Thread.currentThread().interrupt();
    try {
      assertThrows(SQLException.class, () -> write(valueMeta, "national"));
      assertTrue(Thread.currentThread().isInterrupted(), "The interrupt flag must be preserved");
    } finally {
      Thread.interrupted();
    }
    verifyNoInteractions(preparedStatementMock, parameterMetaData);

    write(valueMeta, "national");
    verify(preparedStatementMock).getParameterMetaData();
    verify(preparedStatementMock).setNString(1, "national");
    verifyNoMoreInteractions(preparedStatementMock);
  }

  @Test
  void testInterruptedDescribeDoesNotBlockAnotherStatementOrLoseItsType() throws Exception {
    oracleDatabaseMeta.setCachePreparedStatementParameterTypes(true);
    final var describePending = new CountDownLatch(1);
    final var releaseDescribe = new CountDownLatch(1);
    when(parameterMetaData.getParameterType(1)).thenReturn(Types.VARCHAR);
    when(parameterMetaData.getParameterTypeName(1))
        .thenAnswer(
            invocation -> {
              describePending.countDown();
              assertTrue(releaseDescribe.await(20, TimeUnit.SECONDS), "Describe was not released");
              return "NVARCHAR2";
            });
    final var other = mock(PreparedStatement.class);
    when(other.getParameterMetaData()).thenThrow(new SQLException("Unsupported feature"));
    final var valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    final var initiatingThread = new AtomicReference<Thread>();
    final var workers = Executors.newFixedThreadPool(2);
    try {
      final var interruptedWrite =
          workers.submit(
              () -> {
                initiatingThread.set(Thread.currentThread());
                write(valueMeta, "national");
                return Thread.currentThread().isInterrupted();
              });
      assertTrue(
          describePending.await(5, TimeUnit.SECONDS), "Describe did not reach the type name");
      final var initiator = initiatingThread.get();
      initiator.interrupt();
      workers
          .submit(
              () -> {
                write(other, valueMeta, "ordinary");
                return null;
              })
          .get(5, TimeUnit.SECONDS);
      verify(other).setString(1, "ordinary");

      // Wait until the initiator has handled the interrupt and is waiting again, not just until
      // interrupt() returns. Keep the metadata answer gated throughout this check.
      final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (!interruptedWrite.isDone()
          && (initiator.isInterrupted() || initiator.getState() != Thread.State.WAITING)
          && System.nanoTime() - deadline < 0) {
        Thread.yield();
      }
      assertFalse(interruptedWrite.isDone(), "Bind finished before describe was released");
      assertFalse(initiator.isInterrupted(), "Bind did not handle the interrupt while waiting");
      assertEquals(Thread.State.WAITING, initiator.getState(), "Bind did not wait for describe");
      verify(preparedStatementMock).getParameterMetaData();
      verifyNoMoreInteractions(preparedStatementMock);

      releaseDescribe.countDown();
      assertTrue(interruptedWrite.get(5, TimeUnit.SECONDS), "Bind did not restore the interrupt");

      verify(preparedStatementMock).setNString(1, "national");
      verifyNoMoreInteractions(preparedStatementMock);
    } finally {
      releaseDescribe.countDown();
      workers.shutdownNow();
      assertTrue(
          Uninterruptibles.awaitTerminationUninterruptibly(workers, 5, TimeUnit.SECONDS),
          "Binding workers did not terminate");
    }
  }

  /** So is a failed description: an old driver is not asked again for every row. */
  @Test
  void testAFailedDescriptionIsNotRetriedPerRow() throws Exception {
    oracleDatabaseMeta.setCachePreparedStatementParameterTypes(true);
    when(preparedStatementMock.getParameterMetaData())
        .thenThrow(new SQLException("Unsupported feature"));
    IValueMeta valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    write(valueMeta, "one");
    write(valueMeta, "two");

    verify(preparedStatementMock, times(1)).getParameterMetaData();
    verify(preparedStatementMock, times(2)).setString(anyInt(), any());
  }

  /**
   * The Oracle driver describes parameters by parsing the SQL recursively, and a wide enough
   * statement overflows even a large stack. That is an Error, not an exception, but it must still
   * leave the value written the way Hop always wrote it rather than kill the transform -- and not
   * be retried for every row.
   */
  @Test
  void testAStackOverflowWhileDescribingFallsBackToSetString() throws Exception {
    oracleDatabaseMeta.setCachePreparedStatementParameterTypes(true);
    when(preparedStatementMock.getParameterMetaData()).thenThrow(new StackOverflowError());
    IValueMeta valueMeta = new ValueMetaString(LOG_FIELD, 20, 0);
    write(valueMeta, "one");
    write(valueMeta, "two");

    verify(preparedStatementMock, times(1)).getParameterMetaData();
    verify(preparedStatementMock, times(1)).setString(1, "one");
    verify(preparedStatementMock, times(1)).setString(1, "two");
  }

  /**
   * The driver's parse of a 1000-column INSERT is deeper than the stack of a transform thread on
   * Linux (1 MB by default). The description is asked on a thread of its own with a large stack, so
   * a transform thread with a small stack still gets the column types.
   */
  @Test
  void testDescribingNeedsNoStackFromTheTransformThread() throws Exception {
    List<String> describedOn = new ArrayList<>();
    when(parameterMetaData.getParameterType(1))
        .thenAnswer(
            invocation -> {
              describedOn.add(Thread.currentThread().getName());
              // As deep as the driver's parser goes on a very wide statement.
              return recurse(DEEP_PARSE) > 0 ? Types.NVARCHAR : Types.VARCHAR;
            });
    when(parameterMetaData.getParameterTypeName(1)).thenReturn("NVARCHAR2");

    Throwable[] failure = {null};
    Thread transform =
        new Thread(
            null,
            () -> {
              try {
                write(new ValueMetaString(LOG_FIELD, 20, 0), "data");
              } catch (Throwable t) {
                failure[0] = t;
              }
            },
            "Table output.0",
            SMALL_TRANSFORM_STACK);
    transform.start();
    transform.join();

    assertNull(failure[0], "Describing the statement must not overflow the transform thread");
    verify(preparedStatementMock, times(1)).setNString(1, "data");
    assertEquals(
        List.of(OraclePreparedStatementBinding.DESCRIBE_THREAD_NAME),
        describedOn,
        "The parameters are described on the large-stack thread");
  }

  private static int recurse(int depth) {
    return depth == 0 ? 1 : 1 + recurse(depth - 1);
  }

  /**
   * Reading was never broken, so the binding declines it and the caller falls back to the value
   * type's own handling.
   */
  @Test
  void testReadingIsLeftToTheValueType() {
    IValueBinding binding =
        DatabaseTypeMapper.getBinding(oracleDatabaseMeta, new ValueMetaString(LOG_FIELD, 20, 0));
    assertNotNull(binding);
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            binding.read(
                oracleDatabaseMeta,
                new ValueMetaString(LOG_FIELD, 20, 0),
                mock(ResultSet.class),
                1));
  }
}
