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
 *
 */
package org.apache.hop.pipeline.transforms.cassandraoutput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.databases.cassandra.datastax.DriverCqlRowHandler;
import org.apache.hop.databases.cassandra.metadata.CassandraConnection;
import org.apache.hop.databases.cassandra.util.CassandraUtils;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CassandraOutputTest {

  CassandraOutput co;
  CassandraOutputMeta meta;

  @BeforeEach
  void setUp() {
    co = mock(CassandraOutput.class);
    meta = mock(CassandraOutputMeta.class);
    co.options = mock(Map.class);
    when(co.getMeta()).thenReturn(meta);
  }

  @Test
  void validateInvalidTtlFieldTest() {
    DriverCqlRowHandler handler = mock(DriverCqlRowHandler.class);
    CassandraOutput co = mock(CassandraOutput.class);

    // Set up mocks before calling real method
    lenient().when(co.isDebug()).thenReturn(true);
    doCallRealMethod().when(co).validateTtlField(any(), any());
    doCallRealMethod().when(handler).setTtlSec(anyInt());

    String ttl = "a";

    co.validateTtlField(handler, ttl);

    verify(handler, times(0)).setTtlSec(anyInt());
    verify(co, times(1)).logDebug(any());
  }

  @Test
  void validateEmptyTtlFieldTest() {
    DriverCqlRowHandler handler = mock(DriverCqlRowHandler.class);
    CassandraOutput co = mock(CassandraOutput.class);

    doCallRealMethod().when(co).validateTtlField(any(), any());
    doCallRealMethod().when(handler).setTtlSec(anyInt());

    String ttl = "";

    co.validateTtlField(handler, ttl);

    verify(handler, times(0)).setTtlSec(anyInt());
    verify(co, times(0)).logDebug(any());
  }

  @Test
  void validateCorrectTtlFieldTest() {
    DriverCqlRowHandler handler = mock(DriverCqlRowHandler.class);

    doCallRealMethod().when(co).validateTtlField(any(), any());
    doCallRealMethod().when(handler).setTtlSec(anyInt());

    String ttl = "120";

    co.validateTtlField(handler, ttl);

    verify(handler, times(1)).setTtlSec(anyInt());
    verify(co, times(0)).logDebug(any());
  }

  @Test
  void validateSetTTLIfSpecifiedTestWithOptionNone() {
    String ttlResolveValue = "1"; // none option, this value is ignored default will be -1
    CassandraOutputMeta.TtlUnits ttlOption = CassandraOutputMeta.TtlUnits.NONE;
    int expectedValue = -1;

    when(co.getMeta().getTtl()).thenReturn("${ttl}");
    when(co.resolve(anyString())).thenReturn(ttlResolveValue);
    when(co.getMeta().getTtlUnit()).thenReturn(ttlOption);
    lenient().when(co.options.put(anyString(), anyString())).thenReturn("dummy");

    doCallRealMethod().when(co).setTTLIfSpecified();
    co.setTTLIfSpecified();

    verify(co.options, times(1)).put(CassandraUtils.BatchOptions.TTL, "" + expectedValue);
  }

  @Test
  void validateSetTTLIfSpecifiedTestWithOptionSeconds() {
    String ttlResolveValue = "1"; // 1 second
    CassandraOutputMeta.TtlUnits ttlOption = CassandraOutputMeta.TtlUnits.SECONDS;

    int expectedValue = 1;

    when(co.getMeta().getTtl()).thenReturn("${ttl}");
    when(co.resolve(anyString())).thenReturn(ttlResolveValue);
    when(co.getMeta().getTtlUnit()).thenReturn(ttlOption);
    lenient().when(co.options.put(anyString(), anyString())).thenReturn("dummy");

    doCallRealMethod().when(co).setTTLIfSpecified();
    co.setTTLIfSpecified();

    verify(co.options, times(1)).put(CassandraUtils.BatchOptions.TTL, "" + expectedValue);
  }

  @Test
  void validateSetTTLIfSpecifiedTestWithOptionMinutes() {
    String ttlResolveValue = "1"; // 1 minute
    CassandraOutputMeta.TtlUnits ttlOption = CassandraOutputMeta.TtlUnits.MINUTES;

    int expectedValue = 60;

    when(co.getMeta().getTtl()).thenReturn("${ttl}");
    when(co.resolve(anyString())).thenReturn(ttlResolveValue);
    when(co.getMeta().getTtlUnit()).thenReturn(ttlOption);
    lenient().when(co.options.put(anyString(), anyString())).thenReturn("dummy");

    doCallRealMethod().when(co).setTTLIfSpecified();
    co.setTTLIfSpecified();

    verify(co.options, times(1)).put(CassandraUtils.BatchOptions.TTL, "" + expectedValue);
  }

  @Test
  void validateSetTTLIfSpecifiedTestWithOptionHours() {
    String ttlResolveValue = "1"; // 1 hour
    CassandraOutputMeta.TtlUnits ttlOption = CassandraOutputMeta.TtlUnits.HOURS;

    int expectedValue = 3600;

    when(co.getMeta().getTtl()).thenReturn("${ttl}");
    when(co.resolve(anyString())).thenReturn(ttlResolveValue);
    when(co.getMeta().getTtlUnit()).thenReturn(ttlOption);
    lenient().when(co.options.put(anyString(), anyString())).thenReturn("dummy");

    doCallRealMethod().when(co).setTTLIfSpecified();
    co.setTTLIfSpecified();

    verify(co.options, times(1)).put(CassandraUtils.BatchOptions.TTL, "" + expectedValue);
  }

  @Test
  void validateSetTTLIfSpecifiedTestWithOptionDays() {
    String ttlResolveValue = "1"; // 1 day
    CassandraOutputMeta.TtlUnits ttlOption = CassandraOutputMeta.TtlUnits.DAYS;

    int expectedValue = 86400;

    when(co.getMeta().getTtl()).thenReturn("${ttl}");
    when(co.resolve(anyString())).thenReturn(ttlResolveValue);
    when(co.getMeta().getTtlUnit()).thenReturn(ttlOption);
    lenient().when(co.options.put(anyString(), anyString())).thenReturn("dummy");

    doCallRealMethod().when(co).setTTLIfSpecified();
    co.setTTLIfSpecified();

    verify(co.options, times(1)).put(CassandraUtils.BatchOptions.TTL, "" + expectedValue);
  }

  /** A completed batch, such as the end of a Beam bundle, writes the rows of the current batch. */
  @Test
  void aCompletedBatchWritesTheWaitingRows() throws Exception {
    doCallRealMethod().when(co).batchComplete();
    co.batch = new ArrayList<>(List.<Object[]>of(new Object[] {"a"}));
    co.rowsSeen = 1;

    co.batchComplete();

    verify(co, times(1)).doBatch();
  }

  @Test
  void aCompletedBatchWithoutRowsWritesNothing() throws Exception {
    doCallRealMethod().when(co).batchComplete();
    co.batch = new ArrayList<>();
    co.rowsSeen = 0;

    co.batchComplete();

    verify(co, never()).doBatch();
  }

  @Test
  void aCompletedBatchBeforeTheFirstRowWritesNothing() throws Exception {
    doCallRealMethod().when(co).batchComplete();

    co.batchComplete();

    verify(co, never()).doBatch();
  }

  /**
   * A setup error, such as a timeout creating the table, stops the transform with that error.
   * Before #10164 it was only logged, and the first row failed with a NullPointerException.
   */
  @Test
  void aSetupErrorStopsTheTransform() throws Exception {
    doCallRealMethod().when(co).initialize();
    doCallRealMethod().when(co).setMetadataProvider(any());
    when(co.resolve(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    when(meta.getConnectionName()).thenReturn("local");
    when(meta.getTableName()).thenReturn("customers");
    when(meta.getKeyField()).thenReturn("id");
    IRowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaInteger("id"));
    inputRowMeta.addValueMeta(new ValueMetaString("name"));
    when(co.getInputRowMeta()).thenReturn(inputRowMeta);

    CassandraConnection cassandraConnection = mock(CassandraConnection.class);
    when(cassandraConnection.getKeyspace()).thenReturn("hop");
    when(cassandraConnection.createConnection(any(), anyBoolean()))
        .thenThrow(new IllegalStateException("Query timed out after PT2S"));
    IHopMetadataSerializer<CassandraConnection> serializer = mock(IHopMetadataSerializer.class);
    when(serializer.load("local")).thenReturn(cassandraConnection);
    IHopMetadataProvider metadataProvider = mock(IHopMetadataProvider.class);
    when(metadataProvider.getSerializer(CassandraConnection.class)).thenReturn(serializer);
    co.setMetadataProvider(metadataProvider);

    HopException e = assertThrows(HopException.class, () -> co.initialize());

    assertEquals("Query timed out after PT2S", e.getCause().getMessage());
  }

  @Test
  void aStoppedTransformWritesNothingWhenABatchCompletes() throws Exception {
    doCallRealMethod().when(co).batchComplete();
    when(co.isStopped()).thenReturn(true);
    co.batch = new ArrayList<>(List.<Object[]>of(new Object[] {"a"}));
    co.rowsSeen = 1;

    co.batchComplete();

    verify(co, never()).doBatch();
  }
}
