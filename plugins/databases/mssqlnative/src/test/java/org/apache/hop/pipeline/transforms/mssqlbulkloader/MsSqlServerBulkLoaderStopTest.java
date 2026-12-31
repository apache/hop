/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.transforms.mssqlbulkloader;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.hop.core.database.Database;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What happens to the rows in the table when no row arrives. */
class MsSqlServerBulkLoaderStopTest {

  private TransformMockHelper<MsSqlServerBulkLoaderMeta, MsSqlServerBulkLoaderData> helper;
  private MsSqlServerBulkLoaderData data;
  private MsSqlServerBulkLoader transform;

  @BeforeEach
  void setUp() throws HopException {
    helper =
        new TransformMockHelper<>(
            "SQL Server bulk loader",
            MsSqlServerBulkLoaderMeta.class,
            MsSqlServerBulkLoaderData.class);
    when(helper.logChannelFactory.create(any(), any())).thenReturn(helper.iLogChannel);
    when(helper.logChannelFactory.create(any())).thenReturn(helper.iLogChannel);
    MsSqlServerBulkLoaderMeta meta = new MsSqlServerBulkLoaderMeta();
    meta.setSchemaName("dbo");
    meta.setTableName("orders");
    meta.setTruncateTable(true);
    data = new MsSqlServerBulkLoaderData();
    data.db = mock(Database.class);
    transform =
        spy(
            new MsSqlServerBulkLoader(
                helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline));
    doReturn(null).when(transform).getRow();
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  @Test
  void anEmptyInputEmptiesTheTable() throws Exception {
    assertFalse(transform.processRow());

    verify(data.db).truncateTable("dbo", "orders");
  }

  @Test
  void aStopBeforeTheFirstRowKeepsTheTable() throws Exception {
    doReturn(true).when(transform).isStopped();

    assertFalse(transform.processRow());

    verify(data.db, never()).truncateTable(any(), any());
  }
}
