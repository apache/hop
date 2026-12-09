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

package org.apache.hop.pipeline.transforms.dbproc;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.notNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.ResultSet;
import java.sql.SQLException;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** The rows of the result set of a procedure, and what is reported when reading them fails. */
class DBProcResultRowsTest {

  private TransformMockHelper<DBProcMeta, DBProcData> helper;
  private Database db;
  private DBProc transform;

  @BeforeEach
  void setUp() {
    helper = new TransformMockHelper<>("Call DB procedure", DBProcMeta.class, DBProcData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    DBProcMeta meta = new DBProcMeta();
    meta.setProcedure("list_customers");
    meta.setResultType(DBProcMeta.RESULT_TYPE_ROW);
    DBProcData data = new DBProcData();
    db = mock(Database.class);
    data.db = db;
    transform =
        new DBProc(helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  @Test
  void aResultSetThatCannotBeReadReportsThatAndNotTheFailedClose() throws Exception {
    ResultSet resultSet = mock(ResultSet.class);
    when(resultSet.getMetaData()).thenThrow(new SQLException("cannot read the result"));
    doThrow(new SQLException("cannot close the result")).when(resultSet).close();
    when(db.takeProcedureResultSet()).thenReturn(resultSet);

    assertFalse(transform.processRow());

    ArgumentCaptor<String> logged = ArgumentCaptor.forClass(String.class);
    verify(helper.iLogChannel).logError(logged.capture());
    assertTrue(logged.getValue().contains("cannot read the result"), logged.getValue());
    // Closed along with the failure, which a problem closing it is added to
    verify(db).closeProcedureResults(eq(resultSet), notNull());
  }
}
