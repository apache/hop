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

package org.apache.hop.databases.cassandra.datastax;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlSession;
import java.util.List;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMetaBuilder;
import org.apache.hop.databases.cassandra.spi.ITableMetaData;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DriverCqlRowHandlerTest {

  /** Without a time to live, Cassandra Output sets none, or -1 when its unit is None. */
  @ParameterizedTest
  @CsvSource({"86400,' USING TTL 86400'", "0,''", "-1,''"})
  void rowsAreInsertedWithTheirTimeToLive(int ttl, String expected) throws Exception {
    CqlSession session = mock(CqlSession.class);
    ITableMetaData table = mock(ITableMetaData.class);
    when(table.getTableName()).thenReturn("orders");
    IRowMeta fields = new RowMetaBuilder().addInteger("id").addString("customer").build();
    DriverCqlRowHandler handler =
        new DriverCqlRowHandler(mock(DriverKeyspace.class), session, true);
    handler.setTtlSec(ttl);

    handler.batchInsert(fields, List.of(), table, null, true);

    verify(session).prepare("INSERT INTO orders (id,customer) VALUES (?,?)" + expected);
  }
}
