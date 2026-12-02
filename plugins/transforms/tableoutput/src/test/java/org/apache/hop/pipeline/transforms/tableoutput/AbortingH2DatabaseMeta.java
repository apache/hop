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

package org.apache.hop.pipeline.transforms.tableoutput;

import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.junit.batch.AbortingJdbcDriver;

/**
 * H2 that behaves like PostgreSQL where a failed statement is concerned: its connections go through
 * {@link AbortingJdbcDriver}, so a failed statement aborts the transaction, the dialect asks for a
 * savepoint per row with an error hop, and it declares PostgreSQL's validated batch failure
 * contract, {@link BatchFailureContract#LOSES_WHOLE_BATCH}.
 */
@DatabaseMetaPlugin(type = "H2_ABORTING", typeDescription = "H2 that aborts like PostgreSQL")
public class AbortingH2DatabaseMeta extends H2DatabaseMeta {

  @Override
  public String getDriverClass() {
    return AbortingJdbcDriver.class.getName();
  }

  @Override
  public String getURL(String hostname, String port, String databaseName) {
    return AbortingJdbcDriver.PREFIX
        + super.getURL(hostname, port, databaseName).substring("jdbc:".length());
  }

  @Override
  public boolean isUseSafePoints() {
    return true;
  }

  @Override
  public BatchFailureContract getBatchFailureContract() {
    return BatchFailureContract.LOSES_WHOLE_BATCH;
  }
}
