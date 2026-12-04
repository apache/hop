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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import java.util.List;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.ITransformData;
import org.duckdb.DuckDBAppender;

public class DuckDbBulkLoaderData extends BaseTransformData implements ITransformData {
  DatabaseMeta databaseMeta;
  Database db;

  /** The schema and table as they are in the database, which may differ in case from the input. */
  String schemaName;

  String tableName;

  /** One writer per column of the table, in the table's column order. */
  List<DuckDbColumnWriter> writers;

  DuckDBAppender appender;

  /** Set once the rows are committed: anything else at dispose time is rolled back. */
  boolean committed;
}
