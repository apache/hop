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

package org.apache.hop.datacatalog;

import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;

/**
 * A transform that declares the fields, with their types, of the one table it reads or writes, such
 * as with a schema definition. They replace what its lineage declaration says about that table, so
 * the check against a data catalog compares them. Experimental.
 */
public interface IDeclaresDatasetFields {

  /**
   * Fields a transform declares for the one table it reads or writes.
   *
   * @param read true for the table it reads, false for the table it writes
   * @param fields the fields with their types, the whole layout of the table
   */
  record DeclaredFields(boolean read, IRowMeta fields) {}

  /**
   * The fields this transform declares, or null when it declares none or they can't be resolved (a
   * schema definition that doesn't exist). They are only used when its lineage declaration names
   * exactly one table it reads (or writes): the fields of a join or of a table named in a field are
   * not compared. Nothing runs and no database is asked for anything.
   */
  DeclaredFields declaredFields(PipelineMeta pipelineMeta, IVariables variables);
}
