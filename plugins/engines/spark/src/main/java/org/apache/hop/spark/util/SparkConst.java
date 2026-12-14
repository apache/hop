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

package org.apache.hop.spark.util;

import org.apache.hop.lakehouse.LakehouseConst;

public final class SparkConst {

  /**
   * System property that {@code MainSpark} sets while it runs a pipeline: the engine then runs the
   * pipeline on the Spark session of the submitted driver, and never submits it again, whatever the
   * cluster type of the run configuration.
   */
  public static final String MAIN_SPARK_DRIVER_PROPERTY = "hop.spark.mainSparkDriver";

  public static final String PLUGIN_ID = LakehouseConst.SPARK_ENGINE_ID;
  public static final String PLUGIN_NAME = "Native Spark pipeline engine";

  public static final String INJECTOR_TRANSFORM_NAME = "_INJECTOR_";

  /**
   * Variable set on Spark mapPartitions mini-pipelines so nested Workflow/Pipeline Executor
   * children register with the same parent id as the transform's execution-info node ({@code
   * parentPipelineLogId|transformName|copyNr}). Must match the string used in engine code that
   * rebinds nested parent ids (LocalWorkflowEngine / LocalPipelineEngine).
   */
  public static final String VAR_TRANSFORM_OWNER_ID = "Internal.Spark.TransformOwnerId";

  /**
   * The Spark partition a mini-pipeline runs: set on its variables so its transforms get it as
   * their copy number before they initialize.
   */
  public static final String VAR_PARTITION_NR = "Internal.Spark.PartitionNr";

  public static final String MEMORY_GROUP_BY_PLUGIN_ID = "MemoryGroupBy";
  public static final String MERGE_JOIN_PLUGIN_ID = "MergeJoin";
  public static final String UNIQUE_ROWS_PLUGIN_ID = "Unique";
  public static final String UNIQUE_ROWS_BY_HASH_SET_PLUGIN_ID = "UniqueRowsByHashSet";
  public static final String SORT_ROWS_PLUGIN_ID = "SortRows";
  public static final String TABLE_INPUT_PLUGIN_ID = "TableInput";
  public static final String GROUP_BY_PLUGIN_ID = "GroupBy";
  public static final String JOIN_ROWS_PLUGIN_ID = "JoinRows";
  public static final String MASK_FIELDS_PLUGIN_ID = "MaskFields";
  public static final String DUMMY_PLUGIN_ID = "Dummy";
  public static final String FILTER_ROWS_PLUGIN_ID = "FilterRows";
  public static final String SWITCH_CASE_PLUGIN_ID = "SwitchCase";

  /** Add sequence: one counter over all partitions instead of one per partition. */
  public static final String ADD_SEQUENCE_PLUGIN_ID = "Sequence";

  /** Sample rows: the line numbers count all rows, not the rows of a partition. */
  public static final String SAMPLE_ROWS_PLUGIN_ID = "SampleRows";

  /** Identify last row in a stream: the last row of all rows. */
  public static final String DETECT_LAST_ROW_PLUGIN_ID = "DetectLastRow";

  public static final String BLOCK_UNTIL_TRANSFORMS_FINISH_PLUGIN_ID = "BlockUntilTransformsFinish";

  public static final String SPARK_FILE_INPUT_PLUGIN_ID = "SparkFileInput";
  public static final String SPARK_FILE_OUTPUT_PLUGIN_ID = "SparkFileOutput";

  /** Open table format (Delta / Iceberg) path and catalog I/O — native Spark only. */
  public static final String SPARK_LAKE_TABLE_INPUT_PLUGIN_ID =
      LakehouseConst.LAKE_TABLE_INPUT_PLUGIN_ID;

  public static final String SPARK_LAKE_TABLE_OUTPUT_PLUGIN_ID =
      LakehouseConst.LAKE_TABLE_OUTPUT_PLUGIN_ID;

  public static final String SPARK_LAKE_TABLE_MERGE_PLUGIN_ID =
      LakehouseConst.LAKE_TABLE_MERGE_PLUGIN_ID;

  public static final String SPARK_LAKE_TABLE_MAINTENANCE_PLUGIN_ID =
      LakehouseConst.LAKE_TABLE_MAINTENANCE_PLUGIN_ID;

  /** Spark SQL over the Datasets of the incoming transforms — native Spark only. */
  public static final String SPARK_SQL_PLUGIN_ID = "SparkSql";

  private SparkConst() {}
}
