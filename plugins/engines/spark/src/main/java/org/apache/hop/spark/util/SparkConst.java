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

  /**
   * Y when the transform of a mini-pipeline runs on every partition, so other copies of it run at
   * the same time; N when it runs once, on one partition (a source, a transform that needs one
   * ordered stream) or on the driver. Set on the variables of the mini-pipeline, so the pipelines
   * its transforms start see it too.
   */
  public static final String VAR_PARALLEL_COPY = "Internal.Spark.ParallelCopy";

  public static final String MEMORY_GROUP_BY_PLUGIN_ID = "MemoryGroupBy";
  public static final String MERGE_JOIN_PLUGIN_ID = "MergeJoin";
  public static final String UNIQUE_ROWS_PLUGIN_ID = "Unique";
  public static final String UNIQUE_ROWS_BY_HASH_SET_PLUGIN_ID = "UniqueRowsByHashSet";
  public static final String SORT_ROWS_PLUGIN_ID = "SortRows";
  public static final String TABLE_INPUT_PLUGIN_ID = "TableInput";
  public static final String GROUP_BY_PLUGIN_ID = "GroupBy";
  public static final String JOIN_ROWS_PLUGIN_ID = "JoinRows";
  public static final String SORTED_MERGE_PLUGIN_ID = "SortedMerge";
  public static final String MASK_FIELDS_PLUGIN_ID = "MaskFields";
  public static final String SALESFORCE_BULK_LOAD_PLUGIN_ID = "SalesforceBulkLoad";
  public static final String SALESFORCE_BULK_INPUT_PLUGIN_ID = "SalesforceBulkInput";
  public static final String DUMMY_PLUGIN_ID = "Dummy";
  public static final String CONSTANT_PLUGIN_ID = "Constant";
  public static final String SET_VALUE_CONSTANT_PLUGIN_ID = "SetValueConstant";
  public static final String GET_VARIABLE_PLUGIN_ID = "GetVariable";
  public static final String IF_NULL_PLUGIN_ID = "IfNull";
  public static final String NULL_IF_PLUGIN_ID = "NullIf";
  public static final String STRING_CUT_PLUGIN_ID = "StringCut";
  public static final String COALESCE_PLUGIN_ID = "Coalesce";
  public static final String SET_VALUE_FIELD_PLUGIN_ID = "SetValueField";
  public static final String NUMBER_RANGE_PLUGIN_ID = "NumberRange";
  public static final String VALUE_MAPPER_PLUGIN_ID = "ValueMapper";
  public static final String FILTER_ROWS_PLUGIN_ID = "FilterRows";
  public static final String SELECT_VALUES_PLUGIN_ID = "SelectValues";
  public static final String SCHEMA_MAPPING_PLUGIN_ID = "SchemaMapping";
  public static final String NORMALISER_PLUGIN_ID = "Normaliser";
  public static final String PARQUET_INPUT_PLUGIN_ID = "ParquetFileInput";
  public static final String REPLACE_STRING_PLUGIN_ID = "ReplaceString";
  public static final String STRING_OPERATIONS_PLUGIN_ID = "StringOperations";
  public static final String SWITCH_CASE_PLUGIN_ID = "SwitchCase";
  public static final String STREAM_LOOKUP_PLUGIN_ID = "StreamLookup";
  public static final String ROW_GENERATOR_PLUGIN_ID = "RowGenerator";
  public static final String CLONE_ROW_PLUGIN_ID = "CloneRow";
  public static final String SPLIT_FIELD_TO_ROWS_PLUGIN_ID = "SplitFieldToRows3";
  public static final String APPEND_PLUGIN_ID = "Append";
  public static final String STREAM_SCHEMA_MERGE_PLUGIN_ID = "StreamSchema";
  public static final String CONCAT_FIELDS_PLUGIN_ID = "ConcatFields";
  public static final String FIELD_SPLITTER_PLUGIN_ID = "FieldSplitter";
  public static final String CHECKSUM_PLUGIN_ID = "CheckSum";
  public static final String REGEX_EVAL_PLUGIN_ID = "RegexEval";
  public static final String CALCULATOR_PLUGIN_ID = "Calculator";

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
