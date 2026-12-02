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

package org.apache.hop.spark.pipeline;

import java.util.Set;

/**
 * Transforms without a native Spark handler that give the same rows on the native Spark engine as
 * on the Hop engine, as partition-local Hop mini-pipelines. {@link
 * org.apache.hop.spark.engines.SparkPipelineEngine#supports} answers "supported" for them, and
 * their documentation page says "Native Spark=yes". A transform that is neither here, nor refused
 * ({@link HopPipelineMetaToSparkConverter#HARD_BANNED_PLUGIN_IDS}), nor handled natively ({@link
 * HopPipelineMetaToSparkConverter#EXPLICIT_HANDLER_PLUGIN_IDS}) may work, but no test shows it.
 *
 * <p>Transforms that need the rows of the whole stream in their order (Analytic query, Repeat
 * fields, Blocking transform, XML join ...) are listed: the engine runs them on one ordered stream
 * of all rows, see {@code SparkGenericTransformHandler#needsOneOrderedStream}.
 */
public final class SparkVerifiedTransforms {

  /** Plugin ids of the verified transforms. */
  public static final Set<String> PLUGIN_IDS =
      Set.of(
          "Abort",
          "AccessOutput",
          "AddXML",
          "AdvancedXMLOutput",
          "AnalyticQuery",
          "AvroDecode",
          "AvroEncode",
          "AvroFileInput",
          "AvroOutput",
          "BinaryFileOutput",
          "BlockingTransform",
          "CSVInput",
          "ChangeFileEncoding",
          "ClosureGenerator",
          "ColumnExists",
          "CombinationLookup",
          "CreditCardValidator",
          "CubeInput",
          "CubeOutput",
          "DBJoin",
          "DBLookup",
          "DDL",
          "DataGrid",
          "DataSetInput",
          "DataSetOutput",
          "DataStreamInput",
          "DataStreamOutput",
          "DatabaseValueValidation",
          "DbImpactInput",
          "Delay",
          "Delete",
          "Denormaliser",
          "DetectEmptyStream",
          "DetectLanguage",
          "DimensionLookup",
          "DynamicSqlRow",
          "EnhancedJsonOutput",
          "ExcelInput",
          "ExecProcess",
          "ExecSql",
          "ExecSqlRow",
          "ExecuteTests",
          "Fake",
          "FieldsChangeSequence",
          "FileExists",
          "FileLocked",
          "FileMetadataPlugin",
          "Flattener",
          "Formula",
          "FuzzyMatch",
          "GetFileNames",
          "GetFilesRowsCount",
          "GetGraphSchema",
          "GetSubFolders",
          "GitInput",
          "Html2Text",
          "Http",
          "HttpPost",
          "InsertUpdate",
          "Janino",
          "JavaFilter",
          "JdbcMetadata",
          "JsonInput",
          "JsonNormalizeInput",
          "JsonOutput",
          "LoadFileInput",
          "MailInput",
          "MappingInput",
          "MappingOutput",
          "MergeRows",
          "MetadataInput",
          "MonetDBBulkLoader",
          "MongoDbDelete",
          "MongoDbInput",
          "MongoDbOutput",
          "MsSqlServerBulkLoader",
          "MultiMapping",
          "MultiwayMergeJoin",
          "MySqlBulkLoader",
          "Neo4JOutput",
          "Neo4jCypherBuilder",
          "Neo4jCypherOutput",
          "Neo4jGraphOutput",
          "Normaliser",
          "ODataInput",
          "OpenFormula",
          "PGPDecryptStream",
          "PGPEncryptStream",
          "ParquetFileInput",
          "ParquetFileOutput",
          "PgVectorSearch",
          "PgVectorUpsert",
          "PipelineExecutor",
          "PluginCatalog",
          "ProcessFiles",
          "PropertyInput",
          "PropertyOutput",
          "RandomValue",
          "RedisInput",
          "RedisOutput",
          "RepeatFields",
          "ReservoirSampling",
          "Rest",
          "RuleExecutor",
          "SFTPPut",
          "SQLFileOutput",
          "SSH",
          "SchemaMapping",
          "ScriptValueMod",
          "SimpleMapping",
          "SnowflakeId",
          "StandardizePhoneNumber",
          "SuperScript",
          "SurefireReportOutput",
          "SynchronizeAfterMerge",
          "SystemInfo",
          "TableCompare",
          "TableExists",
          "TableOutput",
          "TextChunker",
          "TextFileInput2",
          "TextFileOutput",
          "Tika",
          "TokenReplacementPlugin",
          "TransformMetaStructure",
          "TransformsMetrics",
          "TypeExitEdi2XmlTransform",
          "TypeExitExcelWriterTransform",
          "Update",
          "UserDefinedJavaClass",
          "VCardInput",
          "VCardOutput",
          "Validator",
          "VerticaBulkLoader",
          "WatchFiles",
          "WebServiceAvailable",
          "WorkflowExecutor",
          "WriteToLog",
          "XMLInputStream",
          "XMLJoin",
          "XMLOutput",
          "XSDValidator",
          "XSLT",
          "YamlInput",
          "ZipFile",
          "getXMLData");

  private SparkVerifiedTransforms() {
    // Constants only
  }
}
