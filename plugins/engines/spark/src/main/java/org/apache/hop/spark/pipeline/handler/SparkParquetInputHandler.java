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

package org.apache.hop.spark.pipeline.handler;

import java.net.URI;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.parquet.transforms.input.ParquetField;
import org.apache.hop.parquet.transforms.input.ParquetInputMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.core.HopSparkRowConverter;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.pipeline.SparkTransformPlan;
import org.apache.hop.spark.util.SparkPathDialect;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.EnumLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.JsonLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampNTZType;
import org.apache.spark.sql.types.TimestampType;

/**
 * Parquet file input read by Spark's Parquet reader: for every input row with a file name, the rows
 * of that file, with the input row's fields in front. Files with the same schema are read in one
 * Spark read and joined to their input rows by file name, so the files come in any order. Each
 * column is read into its field as Hop's own reader does it (ParquetValueConverter), decided from
 * the column's Parquet type in the file's footer: the first field naming a column (in any case)
 * gets it, a field without a column is null. Dates and times are the stored values, never rebased.
 * A file with a column that Spark can't read as Hop does (UUID, half floats, nanoseconds, times of
 * day, nested or repeated columns, a column twice in different case, a column of the file Spark has
 * no type for, also when no field reads it, a decimal of up to 18 digits in bytes, a date or local
 * timestamp when the session time zone has other rules than the JVM's), or a file name Spark
 * doesn't resolve to the file Hop's VFS opens, runs the whole transform as Hop's own.
 */
public class SparkParquetInputHandler extends SparkBaseTransformHandler {

  private static final Set<Integer> TARGET_TYPES =
      Set.of(
          IValueMeta.TYPE_STRING,
          IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_NUMBER,
          IValueMeta.TYPE_BIGNUMBER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE,
          IValueMeta.TYPE_TIMESTAMP,
          IValueMeta.TYPE_BINARY);

  /**
   * 1900-01-01T00:00:00Z. Before it Spark rebases a java.sql.Timestamp between calendars (and the
   * local mean time of some zones): such a value goes through the Timestamp Hop's reader makes.
   */
  /** Footers read at the same time on the driver. */
  private static final int FOOTER_THREADS = 16;

  /** Up to this many files of one schema are read one by one, more in one read with a join. */
  static final int SEPARATE_FILES = 8;

  private static final String FILE_KEY = "__hop_parquet_file";
  private static final String INPUT_KEY = "__hop_parquet_key";
  private static final String INPUT = "__hop_parquet_in_";
  private static final String FIELD = "__hop_parquet_field_";

  private static final Timestamp REBASED_BEFORE = new Timestamp(-2208988800000L);

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()
        || pipelineMeta.findPreviousTransforms(transformMeta, false).size() != 1) {
      return false;
    }
    ParquetInputMeta meta = transformMeta(ParquetInputMeta.class, transformMeta, pipelineMeta);
    // Without fields every column is read, typed from the first file: Hop decides that per file
    if (meta.isSendingNullsRowWhenEmpty()
        || meta.getFields() == null
        || meta.getFields().isEmpty()) {
      return false;
    }
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    IValueMeta filename = input.searchValueMeta(variables.resolve(meta.getFilenameField()));
    if (filename == null || !filename.isString()) {
      return false;
    }
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    for (int i = input.size(); i < output.size(); i++) {
      if (!TARGET_TYPES.contains(output.getValueMeta(i).getType())) {
        return false;
      }
    }
    return true;
  }

  /** Spark code, but a file Spark can't read as Hop does still makes it Hop's transform. */
  @Override
  public SparkTransformPlan plan(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables) {
    return SparkTransformPlan.of(
        SparkTransformPlan.Kind.NATIVE, "SparkTransformPlan.ParquetInput.PerFile");
  }

  @Override
  public void handleTransform(
      ILogChannel log,
      IVariables variables,
      String runConfigurationName,
      ISparkPipelineEngineRunConfiguration runConfiguration,
      IHopMetadataProvider metadataProvider,
      String metastoreJson,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      Map<String, Dataset<Row>> transformDatasetMap,
      SparkSession spark,
      IRowMeta rowMeta,
      List<TransformMeta> previousTransforms,
      Dataset<Row> input)
      throws HopException {
    if (input == null) {
      throw new HopException("Parquet input '" + transformMeta.getName() + "' has no input");
    }
    ParquetInputMeta meta =
        transformMeta(ParquetInputMeta.class, transformMeta, pipelineMeta, metadataProvider);
    IRowMeta inputMeta = SparkHopColumns.normal(rowMeta);
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    int filenameIndex = inputMeta.indexOfValue(variables.resolve(meta.getFilenameField()));
    if (filenameIndex < 0) {
      throw new HopException(
          "Unable to find filename field " + meta.getFilenameField() + " in the input");
    }

    // The file names: a small list, on the driver
    List<Row> rows = input.collectAsList();
    Configuration configuration = spark.sparkContext().hadoopConfiguration();
    Map<String, String> names = new LinkedHashMap<>();
    Map<String, String> pathOf = new HashMap<>();
    String declined = null;
    for (Row row : rows) {
      if (row.isNullAt(filenameIndex)) {
        continue;
      }
      String name = row.getString(filenameIndex);
      String path = SparkPathDialect.toSparkUri(name, runConfiguration);
      if (!sameFile(path, configuration)) {
        declined = name;
        break;
      }
      names.putIfAbsent(path, name);
      pathOf.put(name, path);
    }
    Dataset<Row> result = null;
    int reads = 0;
    if (declined == null && !names.isEmpty()) {
      Map<String, MessageType> footers = footers(configuration, names, transformMeta.getName());
      boolean sameZone =
          TimeZone.getTimeZone(spark.conf().get("spark.sql.session.timeZone"))
              .hasSameRules(TimeZone.getDefault());
      // Files with the same schema are read together: one Spark read, not one per file
      Map<MessageType, List<String>> groups = new LinkedHashMap<>();
      for (Map.Entry<String, MessageType> footer : footers.entrySet()) {
        if (columns(footer.getValue(), meta.getFields(), sameZone) == null) {
          declined = names.get(footer.getKey());
          break;
        }
        groups.computeIfAbsent(footer.getValue(), k -> new ArrayList<>()).add(footer.getKey());
      }
      Dataset<Row> files = null;
      Map<String, Dataset<Row>> separate = new HashMap<>();
      if (declined == null) {
        for (Map.Entry<MessageType, List<String>> group : groups.entrySet()) {
          // A few files are read one by one: no join, which costs on large files
          List<List<String>> reading =
              group.getValue().size() <= SEPARATE_FILES
                  ? group.getValue().stream().map(List::of).toList()
                  : List.of(group.getValue());
          for (List<String> paths : reading) {
            Dataset<Row> read;
            try {
              read = read(spark, paths, group.getKey(), meta.getFields(), output, inputMeta.size());
            } catch (Exception e) {
              throw new HopException(
                  "Error reading Parquet files in transform '" + transformMeta.getName() + "'", e);
            }
            if (read == null) {
              declined = names.get(paths.get(0));
              break;
            }
            if (group.getValue().size() <= SEPARATE_FILES) {
              separate.put(paths.get(0), read);
            } else {
              files = files == null ? read : files.unionAll(read);
            }
            reads++;
          }
          if (declined != null) {
            break;
          }
        }
      }
      if (declined == null) {
        try {
          result =
              withInputRows(
                  spark, files, separate, rows, filenameIndex, input, inputMeta, output, pathOf);
        } catch (Exception e) {
          throw new HopException(
              "Error reading Parquet files in transform '" + transformMeta.getName() + "'", e);
        }
      }
    }
    if (declined != null) {
      log.logBasic(
          "Transform '"
              + transformMeta.getName()
              + "' runs as a Hop transform: Spark can't read '"
              + declined
              + "' as Hop does");
      hopTransformHandler(true)
          .handleTransform(
              log,
              variables,
              runConfigurationName,
              runConfiguration,
              metadataProvider,
              metastoreJson,
              pipelineMeta,
              transformMeta,
              transformDatasetMap,
              spark,
              rowMeta,
              previousTransforms,
              input);
      return;
    }
    if (result == null) {
      result = spark.createDataFrame(List.of(), HopSparkRowConverter.toStructType(output));
    }
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(result, transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: "
            + names.size()
            + " Parquet files read by Spark in "
            + reads
            + " reads");
  }

  /**
   * One file's rows as the handler reads them (the file key and a column per field), or null when
   * Hop's transform reads it.
   */
  static Dataset<Row> read(
      SparkSession spark,
      String path,
      Row inputRow,
      IRowMeta inputMeta,
      List<ParquetField> fields,
      IRowMeta output)
      throws Exception {
    Configuration configuration = spark.sparkContext().hadoopConfiguration();
    if (!sameFile(path, configuration)) {
      return null;
    }
    MessageType schema = footer(configuration, path);
    boolean sameZone =
        TimeZone.getTimeZone(spark.conf().get("spark.sql.session.timeZone"))
            .hasSameRules(TimeZone.getDefault());
    if (columns(schema, fields, sameZone) == null) {
      return null;
    }
    return read(spark, List.of(path), schema, fields, output, inputMeta.size());
  }

  /** The schema in the footer of every file, read in parallel on the driver. */
  static Map<String, MessageType> footers(
      Configuration configuration, Map<String, String> names, String transformName)
      throws HopException {
    List<String> paths = new ArrayList<>(names.keySet());
    ExecutorService pool = Executors.newFixedThreadPool(Math.min(FOOTER_THREADS, paths.size()));
    try {
      List<Future<MessageType>> futures = new ArrayList<>();
      for (String path : paths) {
        futures.add(pool.submit(() -> footer(configuration, path)));
      }
      Map<String, MessageType> footers = new LinkedHashMap<>();
      for (int i = 0; i < paths.size(); i++) {
        try {
          footers.put(paths.get(i), futures.get(i).get());
        } catch (ExecutionException e) {
          throw new HopException(
              "Error reading Parquet file '"
                  + names.get(paths.get(i))
                  + "' in transform '"
                  + transformName
                  + "'",
              e.getCause());
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new HopException("Interrupted reading Parquet footers", e);
        }
      }
      return footers;
    } finally {
      pool.shutdownNow();
    }
  }

  /**
   * The column each field reads from a file with this schema (null: no column, the field is null),
   * or null when Spark can't read the file as Hop's reader does. Dates and local timestamps are
   * read in the session time zone of Spark, so they need the rules of the JVM's, as Hop's reader
   * uses.
   */
  static String[] columns(MessageType schema, List<ParquetField> fields, boolean sameZone) {
    for (ParquetField field : fields) {
      if (!schema.containsField(field.getSourceField())) {
        // Hop's reader fails on it
        return null;
      }
    }
    if (schema.getFields().stream().anyMatch(t -> !t.isPrimitive())) {
      // Hop's reader takes the leaf columns by the index of the top-level field
      return null;
    }
    // Hop's reader: each file column goes to the first field naming it, in any case
    String[] columns = new String[fields.size()];
    for (Type type : schema.getFields()) {
      for (int i = 0; i < fields.size(); i++) {
        if (fields.get(i).getSourceField().equalsIgnoreCase(type.getName())) {
          if (type.isRepetition(Type.Repetition.REPEATED)) {
            return null;
          }
          if (columns[i] != null) {
            // Two columns for one field: the later one's values, the earlier's where it is null
            return null;
          }
          columns[i] = type.getName();
          break;
        }
      }
    }
    for (String column : columns) {
      if (column == null) {
        continue;
      }
      PrimitiveType primitive = schema.getType(column).asPrimitiveType();
      LogicalTypeAnnotation logical = primitive.getLogicalTypeAnnotation();
      if (logical instanceof DecimalLogicalTypeAnnotation decimal
          && primitive.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY
          && decimal.getPrecision() <= 18) {
        // Spark's vectorized reader keeps it in a long and fails to read the bytes into it
        return null;
      }
      boolean local =
          logical instanceof DateLogicalTypeAnnotation
              || (logical instanceof TimestampLogicalTypeAnnotation timestamp
                  && !timestamp.isAdjustedToUTC());
      if (local && !sameZone) {
        return null;
      }
    }
    return columns;
  }

  /**
   * The rows of files with this schema, read by Spark in one go: the file's key (FILE_KEY) and a
   * column per field, named by position. Null when Spark can't read them as Hop's reader does.
   */
  static Dataset<Row> read(
      SparkSession spark,
      List<String> paths,
      MessageType schema,
      List<ParquetField> fields,
      IRowMeta output,
      int offset)
      throws Exception {
    String[] columns = columns(schema, fields, true);
    if (columns == null) {
      return null;
    }
    Dataset<Row> files;
    try {
      files =
          spark
              .read()
              .option("datetimeRebaseMode", "CORRECTED")
              .option("int96RebaseMode", "CORRECTED")
              .parquet(paths.toArray(new String[0]));
    } catch (Exception e) {
      if (e instanceof AnalysisException) {
        // Spark types every column of the file, also those no field reads: nanoseconds, ...
        return null;
      }
      throw e;
    }
    // The join with the input rows needs Spark's name of every file: a glob or a name Spark
    // spells otherwise reads as Hop's
    Configuration configuration = spark.sparkContext().hadoopConfiguration();
    Set<String> keys = new HashSet<>();
    for (String path : paths) {
      keys.add(key(path, configuration));
    }
    Set<String> sparkFiles = new HashSet<>();
    for (String file : files.inputFiles()) {
      sparkFiles.add(normalized(file));
    }
    if (!keys.equals(sparkFiles)) {
      return null;
    }
    List<Column> select = new ArrayList<>();
    select.add(functions.col("_metadata.file_path").as(FILE_KEY));
    for (int i = 0; i < fields.size(); i++) {
      IValueMeta target = output.getValueMeta(offset + i);
      Column value;
      if (columns[i] == null) {
        value = functions.lit(null);
      } else {
        PrimitiveType primitive = schema.getType(columns[i]).asPrimitiveType();
        StructField sparkField = files.schema().apply(columns[i]);
        value =
            value(
                primitive,
                sparkField.dataType(),
                functions.col("`" + columns[i].replace("`", "``") + "`"),
                target.getType());
        if (value == null) {
          return null;
        }
      }
      select.add(SparkHopColumns.as(value, target).as(FIELD + i));
    }
    return files.select(select.toArray(new Column[0]));
  }

  /** The name Spark gives a file in _metadata.file_path. */
  static String key(String path, Configuration configuration) throws Exception {
    Path hadoopPath = new Path(path);
    return normalized(
        hadoopPath.getFileSystem(configuration).makeQualified(hadoopPath).toUri().toString());
  }

  /**
   * A file URI as _metadata.file_path spells it: without an authority there are no slashes after
   * the scheme (file:/data/x, where inputFiles() gives file:///data/x).
   */
  static String normalized(String uri) {
    try {
      URI parsed = new URI(uri);
      if (parsed.getScheme() != null
          && (parsed.getRawAuthority() == null || parsed.getRawAuthority().isEmpty())) {
        return parsed.getScheme() + ":" + parsed.getRawPath();
      }
    } catch (Exception e) {
      // Not a URI: as it is
    }
    return uri;
  }

  /**
   * Every input row with a file name, in front of the rows of its file: the literal values of the
   * row for a file read on its own, a broadcast join on the file's key for files read together. The
   * same file named twice gives its rows twice, as in Hop.
   */
  private static Dataset<Row> withInputRows(
      SparkSession spark,
      Dataset<Row> files,
      Map<String, Dataset<Row>> separate,
      List<Row> rows,
      int filenameIndex,
      Dataset<Row> input,
      IRowMeta inputMeta,
      IRowMeta output,
      Map<String, String> pathOf)
      throws Exception {
    Configuration configuration = spark.sparkContext().hadoopConfiguration();
    List<Column> fieldColumns = new ArrayList<>();
    for (int i = inputMeta.size(); i < output.size(); i++) {
      fieldColumns.add(
          functions.col(FIELD + (i - inputMeta.size())).as(output.getValueMeta(i).getName()));
    }
    Dataset<Row> result = null;
    List<Row> keyed = new ArrayList<>();
    Map<String, String> keys = new HashMap<>();
    for (Row row : rows) {
      if (row.isNullAt(filenameIndex)) {
        continue;
      }
      String path = pathOf.get(row.getString(filenameIndex));
      Dataset<Row> file = separate.get(path);
      if (file != null) {
        List<Column> select = new ArrayList<>();
        for (int i = 0; i < inputMeta.size(); i++) {
          IValueMeta valueMeta = inputMeta.getValueMeta(i);
          select.add(
              SparkHopColumns.as(functions.lit(row.get(i)), valueMeta).as(valueMeta.getName()));
        }
        select.addAll(fieldColumns);
        Dataset<Row> rowsOfFile = file.select(select.toArray(new Column[0]));
        result = result == null ? rowsOfFile : result.unionAll(rowsOfFile);
        continue;
      }
      String key = keys.get(path);
      if (key == null) {
        key = key(path, configuration);
        keys.put(path, key);
      }
      Object[] values = new Object[inputMeta.size() + 1];
      for (int i = 0; i < inputMeta.size(); i++) {
        values[i] = row.get(i);
      }
      values[inputMeta.size()] = key;
      keyed.add(RowFactory.create(values));
    }
    if (!keyed.isEmpty()) {
      StructType schema = new StructType();
      for (int i = 0; i < inputMeta.size(); i++) {
        schema = schema.add(INPUT + i, input.schema().fields()[i].dataType(), true);
      }
      schema = schema.add(INPUT_KEY, DataTypes.StringType, false);
      Dataset<Row> inputRows = spark.createDataFrame(keyed, schema);
      Dataset<Row> joined =
          files.join(
              functions.broadcast(inputRows),
              files.col(FILE_KEY).equalTo(inputRows.col(INPUT_KEY)));
      List<Column> select = new ArrayList<>();
      for (int i = 0; i < inputMeta.size(); i++) {
        IValueMeta valueMeta = inputMeta.getValueMeta(i);
        select.add(SparkHopColumns.as(functions.col(INPUT + i), valueMeta).as(valueMeta.getName()));
      }
      select.addAll(fieldColumns);
      Dataset<Row> together = joined.select(select.toArray(new Column[0]));
      result = result == null ? together : result.unionAll(together);
    }
    return result;
  }

  /**
   * True when Spark's Hadoop file systems open the file Hop's VFS opens for this name: a scheme
   * Hadoop has a file system for, or an absolute path when the default file system is the local
   * one. Relative names, home folders, Windows paths and Hop VFS schemes (zip:, named connections,
   * ...) are Hop's: Hadoop can't read them, or reads them from somewhere else.
   */
  static boolean sameFile(String path, Configuration configuration) {
    if (path == null || path.isEmpty() || path.startsWith("~") || path.contains("\\")) {
      return false;
    }
    try {
      String scheme = new Path(path).toUri().getScheme();
      if (scheme == null) {
        URI defaultFs = FileSystem.getDefaultUri(configuration);
        return path.startsWith("/") && "file".equalsIgnoreCase(defaultFs.getScheme());
      }
      FileSystem.getFileSystemClass(scheme, configuration);
      return true;
    } catch (Exception e) {
      // No Hadoop file system for the scheme, or not a path Hadoop parses
      return false;
    }
  }

  static MessageType footer(Configuration configuration, String path) throws Exception {
    try (ParquetFileReader reader =
        ParquetFileReader.open(HadoopInputFile.fromPath(new Path(path), configuration))) {
      return reader.getFooter().getFileMetaData().getSchema();
    }
  }

  /**
   * The column as ParquetValueConverter reads it into a field of the target type, or null when
   * Hop's reader fails on it or Spark can't give the same value.
   */
  static Column value(PrimitiveType primitive, DataType sparkType, Column column, int target) {
    LogicalTypeAnnotation logical = primitive.getLogicalTypeAnnotation();
    if (logical instanceof DecimalLogicalTypeAnnotation) {
      return sparkType instanceof DecimalType ? decimal(column, target) : null;
    }
    switch (primitive.getPrimitiveTypeName()) {
      case BINARY, FIXED_LEN_BYTE_ARRAY -> {
        // Bytes or text: a UUID, FLOAT16, INTERVAL, BSON or geometry stays Hop's
        boolean text =
            logical == null
                || logical instanceof StringLogicalTypeAnnotation
                || logical instanceof EnumLogicalTypeAnnotation
                || logical instanceof JsonLogicalTypeAnnotation;
        if (!text) {
          return null;
        }
        if (target == IValueMeta.TYPE_BINARY) {
          // The stored bytes
          if (sparkType instanceof BinaryType) {
            return column;
          }
          return sparkType instanceof StringType ? column.cast(DataTypes.BinaryType) : null;
        }
        if (target != IValueMeta.TYPE_STRING) {
          return null;
        }
        // The bytes as UTF-8
        if (sparkType instanceof StringType) {
          return column;
        }
        return sparkType instanceof BinaryType ? column.cast(DataTypes.StringType) : null;
      }
      case INT96 -> {
        return sparkType instanceof TimestampType ? dateOrTimestamp(column, target) : null;
      }
      case INT32, INT64 -> {
        if (logical instanceof DateLogicalTypeAnnotation) {
          // Midnight of the day in the default time zone
          return sparkType instanceof DateType
              ? dateOrTimestamp(column.cast(DataTypes.TimestampType), target)
              : null;
        }
        if (logical instanceof TimestampLogicalTypeAnnotation timestamp) {
          if (timestamp.getUnit() == TimeUnit.NANOS) {
            return null;
          }
          // An instant, or the fields of a local date and time in the default time zone
          if (timestamp.isAdjustedToUTC()) {
            return sparkType instanceof TimestampType ? dateOrTimestamp(column, target) : null;
          }
          return sparkType instanceof TimestampNTZType ? localDateTime(column, target) : null;
        }
        if (logical instanceof IntLogicalTypeAnnotation integer
            && !integer.isSigned()
            && integer.getBitWidth() == 64) {
          // Beyond a long: Spark's decimal(20, 0), Hop's BigDecimal
          return sparkType instanceof DecimalType ? decimal(column, target) : null;
        }
        if (logical != null && !(logical instanceof IntLogicalTypeAnnotation)) {
          return null;
        }
        // Unsigned 8 to 32 bits: Spark reads them into a wider type, as Hop reads the unsigned
        return switch (target) {
          case IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_BIGNUMBER ->
              column.cast(DataTypes.LongType);
          case IValueMeta.TYPE_NUMBER -> column.cast(DataTypes.DoubleType);
          case IValueMeta.TYPE_STRING -> column.cast(DataTypes.LongType).cast(DataTypes.StringType);
          default -> null;
        };
      }
      case BOOLEAN -> {
        return switch (target) {
          case IValueMeta.TYPE_BOOLEAN -> column;
          case IValueMeta.TYPE_STRING -> column.cast(DataTypes.StringType);
          case IValueMeta.TYPE_INTEGER -> column.cast(DataTypes.LongType);
          default -> null;
        };
      }
      case FLOAT, DOUBLE -> {
        Column value = column.cast(DataTypes.DoubleType);
        return switch (target) {
          case IValueMeta.TYPE_NUMBER -> value;
          case IValueMeta.TYPE_INTEGER -> SparkSelectValuesHandler.mathRound(value);
          // Double.toString of the value, a float widened first
          case IValueMeta.TYPE_STRING -> value.cast(DataTypes.StringType);
          default -> null;
        };
      }
      default -> {
        return null;
      }
    }
  }

  /** A decimal or unsigned 64-bit value into the field's type, as setDecimal does it. */
  private static Column decimal(Column column, int target) {
    return switch (target) {
      case IValueMeta.TYPE_BIGNUMBER -> column;
      // BigDecimal.doubleValue: correctly rounded, as parsing its text is
      case IValueMeta.TYPE_NUMBER -> column.cast(DataTypes.StringType).cast(DataTypes.DoubleType);
      case IValueMeta.TYPE_STRING -> column.cast(DataTypes.StringType);
      // The fraction dropped; a value beyond a long fails, as in Hop
      case IValueMeta.TYPE_INTEGER -> column.cast(DataTypes.LongType);
      default -> null;
    };
  }

  /**
   * A timestamp into a Date field (milliseconds, Hop's Date of the Timestamp) or a Timestamp field.
   * Values before 1900 go to Spark as the java.sql.Timestamp Hop's reader makes, which Spark
   * rebases as it does for Hop's own transform.
   */
  private static Column dateOrTimestamp(Column timestamp, int target) {
    if (target != IValueMeta.TYPE_DATE && target != IValueMeta.TYPE_TIMESTAMP) {
      return null;
    }
    Column value =
        target == IValueMeta.TYPE_DATE ? functions.date_trunc("MILLISECOND", timestamp) : timestamp;
    Column hop =
        functions
            .udf(
                (UDF1<Long, Timestamp>) SparkParquetInputHandler::javaTimestamp,
                DataTypes.TimestampType)
            .apply(functions.unix_micros(value));
    return functions.when(value.lt(functions.lit(REBASED_BEFORE)), hop).otherwise(value);
  }

  /**
   * A local date and time into a Date or Timestamp field: Timestamp.valueOf of its fields in the
   * default time zone, which before 1900 are fields of Java's calendar.
   */
  private static Column localDateTime(Column local, int target) {
    if (target != IValueMeta.TYPE_DATE && target != IValueMeta.TYPE_TIMESTAMP) {
      return null;
    }
    Column value = local.cast(DataTypes.TimestampType);
    if (target == IValueMeta.TYPE_DATE) {
      value = functions.date_trunc("MILLISECOND", value);
    }
    Column hop =
        functions
            .udf(
                (UDF1<LocalDateTime, Timestamp>)
                    fields -> {
                      if (fields == null) {
                        return null;
                      }
                      Timestamp timestamp = Timestamp.valueOf(fields);
                      return target == IValueMeta.TYPE_DATE
                          ? new Timestamp(timestamp.getTime())
                          : timestamp;
                    },
                DataTypes.TimestampType)
            .apply(local);
    return functions.when(value.lt(functions.lit(REBASED_BEFORE)), hop).otherwise(value);
  }

  static Timestamp javaTimestamp(Long micros) {
    if (micros == null) {
      return null;
    }
    Timestamp timestamp = new Timestamp(Math.floorDiv(micros, 1000L));
    timestamp.setNanos((int) (Math.floorMod(micros, 1_000_000L) * 1000L));
    return timestamp;
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(ParquetInputMeta.class)
        .read(
            "filenameField",
            "sendingNullsRowWhenEmpty",
            "fields.sourceField",
            "fields.targetField",
            "fields.targetType",
            "fields.targetLength",
            "fields.targetPrecision")
        // Only without fields, which runs as Hop's transform
        .declined("metadataFilename")
        // Hop's reader converts values from the file's types, never through text
        .noEffect("fields.targetFormat");
  }
}
