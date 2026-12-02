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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsInAnyOrder;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.spark;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.TimeZone;
import org.apache.hadoop.conf.Configuration;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.parquet.transforms.input.ParquetField;
import org.apache.hop.parquet.transforms.input.ParquetInputMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.pipeline.SparkTransformPlan;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Parquet input read by Spark gives the rows of Hop's own Parquet reader: every column type into
 * every field type Hop reads it into, old dates and times, INT96 and millisecond timestamps, file
 * missing columns and null file names. The files can come in any order.
 */
class SparkParquetInputHandlerTest {

  @TempDir static Path folder;

  private static String typed;
  private static String int96;
  private static String millis;

  private static final StructType TYPES =
      new StructType()
          .add("s", DataTypes.StringType, true)
          .add("l", DataTypes.LongType, true)
          .add("i", DataTypes.IntegerType, true)
          .add("sh", DataTypes.ShortType, true)
          .add("b", DataTypes.BooleanType, true)
          .add("d", DataTypes.DoubleType, true)
          .add("f", DataTypes.FloatType, true)
          .add("dec", DataTypes.createDecimalType(10, 2), true)
          .add("bigdec", DataTypes.createDecimalType(38, 10), true)
          .add("dt", DataTypes.DateType, true)
          .add("ts", DataTypes.TimestampType, true)
          .add("ntz", DataTypes.TimestampNTZType, true)
          .add("bin", DataTypes.BinaryType, true);

  private static Timestamp micros(String text, int micros) {
    Timestamp timestamp = Timestamp.valueOf(text);
    timestamp.setNanos(timestamp.getNanos() + micros * 1000);
    return timestamp;
  }

  private static List<Row> typedRows() {
    String[] texts = {"plain", "", "unicodé 😀", null, "x"};
    String[] times = {
      "2024-03-31 02:30:00",
      "1970-01-01 00:00:00",
      "1899-12-31 23:59:59",
      "1500-03-01 12:00:00",
      "2026-10-25 02:30:00",
      "1850-06-01 00:00:00"
    };
    String[] days = {
      "2024-02-29", "1970-01-01", "1899-12-31", "1500-03-01", "1582-10-10", "1850-06-01"
    };
    Double[] doubles = {1.5, -0.0, Double.NaN, 1e300, 0.1, null, 2.5, -2.5};
    Float[] floats = {0.1f, -1.5f, Float.NaN, null, 3.4e38f, 1e-7f};
    List<Row> rows = new ArrayList<>();
    for (int r = 0; r < 30; r++) {
      boolean nulls = r % 7 == 6;
      rows.add(
          RowFactory.create(
              texts[r % texts.length],
              nulls ? null : r * 123_456_789_012L - 1_000_000_000_000L,
              nulls ? null : r * 37 - 400,
              nulls ? null : (short) (r * 1000 - 9000),
              nulls ? null : r % 3 == 0,
              doubles[r % doubles.length],
              floats[r % floats.length],
              nulls ? null : new BigDecimal(r * 1234 - 9999).movePointLeft(2),
              nulls
                  ? null
                  : new BigDecimal("123456789012345678.0123456789")
                      .multiply(BigDecimal.valueOf(r - 15)),
              nulls ? null : Date.valueOf(days[r % days.length]),
              nulls ? null : micros(times[r % times.length], r * 7),
              nulls ? null : LocalDateTime.parse(times[(r + 1) % times.length].replace(' ', 'T')),
              nulls ? null : ("bytes " + r).getBytes(StandardCharsets.UTF_8)));
    }
    return rows;
  }

  @BeforeAll
  static void writeFiles() throws Exception {
    SparkSession spark = spark();
    spark.conf().set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED");
    spark.conf().set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED");
    Dataset<Row> data = spark.createDataFrame(typedRows(), TYPES).coalesce(1);
    typed = folder.resolve("typed").toString();
    data.write().parquet(typed);
    try {
      spark.conf().set("spark.sql.parquet.outputTimestampType", "INT96");
      int96 = folder.resolve("int96").toString();
      data.select("s", "ts").write().parquet(int96);
      spark.conf().set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS");
      millis = folder.resolve("millis").toString();
      data.select("s", "ts").write().parquet(millis);
    } finally {
      spark.conf().unset("spark.sql.parquet.outputTimestampType");
    }
    typed = partFile(typed);
    int96 = partFile(int96);
    millis = partFile(millis);
  }

  /** The one data file Spark wrote in the folder. */
  private static String partFile(String dir) throws Exception {
    try (var files = java.nio.file.Files.list(Path.of(dir))) {
      return files
          .filter(p -> p.getFileName().toString().endsWith(".parquet"))
          .findFirst()
          .orElseThrow()
          .toString();
    }
  }

  private static PipelineMeta parquet(String... sourceTargetType) {
    ParquetInputMeta meta = new ParquetInputMeta();
    meta.setFilenameField("filename");
    for (int i = 0; i < sourceTargetType.length; i += 3) {
      meta.getFields()
          .add(
              new ParquetField(
                  sourceTargetType[i],
                  sourceTargetType[i + 1],
                  sourceTargetType[i + 2],
                  null,
                  "-1",
                  "-1"));
    }
    return pipeline(
        injector("src", "filename", "String", "batch", "Integer"),
        transform("parquet", "ParquetFileInput", meta));
  }

  private static Dataset<Row> filenames(String... names) throws Exception {
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < names.length; i++) {
      rows.add(RowFactory.create(names[i], (long) i));
    }
    return spark()
        .createDataFrame(
            rows,
            new StructType()
                .add("filename", DataTypes.StringType, true)
                .add("batch", DataTypes.LongType, true))
        .coalesce(1);
  }

  /** The same rows as Hop's own reader, every file read natively. */
  private static void assertNativeAsHop(PipelineMeta pipelineMeta, String... files)
      throws Exception {
    TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
    for (String file : files) {
      if (file != null) {
        assertNotNull(
            SparkParquetInputHandler.read(
                spark(),
                file,
                RowFactory.create(file, 0L),
                pipelineMeta.getPrevTransformFields(new Variables(), transformMeta),
                ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
                pipelineMeta.getTransformFields(new Variables(), transformMeta)),
            "read natively: " + file);
      }
    }
    assertSameRowsInAnyOrder(
        pipelineMeta, "parquet", new SparkParquetInputHandler(), filenames(files));
  }

  @Test
  void theBadgeSaysTheFilesDecide() throws Exception {
    PipelineMeta pipelineMeta = parquet("s", "s", "String");
    SparkTransformPlan plan =
        new SparkParquetInputHandler()
            .plan(pipelineMeta, pipelineMeta.findTransform("parquet"), new Variables());
    assertEquals(SparkTransformPlan.Kind.NATIVE, plan.kind());
    assertTrue(plan.reason().contains("Hop's transform reads all files"), plan.reason());
  }

  @Test
  void naturalTypesAsHop() throws Exception {
    assertNativeAsHop(
        parquet(
            "s",
            "s",
            "String",
            "l",
            "l",
            "Integer",
            "i",
            "i",
            "Number",
            "sh",
            "sh",
            "String",
            "b",
            "b",
            "Boolean",
            "d",
            "d",
            "Number",
            "f",
            "f",
            "Number",
            "dec",
            "dec",
            "BigNumber",
            "bigdec",
            "bigdec",
            "BigNumber",
            "dt",
            "dt",
            "Date",
            "ts",
            "ts",
            "Timestamp",
            "ntz",
            "ntz",
            "Timestamp",
            "bin",
            "bin",
            "Binary"),
        typed,
        null,
        typed);
  }

  @Test
  void otherTypesAsHop() throws Exception {
    assertNativeAsHop(
        parquet(
            "s",
            "s",
            "Binary",
            "l",
            "l",
            "String",
            "i",
            "i",
            "BigNumber",
            "sh",
            "sh",
            "Integer",
            "b",
            "b",
            "String",
            "d",
            "d",
            "Integer",
            "f",
            "f",
            "String",
            "dec",
            "dec",
            "Number",
            "bigdec",
            "bigdec",
            "String",
            "dt",
            "dt",
            "Timestamp",
            "ts",
            "ts",
            "Date",
            "ntz",
            "ntz",
            "Date",
            "bin",
            "bin",
            "String"),
        typed);
  }

  @Test
  void moreConversionsAndASecondFieldAsHop() throws Exception {
    assertNativeAsHop(
        parquet(
            "l",
            "l",
            "Number",
            "b",
            "b",
            "Integer",
            "d",
            "d",
            "String",
            "dec",
            "dec",
            "Integer",
            "bigdec",
            "bigdec",
            "Number",
            "s",
            "s",
            "String",
            // the second field naming a column gets nothing
            "s",
            "again",
            "String"),
        typed);
  }

  @Test
  void int96AndMillisecondTimestampsAsHop() throws Exception {
    assertNativeAsHop(parquet("s", "s", "String", "ts", "ts", "Timestamp"), int96, millis, int96);
    assertNativeAsHop(parquet("ts", "ts", "Date"), int96, millis);
  }

  @Test
  void aMissingColumnOrOtherCaseRunsAsHop() throws Exception {
    // Hop's reader fails on a field the file doesn't have in exactly that case
    for (String source : new String[] {"nope", "S"}) {
      PipelineMeta pipelineMeta = parquet("l", "l", "Integer", source, "x", "String");
      TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
      assertNull(
          SparkParquetInputHandler.read(
              spark(),
              typed,
              RowFactory.create(typed, 0L),
              pipelineMeta.getPrevTransformFields(new Variables(), transformMeta),
              ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
              pipelineMeta.getTransformFields(new Variables(), transformMeta)),
          source);
    }
  }

  @Test
  void aColumnSparkCantReadRunsAsHopEvenWhenNotRead() throws Exception {
    // Spark reads the types of all columns of a file, also of those the transform doesn't read
    MessageType schema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.INT64)
            .named("l")
            .optional(PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.NANOS))
            .named("ns")
            .optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.uuidType())
            .named("u")
            .named("odd");
    String odd = folder.resolve("odd.parquet").toString();
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(odd))
            .withType(schema)
            .withConf(new Configuration())
            .build()) {
      for (long i = 0; i < 10; i++) {
        writer.write(
            groups
                .newGroup()
                .append("l", i * 1000)
                .append("ns", i * 1_000_000_123L)
                .append("u", Binary.fromConstantByteArray(new byte[16])));
      }
    }
    PipelineMeta pipelineMeta = parquet("l", "l", "Integer");
    TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
    assertNull(
        SparkParquetInputHandler.read(
            spark(),
            odd,
            RowFactory.create(odd, 0L),
            pipelineMeta.getPrevTransformFields(new Variables(), transformMeta),
            ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
            pipelineMeta.getTransformFields(new Variables(), transformMeta)));
    assertSameRowsInAnyOrder(
        pipelineMeta, "parquet", new SparkParquetInputHandler(), filenames(odd, typed));
  }

  /** A file with a long and a decimal stored in bytes, in the given format version. */
  private static String bytesDecimal(String name, int precision, boolean version2)
      throws Exception {
    MessageType schema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.INT64)
            .named("l")
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.decimalType(2, precision))
            .named("dec")
            .named(name);
    String file = folder.resolve(name + ".parquet").toString();
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(file))
            .withType(schema)
            .withConf(new Configuration())
            .withWriterVersion(
                version2
                    ? ParquetProperties.WriterVersion.PARQUET_2_0
                    : ParquetProperties.WriterVersion.PARQUET_1_0)
            .build()) {
      for (int i = 0; i < 20; i++) {
        BigInteger unscaled = BigInteger.valueOf(i * 12345L - 100000);
        if (i % 7 == 3) {
          // the most digits the precision holds
          unscaled = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE).negate();
        }
        writer.write(
            groups
                .newGroup()
                .append("l", (long) i)
                .append("dec", Binary.fromConstantByteArray(unscaled.toByteArray())));
      }
    }
    return file;
  }

  @Test
  void aDecimalOfUpTo18DigitsInBytesRunsAsHop() throws Exception {
    // Hop's Parquet output stores a BigNumber in bytes. Spark's vectorized reader keeps a decimal
    // of up to 18 digits in a long and fails to read bytes into it.
    for (boolean version2 : new boolean[] {false, true}) {
      String small = bytesDecimal("small" + version2, 18, version2);
      // When this no longer fails, Spark has fixed its reader
      assertThrows(Exception.class, () -> spark().read().parquet(small).collectAsList());
      for (String type : new String[] {"BigNumber", "Number", "String"}) {
        PipelineMeta pipelineMeta = parquet("l", "l", "Integer", "dec", "dec", type);
        TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
        assertNull(
            SparkParquetInputHandler.read(
                spark(),
                small,
                RowFactory.create(small, 0L),
                pipelineMeta.getPrevTransformFields(new Variables(), transformMeta),
                ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
                pipelineMeta.getTransformFields(new Variables(), transformMeta)),
            type);
        assertSameRowsInAnyOrder(
            pipelineMeta, "parquet", new SparkParquetInputHandler(), filenames(small));
      }
      // Without the decimal, the file is read natively
      assertNativeAsHop(parquet("l", "l", "Integer"), small);

      // From 19 digits Spark keeps the bytes
      String large = bytesDecimal("large" + version2, 19, version2);
      for (String type : new String[] {"BigNumber", "Number", "String"}) {
        assertNativeAsHop(parquet("l", "l", "Integer", "dec", "dec", type), large);
      }
    }
  }

  @Test
  void aUuidReadAsBinaryRunsAsHop() throws Exception {
    MessageType schema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.INT64)
            .named("l")
            .optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(16)
            .as(LogicalTypeAnnotation.uuidType())
            .named("u")
            .named("uuids");
    String uuids = folder.resolve("uuids.parquet").toString();
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(uuids))
            .withType(schema)
            .withConf(new Configuration())
            .build()) {
      for (int i = 0; i < 10; i++) {
        byte[] bytes = new byte[16];
        bytes[15] = (byte) i;
        writer.write(
            groups
                .newGroup()
                .append("l", (long) i)
                .append("u", Binary.fromConstantByteArray(bytes)));
      }
    }
    PipelineMeta pipelineMeta = parquet("l", "l", "Integer", "u", "u", "Binary");
    TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
    assertNull(
        SparkParquetInputHandler.read(
            spark(),
            uuids,
            RowFactory.create(uuids, 0L),
            pipelineMeta.getPrevTransformFields(new Variables(), transformMeta),
            ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
            pipelineMeta.getTransformFields(new Variables(), transformMeta)));
    assertSameRowsInAnyOrder(
        pipelineMeta, "parquet", new SparkParquetInputHandler(), filenames(uuids));
  }

  @Test
  void onlyFileNamesSparkOpensAsHopReadNatively() throws Exception {
    Configuration local = new Configuration();
    assertTrue(SparkParquetInputHandler.sameFile(typed, local));
    assertTrue(SparkParquetInputHandler.sameFile("file://" + typed, local));
    assertTrue(SparkParquetInputHandler.sameFile("hdfs://namenode:8020/data/x.parquet", local));
    for (String name :
        new String[] {
          "data/x.parquet",
          "~/x.parquet",
          "zip:file:///tmp/x.zip!/x.parquet",
          "minio://bucket/x.parquet",
          "googledrive://folder/x.parquet",
          "\\\\server\\share\\x.parquet",
          "C:\\data\\x.parquet",
          ""
        }) {
      assertFalse(SparkParquetInputHandler.sameFile(name, local), name);
    }
    // On a cluster a path without a scheme is on the default file system, not the local disk
    Configuration cluster = new Configuration();
    cluster.set("fs.defaultFS", "hdfs://namenode:8020");
    assertFalse(SparkParquetInputHandler.sameFile(typed, cluster));

    // Hop's transform reads a name Spark can't open as Hop does
    PipelineMeta pipelineMeta = parquet("l", "l", "Integer");
    TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
    assertNull(
        SparkParquetInputHandler.read(
            spark(),
            "zip:file:///tmp/x.zip!/x.parquet",
            RowFactory.create("x", 0L),
            pipelineMeta.getPrevTransformFields(new Variables(), transformMeta),
            ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
            pipelineMeta.getTransformFields(new Variables(), transformMeta)));
  }

  @Test
  void withoutFieldsOrWithAnEmptyRowRunsAsHop() throws Exception {
    spark();
    PipelineMeta noFields = parquet();
    PipelineMeta nullsRow = parquet("s", "s", "String");
    ((ParquetInputMeta) nullsRow.findTransform("parquet").getTransform())
        .setSendingNullsRowWhenEmpty(true);
    for (PipelineMeta pipelineMeta : new PipelineMeta[] {noFields, nullsRow}) {
      assertFalse(
          new SparkParquetInputHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("parquet"), new Variables()));
    }
  }

  /** A zone whose rules differ from the JVM's. */
  private static String otherZone() {
    for (String zone : new String[] {"Asia/Tokyo", "America/Sao_Paulo"}) {
      if (!TimeZone.getTimeZone(zone).hasSameRules(TimeZone.getDefault())) {
        return zone;
      }
    }
    throw new IllegalStateException("No other zone");
  }

  @Test
  void datesWithAnotherSessionTimeZoneRunAsHop() throws Exception {
    SparkSession spark = spark();
    String zone = spark.conf().get("spark.sql.session.timeZone");
    spark.conf().set("spark.sql.session.timeZone", otherZone());
    try {
      for (String[] field :
          new String[][] {
            {"dt", "dt", "Date"}, {"dt", "dt", "Timestamp"}, {"ntz", "ntz", "Date"}
          }) {
        PipelineMeta pipelineMeta = parquet(field);
        TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
        assertNull(
            SparkParquetInputHandler.read(
                spark,
                typed,
                RowFactory.create(typed, 0L),
                pipelineMeta.getPrevTransformFields(new Variables(), transformMeta),
                ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
                pipelineMeta.getTransformFields(new Variables(), transformMeta)),
            field[0] + " is read in the JVM's time zone by Hop's reader");
        assertSameRowsInAnyOrder(
            pipelineMeta, "parquet", new SparkParquetInputHandler(), filenames(typed));
      }
      // An instant is the same in every zone
      assertNativeAsHop(parquet("s", "s", "String", "ts", "ts", "Timestamp"), typed, int96);
    } finally {
      spark.conf().set("spark.sql.session.timeZone", zone);
    }
  }

  /** Small files of one schema, a file of another schema, a name with a blank. */
  private static List<String> manyFiles(String dir, int count, int rows) throws Exception {
    SparkSession spark = spark();
    String base = folder.resolve(dir).toString();
    spark
        .range(0, (long) count * rows, 1, count)
        .selectExpr("concat('name ', id) as s", "cast(id as int) as i")
        .write()
        .parquet(base);
    List<String> files = new ArrayList<>();
    try (var list = java.nio.file.Files.list(Path.of(base))) {
      list.filter(p -> p.getFileName().toString().endsWith(".parquet"))
          .sorted()
          .forEach(p -> files.add(p.toString()));
    }
    return files;
  }

  @Test
  void manyFilesAreReadTogetherAsHop() throws Exception {
    List<String> files = new ArrayList<>(manyFiles("many", 40, 25));
    // A name with a blank: Spark's name of the file must still find its input row
    Path blank = folder.resolve("with blank.parquet");
    java.nio.file.Files.copy(Path.of(files.get(0)), blank);
    files.add(blank.toString());
    // Another schema: a second read
    files.add(typed);
    // The same file twice: its rows twice
    files.add(files.get(3));
    PipelineMeta pipelineMeta = parquet("s", "s", "String", "i", "i", "Integer");
    assertNativeAsHop(pipelineMeta, files.toArray(new String[0]));

    // All files of one schema in one read
    Configuration configuration = spark().sparkContext().hadoopConfiguration();
    TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
    List<String> same = files.subList(0, 41);
    assertNotNull(
        SparkParquetInputHandler.read(
            spark(),
            same,
            SparkParquetInputHandler.footer(configuration, same.get(0)),
            ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
            pipelineMeta.getTransformFields(new Variables(), transformMeta),
            2));
  }

  @Test
  void aGlobInAFileNameRunsAsHop() throws Exception {
    List<String> files = manyFiles("glob", 2, 5);
    String glob = Path.of(files.get(0)).getParent().resolve("*.parquet").toString();
    PipelineMeta pipelineMeta = parquet("s", "s", "String");
    TransformMeta transformMeta = pipelineMeta.findTransform("parquet");
    Configuration configuration = spark().sparkContext().hadoopConfiguration();
    // Spark reads both files for the glob: its file names don't match the one asked for
    assertNull(
        SparkParquetInputHandler.read(
            spark(),
            List.of(glob),
            SparkParquetInputHandler.footer(configuration, files.get(0)),
            ((ParquetInputMeta) transformMeta.getTransform()).getFields(),
            pipelineMeta.getTransformFields(new Variables(), transformMeta),
            2));
  }

  @Test
  void benchmarkManySmallFiles() throws Exception {
    if (!NativeTransformHarness.benchmarking()) {
      return;
    }
    for (int count : new int[] {250, 1000}) {
      List<String> files = manyFiles("bench" + count, count, 100);
      bench(
          "Parquet input " + count + " files",
          parquet("s", "s", "String", "i", "i", "Integer"),
          "parquet",
          new SparkParquetInputHandler(),
          filenames(files.toArray(new String[0])));
    }
  }

  @Test
  void benchmark() throws Exception {
    SparkSession spark = spark();
    String big = folder.resolve("big").toString();
    spark
        .range(0, 4_000_000, 1, 4)
        .selectExpr(
            "concat('name ', id) as s",
            "id * 7 as l",
            "cast(id % 1000 as double) / 7 as d",
            "cast(id % 100000 as decimal(10,2)) as dec",
            "timestamp_micros(1700000000000000 + id * 1000) as ts")
        .write()
        .parquet(big);
    List<String> parts = new ArrayList<>();
    try (var files = java.nio.file.Files.list(Path.of(big))) {
      files
          .filter(p -> p.getFileName().toString().endsWith(".parquet"))
          .sorted()
          .forEach(p -> parts.add(p.toString()));
    }
    bench(
        "Parquet input",
        parquet(
            "s",
            "s",
            "String",
            "l",
            "l",
            "Integer",
            "d",
            "d",
            "Number",
            "dec",
            "dec",
            "BigNumber",
            "ts",
            "ts",
            "Timestamp"),
        "parquet",
        new SparkParquetInputHandler(),
        filenames(parts.toArray(new String[0])),
        in -> spark.read().parquet(parts.toArray(new String[0])));
  }
}
