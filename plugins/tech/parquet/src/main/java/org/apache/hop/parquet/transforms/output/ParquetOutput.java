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

package org.apache.hop.parquet.transforms.output;

import java.io.IOException;
import java.io.OutputStream;
import java.text.DecimalFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.Selectors;
import org.apache.hop.core.Const;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.io.CountingOutputStream;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageFileIoEmitter;
import org.apache.hop.lineage.LineageSinkRoutes;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;

public class ParquetOutput extends BaseTransform<ParquetOutputMeta, ParquetOutputData> {

  private static final Class<?> PKG = ParquetOutputMeta.class;

  /** How many partitions are written to at the same time when nothing else is configured. */
  static final int DEFAULT_MAX_OPEN_PARTITIONS = 10;

  /**
   * The partition value Hive and Spark both use for a null, so that partitioned data written here
   * can be read back by them.
   */
  static final String DEFAULT_PARTITION_NAME = "__HIVE_DEFAULT_PARTITION__";

  /**
   * Row groups smaller than this are almost certainly a mistake: Parquet's own default is 128 MiB,
   * and a row group holds at least one page. Hop 2.3 and 2.4 saved 20000 (a row count constant used
   * as a byte size) into every pipeline, which produced footers of tens of megabytes.
   */
  static final int MIN_SENSIBLE_ROW_GROUP_SIZE = 1024 * 1024;

  public ParquetOutput(
      TransformMeta transformMeta,
      ParquetOutputMeta meta,
      ParquetOutputData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  private boolean usesWriterMap() {
    return meta.isPartitioning() || meta.isFilenameInField();
  }

  @Override
  public boolean init() {
    final var attributes = new LinkedHashMap<String, Object>();
    attributes.put(
        "hop.parquet.output.compression",
        meta.getCompressionCodec() == null ? null : meta.getCompressionCodec().name());
    attributes.put(
        "hop.parquet.output.version", meta.getVersion() == null ? null : meta.getVersion().name());
    attributes.put(
        "hop.parquet.output.write_mode",
        meta.getWriteMode() == null ? null : meta.getWriteMode().name());
    attributes.put("hop.parquet.output.partitioned", meta.isPartitioning());
    attributes.put(
        "hop.parquet.output.partition_field_count",
        (long) (meta.getPartitionFields() == null ? 0 : meta.getPartitionFields().size()));
    ExecutionAttributes.merge(this, attributes);

    // Pre-calculate some values...
    //
    data.pageSize =
        Const.toIntExpanded(resolve(meta.getDataPageSize()), ParquetProperties.DEFAULT_PAGE_SIZE);
    data.dictionaryPageSize =
        Const.toIntExpanded(
            resolve(meta.getDictionaryPageSize()), ParquetProperties.DEFAULT_DICTIONARY_PAGE_SIZE);
    data.rowGroupSize =
        Const.toIntExpanded(resolve(meta.getRowGroupSize()), ParquetWriter.DEFAULT_BLOCK_SIZE);
    if (data.rowGroupSize < MIN_SENSIBLE_ROW_GROUP_SIZE) {
      logBasic(
          BaseMessages.getString(
              PKG,
              "ParquetOutput.Log.SmallRowGroupSize",
              String.format(Locale.ROOT, "%,d", data.rowGroupSize),
              String.format(Locale.ROOT, "%,d", ParquetWriter.DEFAULT_BLOCK_SIZE)));
    }
    data.maxSplitSizeRows = Const.toLongExpanded(resolve(meta.getFileSplitSize()), -1);
    data.maxOpenPartitions =
        meta.isFilenameInField()
            ? 1
            : Const.toIntExpanded(
                resolve(meta.getMaxOpenPartitions()), DEFAULT_MAX_OPEN_PARTITIONS);
    if (data.maxOpenPartitions < 1) {
      data.maxOpenPartitions = 1;
    }

    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null && first) {
      logBasic("No rows found for processing, stopping transform");
      setOutputDone();
      return false;
    }

    if (row == null) {
      if (usesWriterMap()) {
        closeAllPartitionWriters();
      } else {
        closeFile();
      }
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      resolveOutputFields();
      initWriterProperties();
      data.messageType = buildSchema();
      if (meta.isPartitioning() && meta.isFilenameInField()) {
        throw new HopException("Partitioning and 'filename from field' can't be used together");
      }
      if (meta.isPartitioning()) {
        data.runToken = UUID.randomUUID().toString().substring(0, 8);
        data.partitionWriters = data.newPartitionWriterMap();
        data.clearedPartitions = new HashSet<>();
        if (meta.getWriteMode() == ParquetWriteMode.OverwriteAll) {
          clearBaseFolder();
        }
      } else if (meta.isFilenameInField()) {
        resolveFilenameField();
        data.partitionWriters = data.newPartitionWriterMap();
        data.closedFilenames = new HashSet<>();
      } else {
        openNewFile();
      }
    }

    // See if we don't need to create a new file split into parts...
    //
    if (!usesWriterMap()
        && meta.isFilenameIncludingSplitNr()
        && data.maxSplitSizeRows > 0
        && data.splitRowCount >= data.maxSplitSizeRows) {
      // Close file and start a new one...
      //
      closeFile();
      openNewFile();
    }

    // Write the row, handled by class ParquetWriteSupport
    //
    try {
      RowMetaAndData parquetRow = new RowMetaAndData(getInputRowMeta(), row);
      if (usesWriterMap()) {
        String key =
            meta.isPartitioning() ? partitionPath(getInputRowMeta(), row) : fieldFilename(row);
        ParquetOutputData.PartitionWriter partitionWriter = getPartitionWriter(key);
        partitionWriter.writer.write(parquetRow);
        partitionWriter.rowCount++;
      } else {
        data.writer.write(parquetRow);
        data.splitRowCount++;
      }
      incrementLinesOutput();
    } catch (Exception e) {
      throw new HopException("Error writing row to parquet file", e);
    }

    putRow(getInputRowMeta(), row);
    return true;
  }

  private void openNewFile() throws HopException {
    data.splitRowCount = 0;
    data.split++;

    // Calculate the filename...
    //
    data.filename = buildFilename(executionStartDate());

    try {
      FileObject fileObject = HopVfs.getFileObject(data.filename, variables);

      // See if we need to create the parent folder(s)...
      //
      if (meta.isFilenameCreatingParentFolders()) {
        FileObject parentFolder = fileObject.getParent();
        if (parentFolder != null && !parentFolder.exists()) {
          // Try to create the parent folder...
          //
          parentFolder.createFolder();
        }
      }

      data.outputStream = HopVfs.getOutputStream(data.filename, false, variables);
      data.countingStream = new CountingOutputStream(data.outputStream);
      data.outputFile = new ParquetOutputFile(data.countingStream);

      data.writer =
          new ParquetWriterBuilder(
                  data.messageType, data.outputFile, data.sourceFieldIndexes, data.outputFields)
              .withPageSize(data.pageSize)
              .withDictionaryPageSize(data.dictionaryPageSize)
              .withValidation(ParquetWriter.DEFAULT_IS_VALIDATING_ENABLED)
              .withCompressionCodec(meta.getCompressionCodec())
              .withRowGroupSize(data.rowGroupSize)
              .withWriterVersion(data.props.getWriterVersion())
              .withWriteMode(ParquetFileWriter.Mode.CREATE)
              .build();

    } catch (Exception e) {
      throw new HopException("Unable to create output file '" + data.filename + "'", e);
    }
  }

  /**
   * Sets up the Parquet properties. Both the single-file and the partitioned paths need these
   * before a writer can be built.
   */
  private void initWriterProperties() {
    ParquetProperties.WriterVersion writerVersion =
        switch (meta.getVersion()) {
          case Version1 -> ParquetProperties.WriterVersion.PARQUET_1_0;
          case Version2 -> ParquetProperties.WriterVersion.PARQUET_2_0;
        };
    data.props = ParquetProperties.builder().withWriterVersion(writerVersion).build();
  }

  /**
   * Builds the Avro schema for the resolved output fields and converts it to a Parquet schema. A
   * Parquet type selected on a field replaces the column built here. Built once and reused for
   * every split or partition file.
   */
  private MessageType buildSchema() throws HopException {
    List<IValueMeta> valueMetas = new ArrayList<>();
    for (int i = 0; i < data.outputFields.size(); i++) {
      valueMetas.add(getInputRowMeta().getValueMeta(data.sourceFieldIndexes.get(i)));
    }
    // Convert from Avro to Parquet schema, then apply a Parquet type selected on a field.
    //
    return applySelectedTypes(
        withParquetOnlyTypes(
            new AvroSchemaConverter().convert(avroSchema(data.outputFields, valueMetas))));
  }

  /**
   * The Avro record {@link #buildSchema()} converts to Parquet. Every field is a nullable union.
   * Beam Parquet output uses this schema directly and does not apply a selected Parquet type.
   */
  public static Schema avroSchema(List<ParquetField> fields, List<IValueMeta> valueMetas)
      throws HopException {
    SchemaBuilder.FieldAssembler<Schema> fieldAssembler =
        SchemaBuilder.record("ApacheHopParquetSchema").fields();
    for (int i = 0; i < fields.size(); i++) {
      fieldAssembler =
          fieldAssembler
              .name(fields.get(i).getTargetFieldName())
              .type()
              .unionOf()
              .nullType()
              .and()
              .type(avroType(valueMetas.get(i)))
              .endUnion()
              .noDefault();
    }
    return fieldAssembler.endRecord();
  }

  /**
   * Replaces columns whose field has a Parquet type. A field without one keeps the column built
   * from its Hop type.
   */
  private MessageType applySelectedTypes(MessageType messageType) throws HopException {
    List<Type> types = new ArrayList<>();
    boolean changed = false;
    for (int i = 0; i < messageType.getFieldCount(); i++) {
      Type type = messageType.getType(i);
      ParquetField field = data.outputFields.get(i);
      ParquetFieldType selected = field.parquetFieldType();
      if (selected == null) {
        types.add(type);
      } else {
        IValueMeta valueMeta = getInputRowMeta().getValueMeta(data.sourceFieldIndexes.get(i));
        types.add(selected.column(type.getName(), field, valueMeta));
        changed = true;
      }
    }
    return changed ? new MessageType(messageType.getName(), types) : messageType;
  }

  /** The largest DECIMAL precision readers such as Spark, Hive and Trino accept. */
  static final int MAX_DECIMAL_PRECISION = 38;

  /**
   * The Avro type a Hop value is written as. Class ParquetWriteSupport writes the values according
   * to the Parquet column this becomes.
   *
   * <ul>
   *   <li>A Date is an instant with millisecond precision: timestamp-millis.
   *   <li>A Timestamp keeps its sub-millisecond part: timestamp-micros, the most precise unit
   *       Spark, Hive and Trino all read.
   *   <li>A BigNumber with a length (precision) of at most 38 is a DECIMAL with the field's
   *       precision (scale). Without a length there is no precision to declare, so it is written as
   *       a string.
   *   <li>JSON and UUID are strings here: Avro has no JSON type and the Avro converter writes a
   *       UUID as a string. {@link #withParquetOnlyTypes(MessageType)} gives them their Parquet
   *       type.
   * </ul>
   */
  static Schema avroType(IValueMeta valueMeta) throws HopException {
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_DATE ->
          LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
      case IValueMeta.TYPE_TIMESTAMP ->
          LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
      case IValueMeta.TYPE_BIGNUMBER -> {
        int length = valueMeta.getLength();
        int precision = Math.max(valueMeta.getPrecision(), 0);
        if (length > 0 && length <= MAX_DECIMAL_PRECISION && precision <= length) {
          yield LogicalTypes.decimal(length, precision)
              .addToSchema(Schema.create(Schema.Type.BYTES));
        }
        yield Schema.create(Schema.Type.STRING);
      }
      case IValueMeta.TYPE_INTEGER -> Schema.create(Schema.Type.LONG);
      case IValueMeta.TYPE_NUMBER -> Schema.create(Schema.Type.DOUBLE);
      case IValueMeta.TYPE_BOOLEAN -> Schema.create(Schema.Type.BOOLEAN);
      case IValueMeta.TYPE_STRING, IValueMeta.TYPE_JSON, IValueMeta.TYPE_UUID ->
          Schema.create(Schema.Type.STRING);
      case IValueMeta.TYPE_BINARY -> Schema.create(Schema.Type.BYTES);
      default ->
          throw new HopException(
              "Writing Hop data type '"
                  + valueMeta.getTypeDesc()
                  + "' to Parquet is not supported");
    };
  }

  /**
   * Gives the columns Avro can't describe their Parquet type. Avro has no JSON type and the Avro
   * converter writes a UUID as a string, so both come out of it as plain strings:
   *
   * <ul>
   *   <li>JSON: a string annotated as JSON, so readers, Parquet Input included, see JSON.
   *   <li>UUID: the 16 bytes of the UUID annotated as UUID.
   * </ul>
   *
   * @param messageType the schema as converted from Avro
   * @return the same schema with the JSON and UUID columns retyped
   */
  private MessageType withParquetOnlyTypes(MessageType messageType) {
    Map<String, Integer> hopTypes = new HashMap<>();
    for (int i = 0; i < data.outputFields.size(); i++) {
      IValueMeta valueMeta = getInputRowMeta().getValueMeta(data.sourceFieldIndexes.get(i));
      hopTypes.put(data.outputFields.get(i).getTargetFieldName(), valueMeta.getType());
    }

    List<Type> types = new ArrayList<>();
    for (Type type : messageType.getFields()) {
      int hopType = hopTypes.getOrDefault(type.getName(), IValueMeta.TYPE_NONE);
      if (hopType == IValueMeta.TYPE_JSON) {
        types.add(
            Types.primitive(PrimitiveTypeName.BINARY, type.getRepetition())
                .as(LogicalTypeAnnotation.jsonType())
                .named(type.getName()));
      } else if (hopType == IValueMeta.TYPE_UUID) {
        types.add(
            Types.primitive(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, type.getRepetition())
                .length(16)
                .as(LogicalTypeAnnotation.uuidType())
                .named(type.getName()));
      } else {
        types.add(type);
      }
    }
    return new MessageType(messageType.getName(), types);
  }

  void resolveOutputFields() throws HopException {
    data.outputFields = new ArrayList<>();
    data.sourceFieldIndexes = new ArrayList<>();
    resolvePartitionFields();

    if (meta.getFields() == null || meta.getFields().isEmpty()) {
      IRowMeta inputRowMeta = getInputRowMeta();
      for (int i = 0; i < inputRowMeta.size(); i++) {
        if (data.partitionFieldIndexes.contains(i)) {
          // The value lives in the folder name, so it is not written into the file. This is what
          // Spark's partitionBy() does, and what a reader expects when it recovers the column from
          // the path.
          continue;
        }
        String fieldName = inputRowMeta.getValueMeta(i).getName();
        data.outputFields.add(new ParquetField(fieldName, fieldName));
        data.sourceFieldIndexes.add(i);
      }
      verifyFieldsRemain();
      return;
    }

    for (ParquetField field : meta.getFields()) {
      int index = getInputRowMeta().indexOfValue(field.getSourceFieldName());
      if (index < 0) {
        throw new HopException("Unable to find source field '" + field.getSourceFieldName() + "'");
      }
      if (data.partitionFieldIndexes.contains(index)) {
        continue;
      }
      String targetFieldName = Const.NVL(field.getTargetFieldName(), field.getSourceFieldName());
      ParquetField outputField = new ParquetField(field);
      outputField.setTargetFieldName(targetFieldName);
      data.outputFields.add(outputField);
      data.sourceFieldIndexes.add(index);
    }
    verifyFieldsRemain();
  }

  /** Resolves the configured partition field names to indexes in the incoming row. */
  private void resolvePartitionFields() throws HopException {
    data.partitionFieldIndexes = new ArrayList<>();
    if (!meta.isPartitioning()) {
      return;
    }
    for (ParquetPartitionField field : meta.getPartitionFields()) {
      String name = field.getName();
      if (name == null || name.trim().isEmpty()) {
        continue;
      }
      int index = getInputRowMeta().indexOfValue(name);
      if (index < 0) {
        throw new HopException("Unable to find partition field '" + name + "' in the input");
      }
      if (data.partitionFieldIndexes.contains(index)) {
        throw new HopException("Partition field '" + name + "' is listed more than once");
      }
      data.partitionFieldIndexes.add(index);
    }
  }

  // Finds the input field that holds the file name, throws HopException if the input has no field
  // with that name
  private void resolveFilenameField() throws HopException {
    String name = resolve(meta.getFilenameField());
    data.filenameFieldIndex = getInputRowMeta().indexOfValue(name);
    if (data.filenameFieldIndex < 0) {
      throw new HopException("Unable to find filename field '" + name + "' in the input");
    }
  }

  // Reads the file name of a row. It is the key of the writer the row is written to
  private String fieldFilename(Object[] row) throws HopException {
    String value = getInputRowMeta().getString(row, data.filenameFieldIndex);
    if (Utils.isEmpty(value)) {
      throw new HopException("The filename field is empty or null in a row");
    }
    return resolve(value);
  }

  // Completes a file name taken from a field with the Beam suffix, the compression codec extension
  // and the file extension.
  String buildFilenameFromField(String name) {
    String filename = name;
    if (data.isBeamContext()) {
      filename += "_" + getLogChannelId() + "_" + data.getBeamBundleNr();
    }
    String extension = Const.NVL(resolve(meta.getFilenameExtension()), "parquet");
    String compressionExtension = meta.getCompressionCodec().getExtension();
    return meta.isFilenameCompressionBeforeExtension()
        ? filename + compressionExtension + "." + extension
        : filename + "." + extension + compressionExtension;
  }

  private void verifyFieldsRemain() throws HopException {
    if (data.outputFields.isEmpty()) {
      throw new HopException(
          "Every output field is a partition field, which would leave nothing to write into the "
              + "Parquet files. Leave at least one non-partition field.");
    }
  }

  /** The date stamped into file names: when the pipeline started, or now if that is unknown. */
  private Date executionStartDate() {
    Date date = getPipeline().getExecutionStartDate();
    return date == null ? new Date() : date;
  }

  String buildFilename(Date date) {
    String filename = resolve(meta.getFilenameBase());
    if (meta.isFilenameIncludingDate()) {
      filename += "-" + new SimpleDateFormat("yyyyMMdd").format(date);
    }
    if (meta.isFilenameIncludingTime()) {
      filename += "-" + new SimpleDateFormat("HHmmss").format(date);
    }
    if (meta.isFilenameIncludingDateTime()) {
      filename +=
          "-" + new SimpleDateFormat(resolve(meta.getFilenameDateTimeFormat())).format(date);
    }
    if (meta.isFilenameIncludingCopyNr()) {
      filename += "-" + new DecimalFormat("00").format(getCopyNr());
    }
    if (meta.isFilenameIncludingSplitNr()) {
      filename += "-" + new DecimalFormat("0000").format(data.split);
    }
    if (data.isBeamContext()) {
      filename += "_" + getLogChannelId() + "_" + data.getBeamBundleNr();
    }
    String extension = Const.NVL(resolve(meta.getFilenameExtension()), "parquet");
    String compressionExtension = meta.getCompressionCodec().getExtension();
    if (meta.isFilenameCompressionBeforeExtension()) {
      // Spark-style: file.snappy.parquet
      filename += compressionExtension;
      filename += "." + extension;
    } else {
      // Backward compatible: file.parquet.snappy
      filename += "." + extension;
      filename += compressionExtension;
    }
    return filename;
  }

  /**
   * Builds the {@code name=value/...} folder path for a row, in the configured partition field
   * order. Nulls become {@link #DEFAULT_PARTITION_NAME} and characters that would break the path
   * are percent-escaped, both so the result can be read back by Hive and Spark.
   */
  String partitionPath(IRowMeta rowMeta, Object[] row) throws HopException {
    StringBuilder path = new StringBuilder();
    for (int i = 0; i < data.partitionFieldIndexes.size(); i++) {
      int index = data.partitionFieldIndexes.get(i);
      String value = rowMeta.getString(row, index);
      if (i > 0) {
        path.append('/');
      }
      path.append(escapePathValue(rowMeta.getValueMeta(index).getName()))
          .append('=')
          .append(
              value == null || value.isEmpty() ? DEFAULT_PARTITION_NAME : escapePathValue(value));
    }
    return path.toString();
  }

  /** Percent-escapes the characters that cannot appear in a partition folder name. */
  static String escapePathValue(String value) {
    StringBuilder escaped = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      boolean needsEscape =
          c == '%' || c == '=' || c == '/' || c == '\\' || c == ':' || c == '"' || c == '\''
              || c < 0x20 || c == 0x7f;
      if (needsEscape) {
        escaped.append('%').append(String.format("%02X", (int) c));
      } else {
        escaped.append(c);
      }
    }
    return escaped.toString();
  }

  /**
   * Returns the open writer for a partition, opening one if needed. When too many partitions are
   * open at once the least recently written one is closed first, so a wide partition key cannot run
   * the transform out of memory: every open Parquet writer buffers up to a full row group.
   */
  private ParquetOutputData.PartitionWriter getPartitionWriter(String partitionPath)
      throws HopException {
    ParquetOutputData.PartitionWriter partitionWriter = data.partitionWriters.get(partitionPath);

    if (partitionWriter != null
        && !meta.isFilenameInField()
        && meta.isFilenameIncludingSplitNr()
        && data.maxSplitSizeRows > 0
        && partitionWriter.rowCount >= data.maxSplitSizeRows) {
      // This partition's current file is full, roll over to the next part.
      closePartitionWriter(partitionPath, partitionWriter);
      data.partitionWriters.remove(partitionPath);
      partitionWriter = null;
    }

    if (partitionWriter != null) {
      return partitionWriter;
    }

    if (meta.isFilenameInField() && data.closedFilenames.contains(partitionPath)) {
      throw new HopException(
          "File '" + partitionPath + "' was already closed. Sort the input on the filename field.");
    }

    while (data.partitionWriters.size() >= data.maxOpenPartitions) {
      Iterator<Map.Entry<String, ParquetOutputData.PartitionWriter>> iterator =
          data.partitionWriters.entrySet().iterator();
      Map.Entry<String, ParquetOutputData.PartitionWriter> oldest = iterator.next();
      closePartitionWriter(oldest.getKey(), oldest.getValue());
      iterator.remove();
    }

    partitionWriter = openPartitionWriter(partitionPath);
    data.partitionWriters.put(partitionPath, partitionWriter);
    return partitionWriter;
  }

  private ParquetOutputData.PartitionWriter openPartitionWriter(String key) throws HopException {
    String filename;
    if (meta.isFilenameInField()) {
      filename = buildFilenameFromField(key);
    } else {
      String folder = partitionFolder(key);
      applyWriteMode(key, folder);
      filename = buildPartitionFilename(folder, executionStartDate());
    }
    try {
      FileObject fileObject = HopVfs.getFileObject(filename, variables);
      FileObject parentFolder = fileObject.getParent();
      boolean createParent = !meta.isFilenameInField() || meta.isFilenameCreatingParentFolders();
      if (createParent && parentFolder != null && !parentFolder.exists()) {
        // Partition folders are created regardless of the "create parent folders" option: the
        // layout is what the transform was asked to produce, not something the user typed.
        parentFolder.createFolder();
      }

      OutputStream outputStream = HopVfs.getOutputStream(filename, false, variables);
      CountingOutputStream countingStream = new CountingOutputStream(outputStream);
      ParquetOutputFile outputFile = new ParquetOutputFile(countingStream);

      ParquetWriter<RowMetaAndData> writer =
          new ParquetWriterBuilder(
                  data.messageType, outputFile, data.sourceFieldIndexes, data.outputFields)
              .withPageSize(data.pageSize)
              .withDictionaryPageSize(data.dictionaryPageSize)
              .withValidation(ParquetWriter.DEFAULT_IS_VALIDATING_ENABLED)
              .withCompressionCodec(meta.getCompressionCodec())
              .withRowGroupSize(data.rowGroupSize)
              .withWriterVersion(data.props.getWriterVersion())
              .withWriteMode(ParquetFileWriter.Mode.CREATE)
              .build();

      if (isDetailed()) {
        logDetailed("Opened partition file '" + filename + "'");
      }
      return new ParquetOutputData.PartitionWriter(
          filename, outputStream, countingStream, outputFile, writer);
    } catch (Exception e) {
      throw new HopException("Unable to create partition output file '" + filename + "'", e);
    }
  }

  /** The folder a partition's files go into: the base folder plus the partition path. */
  String partitionFolder(String partitionPath) {
    String base = resolve(meta.getFilenameBase());
    if (base.endsWith("/") || base.endsWith("\\")) {
      base = base.substring(0, base.length() - 1);
    }
    return base + "/" + toVfsPath(partitionPath);
  }

  /**
   * HopVfs resolves a path as a URI and percent-decodes it, so a {@code %2F} we wrote for a value
   * containing a separator would come back as a real folder level. Encoding our own {@code %} as
   * {@code %25} means VFS decodes it back to a literal {@code %}, leaving the Hive-style {@code
   * name=EU%2FWest} on disk for a reader to decode.
   */
  static String toVfsPath(String partitionPath) {
    return partitionPath.replace("%", "%25");
  }

  /**
   * Names a file inside a partition folder. The base name is not repeated, since the folder already
   * identifies the data; the copy number and a per-run sequence keep parallel copies and re-opened
   * partitions from colliding.
   */
  private String buildPartitionFilename(String folder, Date date) {
    StringBuilder filename = new StringBuilder(folder).append("/part");
    if (meta.isFilenameIncludingDate()) {
      filename.append('-').append(new SimpleDateFormat("yyyyMMdd").format(date));
    }
    if (meta.isFilenameIncludingTime()) {
      filename.append('-').append(new SimpleDateFormat("HHmmss").format(date));
    }
    if (meta.isFilenameIncludingDateTime()) {
      filename
          .append('-')
          .append(new SimpleDateFormat(resolve(meta.getFilenameDateTimeFormat())).format(date));
    }
    filename.append('-').append(new DecimalFormat("00").format(getCopyNr()));
    filename.append('-').append(new DecimalFormat("0000").format(data.partitionFileNr++));
    // Without something unique per run, a second run in append mode would write the same
    // part name and silently replace the first run's file.
    filename.append('-').append(data.runToken);
    if (data.isBeamContext()) {
      filename.append('_').append(getLogChannelId()).append('_').append(data.getBeamBundleNr());
    }
    String extension = Const.NVL(resolve(meta.getFilenameExtension()), "parquet");
    String compressionExtension = meta.getCompressionCodec().getExtension();
    if (meta.isFilenameCompressionBeforeExtension()) {
      filename.append(compressionExtension).append('.').append(extension);
    } else {
      filename.append('.').append(extension).append(compressionExtension);
    }
    return filename.toString();
  }

  /**
   * Applies the configured write mode the first time this run touches a partition folder. The
   * overwrite-all mode is handled once up front, before any file is opened.
   */
  private void applyWriteMode(String partitionPath, String folder) throws HopException {
    ParquetWriteMode mode = meta.getWriteMode();
    if (mode == null || mode == ParquetWriteMode.Append || mode == ParquetWriteMode.OverwriteAll) {
      return;
    }
    if (data.clearedPartitions.contains(partitionPath)) {
      // Already dealt with; a re-opened partition must not wipe what this run just wrote.
      return;
    }
    data.clearedPartitions.add(partitionPath);

    try {
      FileObject folderObject = HopVfs.getFileObject(folder, variables);
      if (!folderObject.exists()) {
        return;
      }
      if (mode == ParquetWriteMode.FailIfExists) {
        throw new HopException("Partition folder '" + folder + "' already exists");
      }
      // OverwritePartitions
      int deleted = folderObject.delete(Selectors.EXCLUDE_SELF);
      if (isDetailed()) {
        logDetailed("Emptied partition folder '" + folder + "', removed " + deleted + " file(s)");
      }
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to apply write mode to partition folder '" + folder + "'", e);
    }
  }

  /** Empties the base folder once, for the overwrite-all mode. */
  private void clearBaseFolder() throws HopException {
    if (data.baseFolderCleared) {
      return;
    }
    data.baseFolderCleared = true;
    String base = partitionFolder("");
    try {
      FileObject folderObject = HopVfs.getFileObject(base, variables);
      if (folderObject.exists()) {
        int deleted = folderObject.delete(Selectors.EXCLUDE_SELF);
        logBasic("Emptied output folder '" + base + "', removed " + deleted + " file(s)");
      }
    } catch (Exception e) {
      throw new HopException("Unable to empty output folder '" + base + "'", e);
    }
  }

  private void closeAllPartitionWriters() throws HopException {
    if (data.partitionWriters == null) {
      return;
    }
    // Copy first: closing reports lineage, and the map must not be mutated while iterating.
    List<Map.Entry<String, ParquetOutputData.PartitionWriter>> open =
        new ArrayList<>(data.partitionWriters.entrySet());
    data.partitionWriters.clear();
    HopException firstFailure = null;
    for (Map.Entry<String, ParquetOutputData.PartitionWriter> entry : open) {
      try {
        closePartitionWriter(entry.getKey(), entry.getValue());
      } catch (HopException e) {
        // Keep closing the rest so no file is left half-written, then report the first failure.
        if (firstFailure == null) {
          firstFailure = e;
        }
      }
    }
    if (firstFailure != null) {
      throw firstFailure;
    }
  }

  private void closePartitionWriter(
      String partitionPath, ParquetOutputData.PartitionWriter partitionWriter) throws HopException {
    if (meta.isFilenameInField()) {
      data.closedFilenames.add(partitionPath);
    }
    try {
      closeWriter(partitionWriter.writer, partitionWriter.countingStream, partitionWriter.filename);
    } catch (Exception e) {
      throw new HopException(
          "Error closing file "
              + partitionWriter.filename
              + " for partition '"
              + partitionPath
              + "'",
          e);
    }
  }

  private void closeFile() throws HopException {
    if (data.writer == null) {
      // Nothing was opened, or the file was already closed at the end of the stream.
      return;
    }
    try {
      closeWriter(data.writer, data.countingStream, data.filename);
    } catch (Exception e) {
      throw new HopException("Error closing file " + data.filename, e);
    } finally {
      data.writer = null;
    }
  }

  /**
   * Finishes a file: writes the footer, accounts for the bytes, reports the file to lineage and
   * logs what the file ended up looking like. The footer size is what a reader such as Dremio
   * checks first, and it is driven by the number of row groups, so both are logged.
   */
  private void closeWriter(
      ParquetWriter<RowMetaAndData> writer, CountingOutputStream countingStream, String filename)
      throws IOException {
    writer.close();
    if (countingStream == null) {
      return;
    }
    long written = countingStream.getCount();
    addDataVolumeOut(written);
    if (isDetailed() && writer.getFooter() != null) {
      logDetailed(
          BaseMessages.getString(
              PKG,
              "ParquetOutput.Log.FileClosed",
              filename,
              String.format(Locale.ROOT, "%,d", written),
              ParquetFileStats.of(writer.getFooter(), written).toString()));
    }
    if (!data.isBeamContext()
        && written > 0
        && filename != null
        && LineageSinkRoutes.isEnabled(this)) {
      try {
        FileObject outFile = HopVfs.getFileObject(filename, variables);
        LineageFileIoEmitter.emitTransformFileIo(
            this, FileIoOperation.WRITE, null, outFile, written, true, null);
      } catch (Exception ignored) {
        // optional lineage
      }
    }
  }

  @Override
  public void batchComplete() throws HopException {
    if (!data.isBeamContext()) {
      if (usesWriterMap()) {
        closeAllPartitionWriters();
      } else {
        closeFile();
      }
    }
  }

  @Override
  public void startBundle() throws HopException {
    if (!first && !usesWriterMap()) {
      openNewFile();
    }
  }

  @Override
  public void finishBundle() throws HopException {
    if (usesWriterMap()) {
      closeAllPartitionWriters();
      if (data.isBeamContext() && data.closedFilenames != null) {
        data.closedFilenames.clear();
      }
    } else {
      closeFile();
    }
  }
}
