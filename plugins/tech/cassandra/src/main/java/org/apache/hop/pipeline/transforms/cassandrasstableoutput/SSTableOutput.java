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
 *
 */
package org.apache.hop.pipeline.transforms.cassandrasstableoutput;

import java.util.HashMap;
import java.util.Map;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.provider.local.LocalFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.cassandrasstableoutput.writer.AbstractSSTableWriter;
import org.apache.hop.pipeline.transforms.cassandrasstableoutput.writer.SSTableWriterBuilder;

/** Output transform for writing Cassandra SSTables (sorted-string tables). */
public class SSTableOutput extends BaseTransform<SSTableOutputMeta, SSTableOutputData> {
  /** The number of rows seen so far for this batch */
  protected int rowsSeen;

  /** Writes the SSTable output */
  protected AbstractSSTableWriter writer;

  /** Used to determine input fields */
  protected IRowMeta inputMetadata;

  /** List of field names (optimization) */
  private String[] fieldNames;

  /** List of field indices (optimization) */
  private int[] fieldValueIndices;

  public SSTableOutput(
      TransformMeta transformMeta,
      SSTableOutputMeta meta,
      SSTableOutputData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {

    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  private void initialize() throws Exception {
    first = false;
    rowsSeen = 0;
    inputMetadata = getInputRowMeta();

    String yamlPath = resolve(getMeta().getYamlPath());
    String directory = resolve(getMeta().getDirectory());
    String keyspace = resolve(getMeta().getCassandraKeyspace());
    String table = resolve(getMeta().getTable());
    String keyField = resolve(getMeta().getKeyField());
    String bufferSize = resolve(getMeta().getBufferSize());

    if (Utils.isEmpty(yamlPath)) {
      throw new Exception(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.NoPathToYAML"));
    }
    if (isBasic()) {
      logBasic(
          BaseMessages.getString(
              SSTableOutputMeta.PKG, "SSTableOutput.Message.YAMLPath", yamlPath));
    }

    String outputDir = getLocalOutputDirectory(directory);

    if (Utils.isEmpty(table)) {
      throw new HopException(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.NoTableSpecified"));
    }

    if (Utils.isEmpty(keyField)) {
      throw new HopException(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.NoKeySpecified"));
    }

    // what are the fields? where are they?
    fieldNames = inputMetadata.getFieldNames();
    fieldValueIndices = new int[fieldNames.length];
    for (int i = 0; i < fieldNames.length; i++) {
      fieldValueIndices[i] = inputMetadata.indexOfValue(fieldNames[i]);
    }
    // create/init writer
    if (writer != null) {
      writer.close();
    }

    SSTableWriterBuilder builder =
        new SSTableWriterBuilder()
            .withConfig(yamlPath)
            .withDirectory(outputDir)
            .withKeyspace(keyspace)
            .withTable(table)
            .withRowMeta(getInputRowMeta())
            .withPrimaryKey(keyField)
            .withCqlVersion(3);
    try {
      builder.withBufferSize(Integer.parseInt(bufferSize));
    } catch (NumberFormatException nfe) {
      logBasic(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Message.DefaultBufferSize"));
    }

    writer = builder.build();
    try {
      writer.init();
    } catch (Exception e) {
      throw new HopRuntimeException(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.InvalidConfig"), e);
    }
  }

  /**
   * Resolves the output directory to a local folder and creates it when it does not exist. The
   * Cassandra SSTable writer only writes to the local file system, so the directory can be a plain
   * path or a file:// URI. An empty directory means the system temporary folder.
   *
   * @param directory the resolved directory from the transform settings
   * @return the local path of the output folder
   * @throws HopException when the directory is not on the local file system or cannot be created
   */
  String getLocalOutputDirectory(String directory) throws HopException {
    String folder = Utils.isEmpty(directory) ? System.getProperty("java.io.tmpdir") : directory;
    try {
      FileObject fileObject = HopVfs.getFileObject(folder, this);
      if (!(fileObject instanceof LocalFile)) {
        throw new HopException(
            BaseMessages.getString(
                SSTableOutputMeta.PKG, "SSTableOutput.Error.OutputDirNotLocal", folder));
      }
      if (!fileObject.exists()) {
        fileObject.createFolder();
      }
      if (!fileObject.isFolder()) {
        throw new HopException(
            BaseMessages.getString(
                SSTableOutputMeta.PKG, "SSTableOutput.Error.OutputDirDoesntExist"));
      }
      return HopVfs.getFilename(fileObject);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.OutputDirDoesntExist"),
          e);
    }
  }

  @Override
  public boolean processRow() throws HopException {
    // still processing?
    if (isStopped()) {
      return false;
    }

    Object[] r = getRow();

    if (r == null) {
      // no more input: close the writer, which flushes the last rows to disk
      setOutputDone();
      finishWriter();
      return false;
    }

    if (first) {
      try {
        initialize();
      } catch (Exception e) {
        throw new HopException(
            BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.WriterInitFailed"),
            e);
      }
    }

    try {
      // create record
      Map<String, Object> record = new HashMap<>();
      for (int i = 0; i < fieldNames.length; i++) {
        Object value = r[fieldValueIndices[i]];
        if (value == null || "".equals(value)) {
          continue;
        }
        record.put(fieldNames[i], value);
      }
      // write it
      writer.processRow(record);
      incrementLinesWritten();
    } catch (Exception e) {
      logError(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.FailedToProcessRow"),
          e);
      // single error row - found it!
      putError(getInputRowMeta(), r, 1L, e.getMessage(), null, "ERR_SSTABLE_OUTPUT_01");
      incrementLinesRejected();
    }

    // error will occur after adding it
    return true;
  }

  @Override
  public void setStopped(boolean stopped) {
    super.setStopped(stopped);
    if (stopped) {
      closeWriter();
    }
  }

  /**
   * Closes the writer after the last row. The writer flushes rows to disk in a background thread,
   * so a write error can first show up here: fail the transform instead of only logging it.
   *
   * @throws HopException when the writer cannot write or close the SSTables
   */
  void finishWriter() throws HopException {
    if (writer == null) {
      return;
    }
    try {
      writer.close();
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(SSTableOutputMeta.PKG, "SSTableOutput.Error.FailedToCloseWriter"),
          e);
    } finally {
      writer = null;
    }
  }

  public void closeWriter() {
    if (writer != null) {
      try {
        writer.close();
        writer = null;
      } catch (Exception e) {
        // YUM!!
        logError(
            BaseMessages.getString(
                SSTableOutputMeta.PKG, "SSTableOutput.Error.FailedToCloseWriter"),
            e);
      }
    }
  }
}
