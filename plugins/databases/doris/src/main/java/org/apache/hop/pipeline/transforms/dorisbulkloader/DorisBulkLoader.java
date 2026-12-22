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
 *
 */

package org.apache.hop.pipeline.transforms.dorisbulkloader;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class DorisBulkLoader extends BaseTransform<DorisBulkLoaderMeta, DorisBulkLoaderData> {
  private static final Class<?> PKG = DorisBulkLoaderMeta.class;

  public DorisBulkLoader(
      TransformMeta transformMeta,
      DorisBulkLoaderMeta meta,
      DorisBulkLoaderData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    ExecutionAttributes.merge(
        this,
        java.util.Map.of(
            "hop.database_component.buffer_size_bytes", (long) meta.getBufferSize(),
            "hop.database_component.buffer_count", (long) meta.getBufferCount()));
    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // Get row from input rowset & set row busy!

    try {
      if (r == null) {
        // no more input to be expected...
        setOutputDone();

        processStreamLoad(null, first);

        return false;
      }

      if (first) {
        data.inputRowMeta = getInputRowMeta();
        data.setIndexOfBodyField(resolve(meta.getDataField()));
      }

      String rowString =
          Const.NVL(data.inputRowMeta.getString(r, data.getIndexOfBodyField()), null);
      if (isDebug()) {
        logDebug(BaseMessages.getString(PKG, "DorisBulkLoader.Log.StreamLoadRowValue", rowString));
      }

      // write row into buffer and call doris stream load http api
      processStreamLoad(rowString, first);

      if (checkFeedback(getLinesRead()) && isDetailed()) {
        logDetailed(
            BaseMessages.getString(PKG, "DorisBulkLoader.Log.LineNumber") + " : " + getLinesRead());
      }

      putRow(getInputRowMeta(), r);

      if (first) {
        first = false;
      }

      return true;

    } catch (Exception e) {
      boolean sendToErrorRow = false;
      String errorMessage = null;
      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
      } else {
        logError(
            BaseMessages.getString(PKG, "DorisBulkLoader.ErrorInTransformRunning")
                + e.getMessage());
        setErrors(1);
        logError(Const.getStackTracker(e));
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }

      if (sendToErrorRow) {
        // Simply add this row to the error row
        putError(
            getInputRowMeta(),
            r,
            1,
            errorMessage,
            null,
            BaseMessages.getString(PKG, "DorisBulkLoader.ErrorCode"));
      }
    }
    return true;
  }

  /**
   * process stream load row
   *
   * @param streamLoadRow the row will be load into doris
   * @param first true then current processed row is the first row
   * @throws org.apache.hop.pipeline.transforms.dorisbulkloader.DorisStreamLoadException
   */
  public void processStreamLoad(String streamLoadRow, boolean first)
      throws DorisStreamLoadException {
    try {
      if (streamLoadRow == null) {
        if (!first) {
          // stop to load buffer data into doris by http api. A completed batch may have loaded
          // them all already.
          if (data.dorisStreamLoad.hasRecords()) {
            loadBuffer();
          }
          // close doris http client. A batch completed after the end of the input, as native Spark
          // does, then has nothing left to load.
          data.dorisStreamLoad.close();
          data.dorisStreamLoad = null;
        }

        return;
      }

      if (first) {
        // init doris stream load
        initStreamLoad();

        data.dorisStreamLoad.startWritingIntoBuffer();
      }

      byte[] record = streamLoadRow.getBytes(StandardCharsets.UTF_8);
      // test if could write into stream load buffer
      if (data.dorisStreamLoad.canWrite(record.length)) {
        data.dorisStreamLoad.writeRecord(record);
      } else {
        // stream load current buffer data into doris, and then write data into buffer again
        loadBuffer();
        data.dorisStreamLoad.startWritingIntoBuffer();
        if (data.dorisStreamLoad.canWrite(record.length)) {
          data.dorisStreamLoad.writeRecord(record);
        } else {
          throw new DorisStreamLoadException(
              BaseMessages.getString(PKG, "DorisBulkLoader.Log.ExceedBufferLimit", streamLoadRow));
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new DorisStreamLoadException(e);
    } catch (Exception e) {
      if (e instanceof DorisStreamLoadException dorisStreamLoadException) {
        throw dorisStreamLoadException;
      } else {
        throw new DorisStreamLoadException(e);
      }
    }
  }

  /**
   * Loads the records that wait in the buffer when a batch of rows is complete, such as at the end
   * of a Beam bundle: the next rows may never come.
   */
  @Override
  public void batchComplete() throws HopException {
    if (data.dorisStreamLoad == null || !data.dorisStreamLoad.hasRecords()) {
      return;
    }
    try {
      loadBuffer();
      data.dorisStreamLoad.startWritingIntoBuffer();
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "DorisBulkLoader.ErrorInTransformRunning"), e);
    }
  }

  /** Ends the buffer, loads its records into Doris in one stream load and counts them. */
  private void loadBuffer() throws Exception {
    data.dorisStreamLoad.endWritingIntoBuffer();
    ResponseContent responseContent = data.dorisStreamLoad.executeDorisStreamLoad();
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG, "DorisBulkLoader.Log.StreamLoadResult", responseContent.toString()));
    }
    // Set Real Rows Loaded and Rejected
    updateLoadedRows(responseContent);
  }

  /**
   * Update Stats on Output/Rejected Rows
   *
   * @param responseContent
   */
  private void updateLoadedRows(ResponseContent responseContent) throws DorisStreamLoadException {

    if (!responseContent.getStatus().equalsIgnoreCase("Success")) {
      setErrors(getLinesWritten() - getLinesOutput());
      throw new DorisStreamLoadException(
          responseContent.getStatus() + " - " + responseContent.getMessage());
    }
    // Set Real Rows Loaded and Rejected
    setLinesOutput(getLinesOutput() + responseContent.getNumberLoadedRows());
    setLinesRejected(
        getLinesRejected()
            + responseContent.getNumberTotalRows()
            - responseContent.getNumberLoadedRows());
  }

  /**
   * init stream load
   *
   * @throws IOException
   */
  private void initStreamLoad() throws HopException {
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG,
              "DorisBulkLoader.Log.StreamLoadParameter",
              XmlMetadataUtil.serializeObjectToXml(meta)));
    }

    StreamLoadProperty streamLoadProperty = new StreamLoadProperty();
    streamLoadProperty.setFeHost(resolve(meta.getFeHost()));
    streamLoadProperty.setFeHttpPort(resolve(meta.getFeHttpPort()));
    streamLoadProperty.setDatabaseName(resolve(meta.getDatabaseName()));
    streamLoadProperty.setTableName(resolve(meta.getTableName()));
    streamLoadProperty.setLoginUser(resolve(meta.getLoginUser()));
    Map<String, String> httpHeaders = new HashMap<>();
    httpHeaders.put(LoadConstants.FORMAT_KEY, resolve(meta.getFormat()));
    httpHeaders.put(LoadConstants.LINE_DELIMITER_KEY, resolve(meta.getLineDelimiter()));
    httpHeaders.put(LoadConstants.FIELD_DELIMITER_KEY, resolve(meta.getColumnDelimiter()));
    List<DorisHeader> headers = meta.getHeaders();
    for (DorisHeader header : headers) {
      httpHeaders.put(header.getName(), header.getValue());
    }

    streamLoadProperty.setHttpHeaders(httpHeaders);
    streamLoadProperty.setBufferSize(meta.getBufferSize());
    streamLoadProperty.setBufferCount(meta.getBufferCount());
    streamLoadProperty.setLoginPassword(resolve(meta.getLoginPassword()));

    data.dorisStreamLoad = new DorisStreamLoad(streamLoadProperty);
  }
}
