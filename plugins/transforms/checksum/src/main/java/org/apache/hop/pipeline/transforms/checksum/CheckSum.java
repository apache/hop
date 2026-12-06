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

package org.apache.hop.pipeline.transforms.checksum;

import java.io.ByteArrayOutputStream;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.Adler32;
import java.util.zip.CRC32;
import org.apache.commons.codec.binary.Hex;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Caculate a checksum for each row. */
public class CheckSum extends BaseTransform<CheckSumMeta, CheckSumData> {

  private static final Class<?> PKG = CheckSumMeta.class;

  public CheckSum(
      TransformMeta transformMeta,
      CheckSumMeta meta,
      CheckSumData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // get row, set busy!
    if (r == null) {
      // no more input to be expected...
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      data.outputRowMeta = getInputRowMeta().clone();
      data.nrInfields = data.outputRowMeta.size();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      if (meta.getFields().isEmpty()) {
        data.fieldnrs = new int[r.length];
        for (int i = 0; i < r.length; i++) {
          data.fieldnrs[i] = i;
        }
      } else {
        data.fieldnrs = new int[meta.getFields().size()];

        for (int i = 0; i < meta.getFields().size(); i++) {
          Field field = meta.getFields().get(i);
          data.fieldnrs[i] = getInputRowMeta().indexOfValue(field.getName());
          if (data.fieldnrs[i] < 0) {
            logError(BaseMessages.getString(PKG, "CheckSum.Log.CanNotFindField", field.getName()));
            throw new HopException(
                BaseMessages.getString(PKG, "CheckSum.Log.CanNotFindField", field.getName()));
          }
        }
      }
      data.fieldnr = data.fieldnrs.length;

      data.separator = Const.NVL(resolve(meta.getSeparator()), "");
      data.prefix = Const.NVL(resolve(meta.getPrefix()), "");
      data.suffix = Const.NVL(resolve(meta.getSuffix()), "");

      try {
        if (meta.getCheckSumType() != null && meta.getCheckSumType().isDigest()) {
          data.digest = MessageDigest.getInstance(meta.getCheckSumType().getCode());
        }
      } catch (Exception e) {
        throw new HopException(BaseMessages.getString(PKG, "CheckSum.Error.Digest"), e);
      }
    } // end if first

    Object[] outputRowData = null;

    try {
      if (meta.getCheckSumType() != null && meta.getCheckSumType().isIntegerResult()) {
        // get checksum
        Long checksum = calculCheckSum(r);
        outputRowData = RowDataUtil.addValueData(r, data.nrInfields, checksum);
      } else {
        // get checksum
        byte[] o = createCheckSum(r);

        outputRowData =
            switch (meta.getResultType()) {
              case BINARY -> RowDataUtil.addValueData(r, data.nrInfields, o);
              case HEXADECIMAL -> {
                String hex = (o == null) ? null : Hex.encodeHexString(o);
                yield RowDataUtil.addValueData(r, data.nrInfields, hex);
              }
              default -> {
                String str = (o == null) ? null : getStringFromBytes(o);
                yield RowDataUtil.addValueData(r, data.nrInfields, str);
              }
            };
      }

      if (checkFeedback(getLinesRead()) && isDetailed()) {
        logDetailed(
            BaseMessages.getString(PKG, "CheckSum.Log.LineNumber", Long.toString(getLinesRead())));
      }

      // add new values to the row.
      putRow(data.outputRowMeta, outputRowData);
    } catch (Exception e) {
      boolean sendToErrorRow = false;
      String errorMessage = null;

      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
      } else {
        logError(BaseMessages.getString(PKG, "CheckSum.ErrorInTransformRunning") + e.getMessage());
        setErrors(1);
        stopAll();
        // signal end to receiver(s)
        setOutputDone();
        return false;
      }
      if (sendToErrorRow) {
        // Simply add this row to the error row
        putError(getInputRowMeta(), r, 1, errorMessage, meta.getResultFieldName(), "CheckSum001");
      }
    }
    return true;
  }

  private byte[] createCheckSum(Object[] r) throws Exception {
    byte[] byteArray = buildCheckSumInputBytes(r);

    // Return null when all input values are null.
    if (byteArray == null) {
      return null;
    }

    // Updates the digest using the specified array of bytes
    data.digest.update(byteArray);

    // Completes the hash computation by performing final operations such as padding
    // After digest has been called, the MessageDigest object is reset to its initialized state

    return data.digest.digest();
  }

  private byte[] buildCheckSumInputBytes(Object[] r) throws Exception {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    if (!appendCheckSumContent(baos, r)) {
      return null;
    }
    return baos.toByteArray();
  }

  private boolean appendCheckSumContent(ByteArrayOutputStream baos, Object[] r) throws Exception {
    boolean valueAdded = false;
    boolean fieldValueAdded = false;

    if (!Utils.isEmpty(data.prefix)) {
      baos.write(data.prefix.getBytes());
      valueAdded = true;
    }

    // Loop through fields
    for (int i = 0; i < data.fieldnr; i++) {
      IValueMeta valueMeta = getInputRowMeta().getValueMeta(data.fieldnrs[i]);
      byte[] fieldBytes = null;
      if (valueMeta.isBinary()) {
        fieldBytes = getInputRowMeta().getBinary(r, data.fieldnrs[i]);
      } else {
        Object value = valueMeta.getNativeDataType(r[data.fieldnrs[i]]);
        if (value != null) {
          fieldBytes = value.toString().getBytes();
        }
      }
      if (fieldBytes != null) {
        if (fieldValueAdded && !Utils.isEmpty(data.separator)) {
          baos.write(data.separator.getBytes());
        }
        baos.write(fieldBytes);
        fieldValueAdded = true;
        valueAdded = true;
      }
    }

    if (!Utils.isEmpty(data.suffix)) {
      baos.write(data.suffix.getBytes());
      valueAdded = true;
    }

    return valueAdded;
  }

  private static String getStringFromBytes(byte[] bytes) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < bytes.length; i++) {
      byte b = bytes[i];
      sb.append(0x00FF & b);
      if (i + 1 < bytes.length) {
        sb.append("-");
      }
    }
    return sb.toString();
  }

  private Long calculCheckSum(Object[] r) throws Exception {
    if (meta.getCheckSumType() == CheckSumMeta.CheckSumType.HASHCODE) {
      return calculateHashCode(r);
    }

    Long retval;
    byte[] byteArray = buildCheckSumInputBytes(r);

    // Return null when all input values are null.
    if (byteArray == null) {
      return null;
    }

    if (meta.getCheckSumType() == CheckSumMeta.CheckSumType.CRC32) {
      CRC32 crc32 = new CRC32();
      crc32.update(byteArray);
      retval = crc32.getValue();
    } else {
      Adler32 adler32 = new Adler32();
      adler32.update(byteArray);
      retval = adler32.getValue();
    }

    return retval;
  }

  /** Native field values, including nulls. Prefix, separator and suffix are not included. */
  private Long calculateHashCode(Object[] r) throws HopValueException {
    RowMeta hashRowMeta = new RowMeta();
    Object[] hashRow = new Object[data.fieldnr];
    for (int i = 0; i < data.fieldnr; i++) {
      hashRowMeta.addValueMeta(getInputRowMeta().getValueMeta(data.fieldnrs[i]));
      hashRow[i] = r[data.fieldnrs[i]];
    }
    return (long) hashRowMeta.hashCode(hashRow);
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    if (meta.getCheckSumType() != null) {
      attributes.put("hop.transform.checksum.algorithm", meta.getCheckSumType().getCode());
    }
    if (meta.getResultType() != null) {
      attributes.put("hop.transform.checksum.result_type", meta.getResultType().getCode());
    }
    attributes.put(
        "hop.transform.checksum.configured_field_count",
        (long) (meta.getFields() == null ? 0 : meta.getFields().size()));
    attributes.put(
        "hop.transform.checksum.all_fields",
        meta.getFields() == null || meta.getFields().isEmpty());
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);
    if (super.init()) {
      if (Utils.isEmpty(meta.getResultFieldName())) {
        logError(BaseMessages.getString(PKG, "CheckSum.Error.ResultFieldMissing"));
        return false;
      }

      return true;
    }
    return false;
  }
}
