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

package org.apache.hop.pipeline.transforms.mergerows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRowException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;

/**
 * Merge rows from 2 sorted streams to detect changes. Use this as feed for a dimension in case you
 * have no time stamps in your source system. Optionally aligns mismatched input layouts before
 * comparing.
 */
public class MergeRows extends BaseTransform<MergeRowsMeta, MergeRowsData> {
  private static final Class<?> PKG = MergeRowsMeta.class;

  static final String VALUE_IDENTICAL = "identical";
  static final String VALUE_CHANGED = "changed";
  static final String VALUE_NEW = "new";
  static final String VALUE_DELETED = "deleted";

  public MergeRows(
      TransformMeta transformMeta,
      MergeRowsMeta meta,
      MergeRowsData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    if (first) {
      first = false;

      List<IStream> infoStreams = meta.getTransformIOMeta().getInfoStreams();

      data.oneRowSet = findInputRowSet(infoStreams.get(0).getTransformName());
      data.twoRowSet = findInputRowSet(infoStreams.get(1).getTransformName());

      data.referenceRowMeta = data.oneRowSet.getRowMeta();
      if (data.referenceRowMeta == null) {
        data.referenceRowMeta =
            getPipelineMeta().getTransformFields(this, meta.getReferenceTransform());
      }
      data.compareRowMeta = data.twoRowSet.getRowMeta();
      if (data.compareRowMeta == null) {
        data.compareRowMeta =
            getPipelineMeta().getTransformFields(this, meta.getCompareTransform());
      }

      if (meta.isAlignInputLayouts()) {
        data.schemaMapping =
            MergeRowsAlignment.buildSchemaMapping(data.referenceRowMeta, data.compareRowMeta);
        data.oneRowMeta = data.schemaMapping.getOutputRowMeta();
        data.twoRowMeta = data.oneRowMeta;
      } else {
        try {
          checkInputLayoutValid(data.referenceRowMeta, data.compareRowMeta);
        } catch (HopRowException e) {
          throw new HopException(
              BaseMessages.getString(PKG, "MergeRows.Exception.InvalidLayoutDetected"), e);
        }
        data.oneRowMeta = data.referenceRowMeta;
        data.twoRowMeta = data.compareRowMeta;
      }

      data.one = getAlignedRow(0, data.oneRowSet);
      data.two = getAlignedRow(1, data.twoRowSet);

      IRowMeta keyLookupMeta = data.oneRowMeta;
      if (data.one != null || data.two != null) {
        data.keyNrs = new int[meta.getKeyFields().size()];
        for (int i = 0; i < data.keyNrs.length; i++) {
          data.keyNrs[i] = keyLookupMeta.indexOfValue(meta.getKeyFields().get(i));
          if (data.keyNrs[i] < 0) {
            String message =
                BaseMessages.getString(
                    PKG,
                    meta.isAlignInputLayouts()
                        ? "MergeRows.Exception.UnableToFindFieldInAlignedStream"
                        : "MergeRows.Exception.UnableToFindFieldInReferenceStream",
                    meta.getKeyFields().get(i));
            logError(message);
            throw new HopTransformException(message);
          }
        }
      }

      if (data.one != null || data.two != null) {
        data.valueNrs = new int[meta.getValueFields().size()];
        for (int i = 0; i < data.valueNrs.length; i++) {
          data.valueNrs[i] = keyLookupMeta.indexOfValue(meta.getValueFields().get(i));
          if (data.valueNrs[i] < 0) {
            String message =
                BaseMessages.getString(
                    PKG,
                    meta.isAlignInputLayouts()
                        ? "MergeRows.Exception.UnableToFindFieldInAlignedStream"
                        : "MergeRows.Exception.UnableToFindFieldInReferenceStream",
                    meta.getValueFields().get(i));
            logError(message);
            throw new HopTransformException(message);
          }
        }
      }

      // Passthrough indexes use the original (unaligned) row metas.
      data.passThroughIndexes = new ArrayList<>();
      for (PassThroughField field : meta.getPassThroughFields()) {
        int index;
        if (field.isReferenceField()) {
          index = data.referenceRowMeta.indexOfValue(field.getSourceField());
          if (index < 0) {
            throw new HopTransformException(
                "Unable to find passthrough field '"
                    + field.getSourceField()
                    + "' from reference transform "
                    + meta.getReferenceTransform());
          }
        } else {
          index = data.compareRowMeta.indexOfValue(field.getSourceField());
          if (index < 0) {
            throw new HopTransformException(
                "Unable to find passthrough field '"
                    + field.getSourceField()
                    + "' from compare transform "
                    + meta.getCompareTransform());
          }
        }
        data.passThroughIndexes.add(index);
      }
    }

    if (isRowLevel()) {
      logRowlevel(
          BaseMessages.getString(PKG, "MergeRows.Log.DataInfo", Arrays.toString(data.one) + "")
              + Arrays.toString(data.two));
    }

    if (data.one == null && data.two == null) {
      setOutputDone();
      return false;
    }

    if (data.outputRowMeta == null) {
      data.outputRowMeta = new RowMeta();
      meta.getFields(
          data.outputRowMeta,
          getTransformName(),
          new IRowMeta[] {data.referenceRowMeta, data.compareRowMeta},
          null,
          this,
          metadataProvider);
    }

    Object[] outputRow;
    String flagField;
    String differenceJson = "{\"changes\":[]}";
    boolean getDifference = StringUtils.isNotEmpty(meta.getDiffJsonField());

    copyOneTwo();

    if (data.one == null && data.two != null) {
      outputRow = data.two;
      flagField = VALUE_NEW;
      data.two = getAlignedRow(1, data.twoRowSet);

    } else if (data.one != null && data.two == null) {
      outputRow = data.one;
      flagField = VALUE_DELETED;
      data.one = getAlignedRow(0, data.oneRowSet);

    } else {
      int compare = data.oneRowMeta.compare(data.one, data.two, data.keyNrs);
      if (compare == 0) {
        int compareValues = 0;
        if (getDifference) {
          JSONObject j = new JSONObject();
          JSONArray jChanges = new JSONArray();
          j.put("changes", jChanges);
          for (int valueNr : data.valueNrs) {
            IValueMeta valueMeta = data.oneRowMeta.getValueMeta(valueNr);
            Object refData = data.one[valueNr];
            Object cmpData = data.two[valueNr];
            int compareValue = valueMeta.compare(refData, cmpData);
            if (compareValue != 0) {
              JSONObject jChange = new JSONObject();
              jChanges.add(jChange);
              JSONObject jField = new JSONObject();
              jChange.put(valueMeta.getName(), jField);
              jField.put("from", refData);
              jField.put("to", cmpData);
              compareValues = compareValue;
            }
            if (compareValues != 0) {
              differenceJson = j.toJSONString();
            }
          }
        } else {
          compareValues = data.oneRowMeta.compare(data.one, data.two, data.valueNrs);
        }

        if (compareValues == 0) {
          outputRow = data.two;
          flagField = VALUE_IDENTICAL;
        } else {
          outputRow = data.two;
          flagField = VALUE_CHANGED;
        }

        data.one = getAlignedRow(0, data.oneRowSet);
        data.two = getAlignedRow(1, data.twoRowSet);
      } else {
        if (compare < 0) {
          outputRow = data.one;
          flagField = VALUE_DELETED;
          data.one = getAlignedRow(0, data.oneRowSet);
        } else {
          outputRow = data.two;
          flagField = VALUE_NEW;
          data.two = getAlignedRow(1, data.twoRowSet);
        }
      }
    }

    int extraPassthroughFields = meta.getPassThroughFields().size();

    outputRow = RowDataUtil.resizeArray(outputRow, data.outputRowMeta.size());
    int tailIndex = data.outputRowMeta.size() - 2 - extraPassthroughFields;
    if (getDifference && differenceJson != null) {
      outputRow[tailIndex++] = differenceJson;
    } else {
      tailIndex++;
    }
    outputRow[tailIndex++] = flagField;

    for (int i = 0; i < extraPassthroughFields; i++) {
      int sourceIndex = data.passThroughIndexes.get(i);
      PassThroughField field = meta.getPassThroughFields().get(i);
      if (field.isReferenceField()) {
        if (data.oneCopy != null && !VALUE_NEW.equals(flagField)) {
          outputRow[tailIndex] = data.oneCopy[sourceIndex];
        }
      } else {
        if (data.twoCopy != null && !VALUE_DELETED.equals(flagField)) {
          outputRow[tailIndex] = data.twoCopy[sourceIndex];
        }
      }
      tailIndex++;
    }

    putRow(data.outputRowMeta, outputRow);

    if (checkFeedback(getLinesRead()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "MergeRows.LineNumber") + getLinesRead());
    }

    return true;
  }

  private Object[] getAlignedRow(int streamIndex, org.apache.hop.core.IRowSet rowSet)
      throws HopTransformException {
    Object[] row = getRowFrom(rowSet);
    if (streamIndex == 0) {
      data.oneOriginal = row;
    } else {
      data.twoOriginal = row;
    }
    if (row == null || data.schemaMapping == null) {
      return row;
    }
    return data.schemaMapping.mapRow(streamIndex, row);
  }

  private void copyOneTwo() throws HopValueException {
    data.oneCopy = null;
    data.twoCopy = null;

    if (meta.getPassThroughFields().isEmpty()) {
      return;
    }
    if (data.oneOriginal != null) {
      data.oneCopy = data.referenceRowMeta.cloneRow(data.oneOriginal);
    }
    if (data.twoOriginal != null) {
      data.twoCopy = data.compareRowMeta.cloneRow(data.twoOriginal);
    }
  }

  /**
   * @see ITransform#init
   */
  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put(
        "hop.merge.key_field_count",
        (long) (meta.getKeyFields() == null ? 0 : meta.getKeyFields().size()));
    attributes.put(
        "hop.merge.value_field_count",
        (long) (meta.getValueFields() == null ? 0 : meta.getValueFields().size()));
    attributes.put(
        "hop.merge.passthrough_field_count",
        (long) (meta.getPassThroughFields() == null ? 0 : meta.getPassThroughFields().size()));
    attributes.put("hop.merge.align_input_layouts", meta.isAlignInputLayouts());
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);

    if (super.init()) {
      List<IStream> infoStreams = meta.getTransformIOMeta().getInfoStreams();

      if (infoStreams.get(0).getTransformMeta() != null
          ^ infoStreams.get(1).getTransformMeta() != null) {
        logError(BaseMessages.getString(PKG, "MergeRows.Log.BothTrueAndFalseNeeded"));
      } else {
        return true;
      }
    }
    return false;
  }

  /**
   * Checks whether 2 template rows are compatible for the merge transform.
   *
   * @param referenceRowMeta Reference row
   * @param compareRowMeta Row to compare to
   * @throws HopRowException in case there is a compatibility error.
   */
  static void checkInputLayoutValid(IRowMeta referenceRowMeta, IRowMeta compareRowMeta)
      throws HopRowException {
    if (referenceRowMeta != null && compareRowMeta != null) {
      BaseTransform.safeModeChecking(referenceRowMeta, compareRowMeta);
    }
  }
}
