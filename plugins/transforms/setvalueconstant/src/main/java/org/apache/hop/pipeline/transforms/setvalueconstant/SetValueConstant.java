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

package org.apache.hop.pipeline.transforms.setvalueconstant;

import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Replace Field value by a constant value. */
public class SetValueConstant extends BaseTransform<SetValueConstantMeta, SetValueConstantData> {
  private static final Class<?> PKG = SetValueConstantMeta.class;

  public SetValueConstant(
      TransformMeta transformMeta,
      SetValueConstantMeta meta,
      SetValueConstantData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.set_value_constant.field.count",
                (long) (meta.getFields() == null ? 0 : meta.getFields().size()),
                "hop.set_value_constant.resolve_variables",
                meta.isUsingVariables()));
    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] r = getRow(); // get row, set busy!
    if (r == null) { // no more input to be expected...

      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      // What's the format of the output row?
      data.setOutputRowMeta(getInputRowMeta().clone());
      meta.getFields(
          data.getOutputRowMeta(), getTransformName(), null, null, this, metadataProvider);

      // For String to <type> conversions, we allocate a conversion meta data row as well...
      //
      data.setConvertRowMeta(ValueMetaFactory.createParseRowMeta(data.getOutputRowMeta()));

      // Consider only selected fields
      List<SetValueConstantMeta.Field> fields = meta.getFields();
      int size = fields.size();
      if (!Utils.isEmpty(fields)) {
        data.setFieldnrs(new int[size]);
        data.setRealReplaceByValues(new String[size]);
        for (int i = 0; i < size; i++) {
          // Check if this field was specified only one time
          final SetValueConstantMeta.Field check = fields.get(i);
          for (SetValueConstantMeta.Field field : fields) {
            if (field.getFieldName() != null
                && field != check
                && field.getFieldName().equalsIgnoreCase(check.getFieldName())) {
              throw new HopException(
                  BaseMessages.getString(
                      PKG, "SetValueConstant.Log.FieldSpecifiedMoreThatOne", check.getFieldName()));
            }
          }

          final int fieldIndex = data.getOutputRowMeta().indexOfValue(check.getFieldName());
          data.getFieldnrs()[i] = fieldIndex;

          if (fieldIndex < 0) {
            logError(
                BaseMessages.getString(
                    PKG, "SetValueConstant.Log.CanNotFindField", check.getFieldName()));
            throw new HopException(
                BaseMessages.getString(
                    PKG, "SetValueConstant.Log.CanNotFindField", check.getFieldName()));
          }

          if (!Utils.isEmpty(check.getReplaceMask())) {
            data.getConvertRowMeta()
                .getValueMeta(fieldIndex)
                .setConversionMask(check.getReplaceMask());
          }
          // Set the output storage before the metadata is handed off with the first row.
          data.getOutputRowMeta()
              .getValueMeta(fieldIndex)
              .setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);

          if (check.isEmptyString()) {
            // Just set empty string
            data.getRealReplaceByValues()[i] = StringUtil.EMPTY_STRING;
          } else {
            // set specified value
            String value = check.getReplaceValue();
            if (meta.isUsingVariables()) {
              value = resolve(value);
            }
            // If the value is empty: consider it to be NULL.
            data.getRealReplaceByValues()[i] = Utils.isEmpty(value) ? null : value;
          }
        }
      } else {
        throw new HopException(
            BaseMessages.getString(PKG, "SetValueConstant.Log.SelectFieldsEmpty"));
      }

      data.setFieldnr(data.getFieldnrs().length);
    } // end if first

    final boolean errorHandling = getTransformMeta().isDoingErrorHandling();
    // Keep the input intact for the error hop if a later replacement fails.
    final Object[] output = errorHandling ? r.clone() : r;
    try {
      updateField(output);
    } catch (Exception e) {
      if (errorHandling) {
        putError(getInputRowMeta(), r, 1, e.toString(), null, "SVC001");
        return true;
      }
      logError(
          BaseMessages.getString(PKG, "SetValueConstant.Log.ErrorInTransform", e.getMessage()));
      setErrors(1);
      stopAll();
      setOutputDone(); // signal end to receiver(s)
      return false;
    }

    putRow(data.getOutputRowMeta(), output);
    return true;
  }

  private void updateField(Object[] r) throws HopValueException {
    for (int i = 0; i < data.getFieldnr(); i++) {
      final int fieldIndex = data.getFieldnrs()[i];
      final var targetValueMeta = data.getOutputRowMeta().getValueMeta(fieldIndex);
      final var sourceValueMeta = data.getConvertRowMeta().getValueMeta(fieldIndex);
      r[fieldIndex] =
          targetValueMeta.convertData(sourceValueMeta, data.getRealReplaceByValues()[i]);
    }
  }
}
