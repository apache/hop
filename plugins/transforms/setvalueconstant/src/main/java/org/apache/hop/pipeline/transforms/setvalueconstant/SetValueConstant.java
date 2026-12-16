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

          data.getFieldnrs()[i] = data.getOutputRowMeta().indexOfValue(check.getFieldName());

          if (data.getFieldnrs()[i] < 0) {
            logError(
                BaseMessages.getString(
                    PKG, "SetValueConstant.Log.CanNotFindField", check.getFieldName()));
            throw new HopException(
                BaseMessages.getString(
                    PKG, "SetValueConstant.Log.CanNotFindField", check.getFieldName()));
          }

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

    try {
      updateField(r);
      putRow(data.getOutputRowMeta(), r); // copy row to output rowset(s)
    } catch (Exception e) {
      if (getTransformMeta().isDoingErrorHandling()) {
        // Simply add this row to the error row
        putError(data.getOutputRowMeta(), r, 1, e.toString(), null, "SVC001");
      } else {
        logError(
            BaseMessages.getString(PKG, "SetValueConstant.Log.ErrorInTransform", e.getMessage()));
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
    }
    return true;
  }

  private void updateField(Object[] r) throws Exception {
    // Loop through fields
    for (int i = 0; i < data.getFieldnr(); i++) {
      SetValueConstantMeta.Field field = meta.getFields().get(i);
      // DO CONVERSION OF THE DEFAULT VALUE ...
      // Entered by user
      IValueMeta targetValueMeta = data.getOutputRowMeta().getValueMeta(data.getFieldnrs()[i]);
      IValueMeta sourceValueMeta = data.getConvertRowMeta().getValueMeta(data.getFieldnrs()[i]);

      if (!Utils.isEmpty(field.getReplaceMask())) {
        sourceValueMeta.setConversionMask(field.getReplaceMask());
      }

      sourceValueMeta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
      r[data.getFieldnrs()[i]] =
          targetValueMeta.convertData(sourceValueMeta, data.getRealReplaceByValues()[i]);
      targetValueMeta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
    }
  }
}
