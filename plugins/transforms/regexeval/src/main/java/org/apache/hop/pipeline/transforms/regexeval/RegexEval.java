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

package org.apache.hop.pipeline.transforms.regexeval;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class RegexEval extends BaseTransform<RegexEvalMeta, RegexEvalData> {
  private static final Class<?> PKG = RegexEvalMeta.class;

  public RegexEval(
      TransformMeta transformMeta,
      RegexEvalMeta meta,
      RegexEvalData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      setOutputDone();
      return false;
    }

    if (first) { // we just got started
      first = false;

      // get the RowMeta
      data.outputRowMeta = getInputRowMeta().clone();
      int captureIndex = getInputRowMeta().size();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      // Let's check that Result Field is given
      if (Utils.isEmpty(resolve(meta.getResultFieldName()))) {
        if (!meta.isAllowingCaptureGroups()) {
          // Result field is missing !
          logError(BaseMessages.getString(PKG, "RegexEval.Log.ErrorResultFieldMissing"));
          throw new HopTransformException(
              BaseMessages.getString(PKG, "RegexEval.Exception.ErrorResultFieldMissing"));
        }
        data.indexOfResultField = -1;
      } else {
        if (meta.isReplacingFields()) {
          data.indexOfResultField = getInputRowMeta().indexOfValue(meta.getResultFieldName());
        }
        if (data.indexOfResultField < 0) {
          data.indexOfResultField = getInputRowMeta().size();
          captureIndex++;
        }
      }

      // Check if a Field (matcher) is given
      if (meta.getMatcher() == null) {
        // Matcher is missing !
        logError(BaseMessages.getString(PKG, "RegexEval.Log.ErrorMatcherMissing"));
        throw new HopTransformException(
            BaseMessages.getString(PKG, "RegexEval.Exception.ErrorMatcherMissing"));
      }

      // ICache the position of the Field
      data.indexOfFieldToEvaluate = getInputRowMeta().indexOfValue(meta.getMatcher());
      if (data.indexOfFieldToEvaluate < 0) {
        // The field is unreachable !
        logError(
            BaseMessages.getString(PKG, "RegexEval.Log.ErrorFindingField")
                + "["
                + meta.getMatcher()
                + "]");
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, "RegexEval.Exception.CouldnotFindField", meta.getMatcher()));
      }

      // ICache the position of the CaptureGroups
      if (meta.isAllowingCaptureGroups()) {
        data.positions = new int[meta.getRegexFields().size()];
        for (int i = 0; i < meta.getRegexFields().size(); i++) {
          RegexEvalMeta.RegexField field = meta.getRegexFields().get(i);
          if (Utils.isEmpty(field.getFieldName())) {
            continue;
          }
          if (meta.isReplacingFields()) {
            data.positions[i] = data.outputRowMeta.indexOfValue(field.getFieldName());
          } else {
            data.positions[i] = captureIndex;
            captureIndex++;
          }
        }
      } else {
        data.positions = new int[0];
      }

      // Now create objects to do string to data type conversion...
      //
      data.conversionRowMeta = ValueMetaFactory.createParseRowMeta(data.outputRowMeta);
    }

    // reserve room
    Object[] outputRow = RowDataUtil.allocateRowData(data.outputRowMeta.size());
    System.arraycopy(row, 0, outputRow, 0, getInputRowMeta().size());

    try {
      // Get the Field value
      String fieldValue;
      boolean isMatch;

      if (getInputRowMeta().isNull(row, data.indexOfFieldToEvaluate)) {
        fieldValue = "";
        isMatch = false;
      } else {
        fieldValue = getInputRowMeta().getString(row, data.indexOfFieldToEvaluate);

        // Start search engine
        Matcher m = data.pattern.matcher(fieldValue);
        isMatch = m.matches();

        if (meta.isAllowingCaptureGroups() && data.positions.length != m.groupCount()) {
          // Runtime exception case. The number of capture groups in the
          // regex doesn't match the number of fields.
          logError(
              BaseMessages.getString(
                  PKG,
                  "RegexEval.Log.ErrorCaptureGroupFieldsMismatch",
                  String.valueOf(m.groupCount()),
                  String.valueOf(data.positions.length)));
          throw new HopTransformException(
              BaseMessages.getString(
                  PKG,
                  "RegexEval.Exception.ErrorCaptureGroupFieldsMismatch",
                  String.valueOf(m.groupCount()),
                  String.valueOf(data.positions.length)));
        }

        for (int i = 0; i < data.positions.length; i++) {
          RegexEvalMeta.RegexField field = meta.getRegexFields().get(i);
          int index = data.positions[i];
          String value;
          if (isMatch) {
            value = m.group(i + 1);
          } else {
            value = null;
          }

          // this part (or possibly the whole) of the regex didn't match
          // preserve the incoming data, but allow for "trim type", etc.
          if (value == null) {
            try {
              value = data.outputRowMeta.getString(outputRow, index);
            } catch (ArrayIndexOutOfBoundsException err) {
              // Ignore errors
            }
          }

          IValueMeta valueMeta = data.outputRowMeta.getValueMeta(index);
          IValueMeta conversionValueMeta = data.conversionRowMeta.getValueMeta(index);
          Object convertedValue =
              valueMeta.convertDataFromString(
                  value,
                  conversionValueMeta,
                  field.getFieldNullIf(),
                  field.getFieldIfNull(),
                  field.getFieldTrimType());

          outputRow[index] = convertedValue;
        }
      }

      if (data.indexOfResultField >= 0) {
        outputRow[data.indexOfResultField] = isMatch;
      }

      if (isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(PKG, "RegexEval.Log.ReadRow")
                + " "
                + getInputRowMeta().getString(row));
      }

      // copy row to output rowset(s)
      //
      putRow(data.outputRowMeta, outputRow);
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        throw new HopTransformException(
            BaseMessages.getString(PKG, "RegexEval.Log.ErrorInTransform"), e);
      }

      // Simply add this row to the error row
      putError(getInputRowMeta(), outputRow, 1, e.toString(), null, "REGEX001");
    }
    return true;
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.regex_eval.capture_groups",
                meta.isAllowingCaptureGroups(),
                "hop.regex_eval.replace_fields",
                meta.isReplacingFields(),
                "hop.regex_eval.case_insensitive",
                meta.isCaseInsensitive()));

    if (super.init()) {
      // Embedded options
      String options = meta.getRegexOptions();

      // Regular expression
      String regularexpression = meta.getScript();
      if (meta.isUsingVariables()) {
        regularexpression = resolve(meta.getScript());
      }
      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(PKG, "RegexEval.Log.Regexp")
                + " "
                + options
                + regularexpression);
      }

      if (meta.isCanonicalEqualityEnabled()) {
        data.pattern = Pattern.compile(options + regularexpression, Pattern.CANON_EQ);
      } else {
        data.pattern = Pattern.compile(options + regularexpression);
      }
      return true;
    }
    return false;
  }
}
