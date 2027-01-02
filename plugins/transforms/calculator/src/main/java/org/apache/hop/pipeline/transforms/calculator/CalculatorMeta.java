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

package org.apache.hop.pipeline.transforms.calculator;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.api.IDeclaresTransformLogic;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities;
import org.apache.hop.pipeline.analysis.StaticRow;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.InlineChainingCost;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Contains the meta-data for the Calculator transform: calculates predefined formula's */
@Transform(
    id = "Calculator",
    image = "calculator.svg",
    name = "i18n::BaseTransform.TypeLongDesc.Calculator",
    description = "i18n::BaseTransform.TypeTooltipDesc.Calculator",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Transform",
    keywords = "i18n::CalculatorMeta.keyword",
    documentationUrl = "/pipeline/transforms/calculator.html")
@Getter
@Setter
public class CalculatorMeta extends BaseTransformMeta<Calculator, CalculatorData>
    implements IDeclaresTransformLogic, BufferDeadlockCapabilities {

  @Override
  public boolean supportsInlineChaining() {
    // File calculations can end processing on a missing file instead of consuming until EOF.
    return functions != null
        && functions.stream().allMatch(CalculatorMeta::supportsInlineCalculation);
  }

  private static boolean supportsInlineCalculation(CalculatorMetaFunction function) {
    return switch (function.getCalcType()) {
      case null -> false;
      case CRC32,
          ADLER32,
          MD5,
          SHA1,
          SHA256,
          SHA384,
          SHA512,
          LOAD_FILE_CONTENT_BINARY,
          CHECK_XML_FILE_WELL_FORMED,
          GET_FILE_ENCODING ->
          false;
      default -> true;
    };
  }

  private static final int LIGHT_INLINE_WORK_LIMIT = 3;
  private static final int MODERATE_INLINE_WORK_LIMIT = 8;

  @Override
  public InlineChainingCost estimateInlineChainingCost(final IVariables variables) {
    if (functions == null) {
      return InlineChainingCost.HEAVY;
    }
    int work = 0;
    for (final var function : functions) {
      if (function == null || function.getCalcType() == null) {
        return InlineChainingCost.HEAVY;
      }
      if (Utils.isEmpty(function.getFieldName())) {
        continue;
      }
      work += inlineCalculationWork(function.getCalcType());
      if (work > MODERATE_INLINE_WORK_LIMIT) {
        return InlineChainingCost.HEAVY;
      }
    }
    return work <= LIGHT_INLINE_WORK_LIMIT ? InlineChainingCost.LIGHT : InlineChainingCost.MODERATE;
  }

  private static int inlineCalculationWork(final CalculationType type) {
    return switch (type) {
      case CONSTANT,
          COPY_OF_FIELD,
          NVL,
          ADD,
          ADD3,
          SUBTRACT,
          MULTIPLY,
          DIVIDE,
          SQUARE,
          SQUARE_ROOT,
          PERCENT_1,
          PERCENT_2,
          PERCENT_3,
          COMBINATION_1,
          COMBINATION_2,
          ROUND_1,
          ROUND_2,
          ROUND_STD_1,
          ROUND_STD_2,
          ROUND_CUSTOM_1,
          ROUND_CUSTOM_2,
          CEIL,
          FLOOR,
          ABS,
          REMAINDER,
          STRING_LEN ->
          1;
      case ADD_DAYS,
          ADD_MONTHS,
          ADD_HOURS,
          ADD_MINUTES,
          ADD_SECONDS,
          ADD_TIME_TO_DATE,
          YEAR_OF_DATE,
          MONTH_OF_DATE,
          DAY_OF_YEAR,
          DAY_OF_MONTH,
          DAY_OF_WEEK,
          WEEK_OF_YEAR,
          WEEK_OF_YEAR_ISO8601,
          YEAR_OF_DATE_ISO8601,
          QUARTER_OF_DATE,
          HOUR_OF_DAY,
          MINUTE_OF_HOUR,
          SECOND_OF_MINUTE,
          REMOVE_TIME_FROM_DATE,
          FIRST_DAY_OF_MONTH,
          LAST_DAY_OF_MONTH,
          DATE_TO_JDE_JULIAN,
          JDE_JULIAN_TO_DATE,
          DATE_DIFF,
          DATE_DIFF_MSEC,
          DATE_DIFF_SEC,
          DATE_DIFF_MN,
          DATE_DIFF_HR ->
          2;
      case BYTE_TO_HEX_ENCODE,
          HEX_TO_BYTE_DECODE,
          CHAR_TO_HEX_ENCODE,
          HEX_TO_CHAR_DECODE,
          INIT_CAP,
          UPPER_CASE,
          LOWER_CASE,
          MASK_XML,
          USE_CDATA,
          REMOVE_CR,
          REMOVE_LF,
          REMOVE_CRLF,
          REMOVE_TAB,
          GET_ONLY_DIGITS,
          REMOVE_DIGITS,
          SUBSTITUTE_VARIABLE,
          UNESCAPE_XML,
          ESCAPE_HTML,
          UNESCAPE_HTML,
          ESCAPE_SQL,
          METAPHONE,
          DOUBLE_METAPHONE,
          SOUNDEX,
          REFINED_SOUNDEX,
          BASE64_ENCODE,
          BASE64_ENCODE_PADDED,
          BASE64_DECODE,
          URL_ENCODE,
          URL_DECODE ->
          4;
      // File I/O, XML parsing, working-day loops, string distances, and unknown operations.
      default -> MODERATE_INLINE_WORK_LIMIT + 1;
    };
  }

  @Override
  public InputMode bufferInputMode() {
    return InputMode.READ_ANY;
  }

  @Override
  public OutputBound bufferOutputBound() {
    return OutputBound.PER_INPUT;
  }

  @Override
  public StaticRow bufferOutputRow(List<StaticRow> inputs, String name) throws HopException {
    StaticRow input = StaticRow.singleInput(inputs);
    if (input == null) {
      return null;
    }
    IRowMeta columns = input.schema();
    for (CalculatorMetaFunction fn : functions) {
      // The runtime resolves calculation targets by name, also for temporary fields.
      if (Utils.isEmpty(fn.getFieldName()) || columns.indexOfValue(fn.getFieldName()) >= 0) {
        return null;
      }
      IValueMeta field = getValueMeta(fn, name);
      if (field == null) {
        return null;
      }
      columns.addValueMeta(field);
    }
    StaticRow output = input.appendFields(this, name);
    IRowMeta schema = output.schema();
    for (CalculatorMetaFunction fn : functions) {
      if (fn.isRemovedFromResult()
          || fn.getCalcType() != CalculationType.CONSTANT
          || Utils.isEmpty(fn.getFieldA())
          || !Utils.isEmpty(fn.getFieldB())
          || !Utils.isEmpty(fn.getFieldC())
          || StringUtil.containsVariableToken(fn.getFieldA())) {
        continue;
      }
      int index = schema.indexOfValue(fn.getFieldName());
      IValueMeta target = schema.getValueMeta(index);
      if (StaticRow.isScalarType(target.getType())) {
        IValueMeta source = new ValueMetaString("result");
        source.setConversionMask(fn.getConversionMask());
        source.setGroupingSymbol(fn.getGroupingSymbol());
        source.setDecimalSymbol(fn.getDecimalSymbol());
        source.setCurrencySymbol(fn.getCurrencySymbol());
        output.setConstant(
            index, target.isString() ? fn.getFieldA() : target.convertData(source, fn.getFieldA()));
      }
    }
    return output;
  }

  private static final Class<?> PKG = CalculatorMeta.class;

  /** The calculations to be performed */
  @HopMetadataProperty(
      key = "calculation",
      injectionGroupKey = "Calculations",
      injectionGroupDescription = "CalculatorMeta.Injection.Calculations")
  private List<CalculatorMetaFunction> functions;

  /** Raise an error if file does not exist */
  @HopMetadataProperty(injectionKeyDescription = "CalculatorMeta.Injection.FailIfNoFile")
  private boolean failIfNoFile;

  public CalculatorMeta() {
    this.failIfNoFile = true;
    this.functions = new ArrayList<>();
  }

  @Override
  public void getFields(
      IRowMeta row,
      String origin,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    for (CalculatorMetaFunction calculation : functions) {
      if (!calculation.isRemovedFromResult() && !Utils.isEmpty(calculation.getFieldName())) {
        IValueMeta v = getValueMeta(calculation, origin);
        row.addValueMeta(v);
      }
    }
  }

  private IValueMeta getValueMeta(CalculatorMetaFunction fn, String origin) {
    IValueMeta v;
    // What if the user didn't specify a data type?
    // In that case we look for the default data type
    //
    int defaultResultType = ValueMetaFactory.getIdForValueMeta(fn.getValueType());
    if (defaultResultType == IValueMeta.TYPE_NONE) {
      defaultResultType = fn.getCalcType().calculation.getDefaultResultType();
    }
    try {
      v = ValueMetaFactory.createValueMeta(fn.getFieldName(), defaultResultType);
    } catch (Exception ex) {
      return null;
    }
    v.setLength(fn.getValueLength());
    v.setPrecision(fn.getValuePrecision());
    v.setOrigin(origin);
    v.setComments(fn.getCalcType().getDescription());
    v.setConversionMask(fn.getConversionMask());
    v.setDecimalSymbol(fn.getDecimalSymbol());
    v.setGroupingSymbol(fn.getGroupingSymbol());
    v.setCurrencySymbol(fn.getCurrencySymbol());

    return v;
  }

  public IRowMeta getAllFields(IRowMeta inputRowMeta) {
    IRowMeta rowMeta = inputRowMeta.clone();

    for (CalculatorMetaFunction calculation : getFunctions()) {
      if (!Utils.isEmpty(calculation.getFieldName())) { // It's a new field!
        IValueMeta v = getValueMeta(calculation, null);
        rowMeta.addValueMeta(v);
      }
    }
    return rowMeta;
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    CheckResult cr;

    // See if we have input streams leading to this transform!
    if (input.length > 0) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(PKG, "CalculatorMeta.CheckResult.ExpectedInputOk"),
              transformMeta);
      remarks.add(cr);

      if (prev == null || prev.isEmpty()) {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_WARNING,
                BaseMessages.getString(PKG, "CalculatorMeta.CheckResult.ExpectedInputError"),
                transformMeta);
        remarks.add(cr);
      } else {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_OK,
                BaseMessages.getString(
                    PKG, "CalculatorMeta.CheckResult.FieldsReceived", "" + prev.size()),
                transformMeta);
        remarks.add(cr);
      }
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "CalculatorMeta.CheckResult.ExpectedInputError"),
              transformMeta);
      remarks.add(cr);
    }
  }

  /**
   * Each calculation as its code and the fields (or, for a constant, the value) it works on, such
   * as {@code ADD(price, tax)}.
   */
  @Override
  public List<FieldLogic> transformLogic(IVariables variables) {
    List<FieldLogic> logic = new ArrayList<>();
    for (CalculatorMetaFunction function : functions) {
      if (Utils.isEmpty(function.getFieldName())
          || function.getCalcType() == null
          || function.getCalcType() == CalculationType.NONE) {
        continue;
      }
      List<String> arguments =
          new ArrayList<>(
              List.of(
                  Const.NVL(function.getFieldA(), ""),
                  Const.NVL(function.getFieldB(), ""),
                  Const.NVL(function.getFieldC(), "")));
      while (!arguments.isEmpty() && arguments.get(arguments.size() - 1).isEmpty()) {
        arguments.remove(arguments.size() - 1);
      }
      logic.add(
          new FieldLogic(
              function.getFieldName(),
              "calculator",
              function.getCalcType().getCode() + "(" + String.join(", ", arguments) + ")"));
    }
    return logic;
  }
}
