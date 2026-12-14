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

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.valuemapper.ValueMapperMeta;
import org.apache.hop.pipeline.transforms.valuemapper.Values;
import org.apache.hop.spark.core.HopSparkRowConverter;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Value mapper as a Spark CASE expression. The mapping is built once, on the driver, with the
 * conversions the transform makes (source values in the field's type, targets in the target type,
 * the empty-source mapping, the non-match default); a null key gets the empty-source target, a key
 * that doesn't match the default, the original value or null, as in the transform. Keys whose Java
 * equality differs from Spark's (Number, BigNumber) and an in-place mapping that changes the type
 * run as Hop's transform.
 */
public class SparkValueMapperHandler extends SparkColumnTransformHandler {

  /** The mapping as the transform builds it. */
  private record Mapping(
      Map<Object, Object> values,
      boolean emptyDefined,
      Object emptyValue,
      boolean nonMatchActivated,
      Object nonMatchDefault,
      boolean keepOriginal,
      IValueMeta source,
      IValueMeta target) {}

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    ValueMapperMeta meta = transformMeta(ValueMapperMeta.class, transformMeta, pipelineMeta);
    IValueMeta source = input.searchValueMeta(meta.getFieldToUse());
    if (source == null) {
      return false;
    }
    switch (source.getType()) {
      case IValueMeta.TYPE_STRING,
          IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE -> {
        // Java equality is Spark's
      }
      default -> {
        return false;
      }
    }
    String targetField = meta.getTargetField();
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    IValueMeta out =
        output.searchValueMeta(Utils.isEmpty(targetField) ? source.getName() : targetField);
    try {
      Mapping mapping = mapping(meta, variables, source);
      if (mapping.keepOriginal() && out.getType() != source.getType()) {
        // The original value would need Hop's conversion, or a value of another type in place
        return false;
      }
      if (mapping.keepOriginal()
          && !Utils.isEmpty(targetField)
          && source.getTrimType() != IValueMeta.TRIM_TYPE_NONE) {
        // Hop copies the original value into the new field as text, trimmed
        return false;
      }
      if (Utils.isEmpty(targetField)
          && !Utils.isEmpty(meta.getTargetType())
          && mapping.target().getType() != source.getType()) {
        // Hop puts values of the target type in the field, which keeps the source's type
        return false;
      }
    } catch (HopException e) {
      // The transform fails building it: let it
      return false;
    }
    return true;
  }

  private static Mapping mapping(ValueMapperMeta meta, IVariables variables, IValueMeta source)
      throws HopException {
    String targetType = meta.getTargetType();
    int targetId =
        Utils.isEmpty(targetType)
            ? IValueMeta.TYPE_STRING
            : ValueMetaFactory.getIdForValueMeta(targetType);
    IValueMeta target =
        ValueMetaFactory.createValueMeta(
            "target", targetId == IValueMeta.TYPE_NONE ? IValueMeta.TYPE_STRING : targetId);
    IValueMeta text = new ValueMetaString("string");
    String nonMatch = meta.getNonMatchDefault();
    boolean keepOriginal = meta.isKeepOriginalValueOnNonMatch();
    boolean nonMatchActivated = !keepOriginal && !Utils.isEmpty(nonMatch);
    Object nonMatchDefault =
        nonMatchActivated ? key(target, text, variables.resolve(nonMatch)) : null;

    Map<Object, Object> values = new LinkedHashMap<>();
    boolean emptyDefined = false;
    Object emptyValue = null;
    for (Values value : meta.getValues()) {
      String src = value.getSource();
      String tgt = variables.resolve(value.getTarget());
      boolean emptyIsNull = value.isEmptyStringEqualsNull();
      Object srcValue = key(source, text, src);
      Object tgtValue = emptyIsNull && Utils.isEmpty(tgt) ? null : key(target, text, tgt);
      if (srcValue != null) {
        // A later mapping of the same value wins, as in the transform's map
        values.remove(srcValue);
        values.put(srcValue, tgtValue);
      }
      if (Utils.isEmpty(src)) {
        if (emptyDefined) {
          throw new HopException("only one empty source mapping allowed");
        }
        emptyDefined = true;
        emptyValue = emptyIsNull && Utils.isEmpty(tgt) ? null : key(target, text, tgt);
      }
    }
    return new Mapping(
        values,
        emptyDefined,
        emptyValue,
        nonMatchActivated,
        nonMatchDefault,
        keepOriginal,
        source,
        target);
  }

  /** As the transform's keyFromString. */
  private static Object key(IValueMeta meta, IValueMeta text, String value) throws HopException {
    return meta.convertToNormalStorageType(meta.convertData(text, value));
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    ValueMapperMeta meta = context.meta(ValueMapperMeta.class);
    String fieldToUse = meta.getFieldToUse();
    String targetField = meta.getTargetField();
    String outputName = Utils.isEmpty(targetField) ? fieldToUse : targetField;
    IValueMeta source = context.inputRowMeta().searchValueMeta(fieldToUse);
    IValueMeta output = context.outputRowMeta().searchValueMeta(outputName);
    Mapping mapping = mapping(meta, context.variables(), source);

    Column key = SparkHopColumns.col(fieldToUse);
    Column unmapped =
        mapping.nonMatchActivated()
            ? targetLiteral(mapping.target(), mapping.nonMatchDefault(), output)
            : mapping.keepOriginal()
                ? SparkHopColumns.as(key, output)
                : SparkHopColumns.literal(output, null);
    Column result =
        functions.when(
            key.isNull(),
            mapping.emptyDefined()
                ? targetLiteral(mapping.target(), mapping.emptyValue(), output)
                : SparkHopColumns.literal(output, null));
    // Hop's Date keys are equal to the millisecond
    Column compared =
        source.getType() == IValueMeta.TYPE_DATE ? functions.date_trunc("millisecond", key) : key;
    for (Map.Entry<Object, Object> entry : mapping.values().entrySet()) {
      result =
          result.when(
              compared.equalTo(keyLiteral(source, entry.getKey())),
              targetLiteral(mapping.target(), entry.getValue(), output));
    }
    return Map.of(outputName, result.otherwise(unmapped));
  }

  /** A key as the transform compares it: a String as it is, not as the field's text. */
  private static Column keyLiteral(IValueMeta source, Object key) throws HopException {
    return source.isString() ? functions.lit(key) : SparkHopColumns.literal(source, key);
  }

  private static Column targetLiteral(IValueMeta target, Object value, IValueMeta output)
      throws HopException {
    Object sparkValue = value == null ? null : HopSparkRowConverter.toSparkValue(target, value);
    return SparkHopColumns.as(functions.lit(sparkValue), output);
  }

  @Override
  protected String describe() {
    return "values mapped with a Spark CASE expression";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(ValueMapperMeta.class)
        .read(
            "fieldToUse",
            "keepOriginalValueOnNonMatch",
            "nonMatchDefault",
            "targetField",
            "targetType",
            "values.emptyStringEqualsNull",
            "values.source",
            "values.target");
  }
}
