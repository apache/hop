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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.schemamapping.SchemaMappingField;
import org.apache.hop.pipeline.transforms.schemamapping.SchemaMappingMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Schema mapping as a Spark select: the fields of the schema definition in its order, each the
 * input field mapped to it, converted into the schema's type as Hop does, or null. The schema's
 * mask and symbols go on the input field first. Conversions are Spark expressions where Select
 * values has them, Hop's own convertData as a Spark function otherwise (not with an error hop:
 * those can fail). Mappings of fields that aren't there run as Hop's transform.
 */
public class SparkSchemaMappingHandler extends SparkColumnTransformHandler {

  /**
   * With an error hop the handler only takes conversions that can't fail. (Schema mapping has no
   * error handling of its own today, so Hop ignores the hop and a failing value fails it.)
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  private static List<SchemaMappingField> mappings(SchemaMappingMeta meta) {
    return meta.getMappingFieldset() == null ? List.of() : meta.getMappingFieldset();
  }

  /** The schema's fields as Spark columns, or null when one has no Spark expression. */
  static Map<String, Column> mapped(
      SchemaMappingMeta meta, IRowMeta input, IRowMeta output, boolean hopCode)
      throws HopException {
    // The input fields as the transform alters them: every mapping of a field puts the mask
    // and symbols of its schema field on it, before any value converts
    Map<String, IValueMeta> sources = new HashMap<>();
    Map<String, String> streams = new HashMap<>();
    for (SchemaMappingField mapping : mappings(meta)) {
      String stream = mapping.getFieldStream();
      IValueMeta target = output.searchValueMeta(mapping.getFieldSchemaDefinition());
      if (Utils.isEmpty(stream) || input.searchValueMeta(stream) == null || target == null) {
        // Hop's transform fails on these
        return null;
      }
      if (!target.getName().equals(mapping.getFieldSchemaDefinition())) {
        // Hop finds a schema field by its exact name: in another case it stays null
        return null;
      }
      IValueMeta source = sources.computeIfAbsent(stream, s -> input.searchValueMeta(s).clone());
      if (!Utils.isEmpty(target.getConversionMask())) {
        source.setConversionMask(target.getConversionMask());
      }
      if (!Utils.isEmpty(target.getDecimalSymbol())) {
        source.setDecimalSymbol(target.getDecimalSymbol());
      }
      if (!Utils.isEmpty(target.getGroupingSymbol())) {
        source.setGroupingSymbol(target.getGroupingSymbol());
      }
      if (!Utils.isEmpty(target.getCurrencySymbol())) {
        source.setCurrencySymbol(target.getCurrencySymbol());
      }
      // The last mapping of a schema field wins
      streams.put(target.getName(), stream);
    }
    Map<String, Column> columns = new HashMap<>();
    for (IValueMeta target : output.getValueMetaList()) {
      String stream = streams.get(target.getName());
      if (stream == null) {
        columns.put(target.getName(), functions.lit(null));
        continue;
      }
      IValueMeta source = sources.get(stream);
      Column value = SparkHopColumns.col(stream);
      if (source.isString()
          && target.isString()
          && source.getTrimType() != IValueMeta.TRIM_TYPE_NONE) {
        // Hop's convertData reads the field's text, trimmed
        return null;
      }
      if (source.getType() != target.getType()) {
        Column converted = SparkSelectValuesHandler.converted(value, source, target.getType());
        if (converted == null) {
          if (!hopCode) {
            return null;
          }
          // Hop's own convertData, as a Spark function: it can fail on a row
          converted = SparkHopConversion.column(value, source, target);
        }
        value = converted;
      }
      columns.put(target.getName(), value);
    }
    return columns;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    // With an error hop only conversions that can't fail: Hop's transform makes the error rows
    return mapped(
            transformMeta(SchemaMappingMeta.class, transformMeta, pipelineMeta),
            SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta)),
            pipelineMeta.getTransformFields(variables, transformMeta),
            !transformMeta.isDoingErrorHandling())
        != null;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    Map<String, Column> columns =
        mapped(
            context.meta(SchemaMappingMeta.class),
            context.inputRowMeta(),
            context.outputRowMeta(),
            !context.transformMeta().isDoingErrorHandling());
    if (columns == null) {
      throw new NotNativeException("a mapping has no Spark expression", null);
    }
    return columns;
  }

  @Override
  protected String describe() {
    return "the schema's fields with a Spark select";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SchemaMappingMeta.class)
        .read("schemaName", "mappingFieldset.fieldStream", "mappingFieldset.fieldSchemaDefinition");
  }
}
