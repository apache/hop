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

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.checksum.CheckSumMeta;
import org.apache.hop.pipeline.transforms.checksum.CheckSumMeta.CheckSumType;
import org.apache.hop.pipeline.transforms.checksum.Field;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Add a checksum with Spark's crc32, md5, sha1 and sha2 over the bytes Hop hashes: the prefix, the
 * text of the non-null values joined by the separator, and the suffix. That text is Java's toString
 * of the value: Spark's own for Strings, Integers and Booleans, Hop's value as a Spark function for
 * numbers and dates. Adler-32, the row hash code and binary fields run as Hop's transform.
 */
public class SparkCheckSumHandler extends SparkColumnTransformHandler {

  private static final Set<CheckSumType> TYPES =
      EnumSet.of(
          CheckSumType.CRC32,
          CheckSumType.MD5,
          CheckSumType.SHA1,
          CheckSumType.SHA256,
          CheckSumType.SHA384,
          CheckSumType.SHA512);

  private static List<String> fieldNames(CheckSumMeta meta, IRowMeta input) {
    List<String> names = new ArrayList<>();
    if (meta.getFields() != null) {
      for (Field field : meta.getFields()) {
        names.add(field.getName());
      }
    }
    if (names.isEmpty()) {
      names.addAll(List.of(input.getFieldNames()));
    }
    return names;
  }

  /**
   * With an error hop no row goes to it: Hop's transform only reads its fields as text or bytes,
   * which can't fail.
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    // Hop hashes the bytes of the platform's charset
    if (!StandardCharsets.UTF_8.equals(Charset.defaultCharset())) {
      return false;
    }
    CheckSumMeta meta = transformMeta(CheckSumMeta.class, transformMeta, pipelineMeta);
    if (!TYPES.contains(meta.getCheckSumType()) || meta.getResultType() == null) {
      return false;
    }
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    for (String name : fieldNames(meta, input)) {
      IValueMeta valueMeta = input.searchValueMeta(name);
      // A binary value goes in as its bytes, which aren't text
      if (valueMeta == null || valueMeta.isBinary()) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    CheckSumMeta meta = context.meta(CheckSumMeta.class);
    IVariables variables = context.variables();
    String separator = Const.NVL(variables.resolve(meta.getSeparator()), "");
    String prefix = Const.NVL(variables.resolve(meta.getPrefix()), "");
    String suffix = Const.NVL(variables.resolve(meta.getSuffix()), "");

    List<Column> values = new ArrayList<>();
    Column allNull = functions.lit(true);
    for (String name : fieldNames(meta, context.inputRowMeta())) {
      IValueMeta valueMeta = context.inputRowMeta().searchValueMeta(name);
      Column value = SparkHopColumns.col(name);
      // Java's toString of the value: a String as Hop reads it, trimmed when the field has a trim
      // type. Spark writes Integers and Booleans the same way, numbers and dates go through Hop's
      // own value
      values.add(
          valueMeta.isString()
                  || valueMeta.getType() == IValueMeta.TYPE_INTEGER
                  || valueMeta.getType() == IValueMeta.TYPE_BOOLEAN
              ? SparkHopColumns.asRead(value.cast("string"), valueMeta)
              : SparkHopText.javaText(value, valueMeta));
      allNull = allNull.and(value.isNull());
    }
    Column text =
        functions.concat(
            functions.lit(prefix),
            values.isEmpty()
                ? functions.lit("")
                : functions.concat_ws(separator, values.toArray(new Column[0])),
            functions.lit(suffix));
    Column bytes = functions.encode(text, "UTF-8");
    CheckSumType type = meta.getCheckSumType();
    Column result;
    if (type == CheckSumType.CRC32) {
      result = functions.crc32(bytes);
    } else {
      Column hex =
          switch (type) {
            case MD5 -> functions.md5(bytes);
            case SHA1 -> functions.sha1(bytes);
            case SHA256 -> functions.sha2(bytes, 256);
            case SHA384 -> functions.sha2(bytes, 384);
            case SHA512 -> functions.sha2(bytes, 512);
            default ->
                throw new HopException("Add a checksum: no Spark function for " + type.getCode());
          };
      result =
          switch (meta.getResultType()) {
            case HEXADECIMAL -> hex;
            case BINARY -> functions.unhex(hex);
            // The unsigned bytes in decimal, joined by dashes
            default ->
                functions.array_join(
                    functions.transform(
                        functions.regexp_extract_all(hex, functions.lit("(..)"), functions.lit(1)),
                        pair -> functions.conv(pair, 16, 10)),
                    "-");
          };
    }
    boolean alwaysContent = !Utils.isEmpty(prefix) || !Utils.isEmpty(suffix);
    if (!alwaysContent) {
      // No bytes to hash: Hop gives null
      result = functions.when(allNull, functions.lit(null)).otherwise(result);
    }
    Map<String, Column> columns = new HashMap<>();
    columns.put(variables.resolve(meta.getResultFieldName()), result);
    return columns;
  }

  @Override
  protected String describe() {
    return "checksums with Spark's hash functions";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(CheckSumMeta.class)
        .read(
            "checkSumType",
            "fields.name",
            "prefix",
            "resultFieldName",
            "resultType",
            "separator",
            "suffix");
  }
}
