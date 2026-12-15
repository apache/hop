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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsFromInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.sort.SortRowsField;
import org.apache.hop.pipeline.transforms.sort.SortRowsMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Sort rows gives Hop's order: equal values in their input order, nulls as Hop compares them, case
 * insensitive Strings, trimmed and padded Strings, and the first row of equal values with "only
 * pass unique rows".
 */
class SparkSortRowsHandlerTest {

  private static final StructType INPUT =
      new StructType().add("name", DataTypes.StringType, true).add("id", DataTypes.LongType, true);

  private static final String[] NAMES = {"b", "A", "a", null, "B", "c", "C", "a", "", "b"};

  private static Object[] row(long i) {
    return new Object[] {NAMES[(int) (i % NAMES.length)], i};
  }

  /** Values in another order, and other equal ones, once they are trimmed or cut. */
  private static final String[] BLANKS = {
    "b", " c", "a ", "\tB", null, " a", "", "  ", "a", "bcd", "b  ", "bce", "\u00a0A", " "
  };

  private static PipelineMeta sort(boolean ascending, boolean caseSensitive, boolean unique) {
    return sort(
        injector("src", "name", "String", "id", "Integer"), ascending, caseSensitive, unique);
  }

  private static PipelineMeta sort(
      TransformMeta source, boolean ascending, boolean caseSensitive, boolean unique) {
    SortRowsMeta meta = new SortRowsMeta();
    meta.setDefault();
    SortRowsField field = new SortRowsField();
    field.setFieldName("name");
    field.setAscending(ascending);
    field.setCaseSensitive(caseSensitive);
    meta.getSortFields().clear();
    meta.getSortFields().add(field);
    meta.setOnlyPassingUniqueRows(unique);
    return pipeline(source, transform("sort", "SortRows", meta));
  }

  @Test
  void hopOrder() throws Exception {
    for (boolean ascending : new boolean[] {true, false}) {
      for (boolean caseSensitive : new boolean[] {true, false}) {
        for (boolean unique : new boolean[] {false, true}) {
          assertSameRows(
              sort(ascending, caseSensitive, unique),
              "sort",
              new SparkSortRowsHandler(),
              rows(INPUT, 40, 1, SparkSortRowsHandlerTest::row));
        }
      }
    }
  }

  private static void assertBlanksAsHop(Consumer<IRowMeta> metadata) throws Exception {
    for (boolean ascending : new boolean[] {true, false}) {
      for (boolean caseSensitive : new boolean[] {true, false}) {
        for (boolean unique : new boolean[] {false, true}) {
          assertSameRowsFromInputs(
              sort(
                  injector("src", metadata, "name", "String", "id", "Integer"),
                  ascending,
                  caseSensitive,
                  unique),
              "sort",
              new SparkSortRowsHandler(),
              Map.of("src", rows(INPUT, BLANKS.length, 1, i -> new Object[] {BLANKS[(int) i], i})),
              true);
        }
      }
    }
  }

  /** Hop sorts on the trimmed value of a field with a trim type, and passes on the value itself. */
  @Test
  void aFieldWithATrimTypeSortsTrimmedAsHop() throws Exception {
    for (int trimType :
        List.of(
            IValueMeta.TRIM_TYPE_NONE,
            IValueMeta.TRIM_TYPE_LEFT,
            IValueMeta.TRIM_TYPE_RIGHT,
            IValueMeta.TRIM_TYPE_BOTH)) {
      assertBlanksAsHop(fields -> fields.getValueMeta(0).setTrimType(trimType));
    }
  }

  /** After a Text file output that pads its fields Hop sorts on the value padded, or cut. */
  @Test
  void aPaddedFieldSortsPaddedAsHop() throws Exception {
    assertBlanksAsHop(
        fields -> {
          fields.getValueMeta(0).setLength(2);
          fields.getValueMeta(0).setOutputPaddingEnabled(true);
        });
  }

  @Test
  void aCollatorRunsAsHop() throws Exception {
    PipelineMeta pipelineMeta = sort(true, true, false);
    SortRowsMeta meta = (SortRowsMeta) pipelineMeta.findTransform("sort").getTransform();
    meta.getSortFields().get(0).setCollatorEnabled(true);
    assertFalse(
        new SparkSortRowsHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("sort"), new Variables()));
  }
}
