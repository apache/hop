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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.schemamapping.SchemaMappingField;
import org.apache.hop.pipeline.transforms.schemamapping.SchemaMappingMeta;
import org.apache.hop.staticschema.metadata.SchemaDefinition;
import org.apache.hop.staticschema.metadata.SchemaFieldDefinition;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Schema mapping as a Spark select gives Hop's rows: order, conversions, masks and nulls. */
class SparkSchemaMappingHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, false)
          .add("i", DataTypes.LongType, true)
          .add("d", DataTypes.DoubleType, true)
          .add("s", DataTypes.StringType, true)
          .add("b", DataTypes.createDecimalType(38, 10), true)
          .add("t", DataTypes.TimestampType, true);

  private static final Double[] DS = {
    1.5, -2.5, 0.49999999999999994, null, Double.NaN, 1234567.891, -0.0, 1e20
  };
  private static final String[] SS = {"a", null, "", " padded ", "日本"};

  private static Object[] row(long i) {
    return new Object[] {
      i,
      i % 7 == 3 ? null : i * 31 - 500,
      DS[(int) (i % DS.length)],
      SS[(int) (i % SS.length)],
      i % 5 == 2 ? null : new BigDecimal(i).movePointLeft(3),
      new Timestamp(1_700_000_000_000L + i * 1000)
    };
  }

  private static SchemaFieldDefinition field(String name, String type, String mask) {
    SchemaFieldDefinition field = new SchemaFieldDefinition(name, type);
    field.setLength(-1);
    field.setPrecision(-1);
    field.setFormatMask(mask);
    return field;
  }

  private static PipelineMeta mapping(List<SchemaFieldDefinition> fields, String... streamAndSchema)
      throws Exception {
    SchemaDefinition schema = new SchemaDefinition();
    schema.setName("target");
    schema.setFieldDefinitions(fields);
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    metadata.getSerializer(SchemaDefinition.class).save(schema);

    SchemaMappingMeta meta = new SchemaMappingMeta();
    meta.setSchemaName("target");
    meta.setMappingFieldset(new ArrayList<>());
    for (int i = 0; i < streamAndSchema.length; i += 2) {
      meta.getMappingFieldset()
          .add(new SchemaMappingField(streamAndSchema[i + 1], streamAndSchema[i]));
    }
    PipelineMeta pipelineMeta =
        pipeline(
            injector(
                "src",
                "id",
                "Integer",
                "i",
                "Integer",
                "d",
                "Number",
                "s",
                "String",
                "b",
                "BigNumber",
                "t",
                "Date"),
            transform("map", "SchemaMapping", meta));
    pipelineMeta.setMetadataProvider(metadata);
    return pipelineMeta;
  }

  private static PipelineMeta typical() throws Exception {
    return mapping(
        List.of(
            field("key", "Integer", null),
            field("amount", "Number", null),
            field("rounded", "Integer", null),
            field("money", "Number", "#,##0.00"),
            field("text", "String", null),
            field("label", "String", null),
            field("big", "Number", null),
            field("missing", "String", null),
            field("again", "Integer", null),
            field("when", "Date", null)),
        "id",
        "key",
        "i",
        "amount",
        "d",
        "rounded",
        "d",
        "money",
        // d has the money mask by now: Hop alters the input field before it converts
        "d",
        "text",
        "s",
        "label",
        "b",
        "big",
        "i",
        "again",
        "t",
        "when");
  }

  @Test
  void schemaFieldsAsHop() throws Exception {
    PipelineMeta pipelineMeta = typical();
    assertTrue(
        new SparkSchemaMappingHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("map"), new Variables()));
    assertSameRows(
        pipelineMeta,
        "map",
        new SparkSchemaMappingHandler(),
        rows(INPUT, 80, 3, SparkSchemaMappingHandlerTest::row));
  }

  @Test
  void hopsConversionsAsHop() throws Exception {
    // A date into text with the schema's mask, an Integer into a Date: Hop's own convertData
    assertSameRows(
        mapping(
            List.of(
                field("text", "String", null),
                field("day", "Date", "yyyy/MM/dd"),
                field("since", "Date", null)),
            "t",
            "text",
            "t",
            "day",
            "i",
            "since"),
        "map",
        new SparkSchemaMappingHandler(),
        rows(INPUT, 40, 3, SparkSchemaMappingHandlerTest::row));
  }

  @Test
  void missingFieldsRunAsHop() throws Exception {
    NativeTransformHarness.spark();
    for (PipelineMeta pipelineMeta :
        new PipelineMeta[] {
          mapping(List.of(field("n", "Integer", null)), "nothere", "n"),
          mapping(List.of(field("n", "Integer", null)), "i", "notinschema")
        }) {
      assertFalse(
          new SparkSchemaMappingHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("map"), new Variables()));
    }
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Schema mapping",
        mapping(
            List.of(
                field("key", "Integer", null),
                field("amount", "Number", null),
                field("rounded", "Integer", null),
                field("label", "String", null),
                field("missing", "String", null)),
            "id",
            "key",
            "i",
            "amount",
            "d",
            "rounded",
            "s",
            "label"),
        "map",
        new SparkSchemaMappingHandler(),
        rows(INPUT, 2_000_000, 4, SparkSchemaMappingHandlerTest::row),
        in ->
            in.select(
                col("id").as("key"),
                col("i").cast("double").as("amount"),
                org.apache.spark.sql.functions.round(col("d")).try_cast("long").as("rounded"),
                col("s").as("label"),
                lit(null).cast("string").as("missing")));
  }

  @Test
  void aSchemaFieldInAnotherCaseLeftToHop() throws Exception {
    // Hop finds the schema field by its exact name, and leaves it null otherwise
    PipelineMeta pipelineMeta = mapping(List.of(field("Amount", "Number", null)), "d", "amount");
    assertFalse(
        new SparkSchemaMappingHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("map"), new Variables()));
  }

  @Test
  void aTrimmedTextLeftToHop() throws Exception {
    // Hop's convertData reads the field's text, trimmed
    PipelineMeta pipelineMeta = mapping(List.of(field("text", "String", null)), "s", "text");
    PipelineMeta trimmed =
        pipeline(
            injector(
                "src",
                row -> row.searchValueMeta("s").setTrimType(IValueMeta.TRIM_TYPE_BOTH),
                "id",
                "Integer",
                "s",
                "String"),
            pipelineMeta.findTransform("map"));
    trimmed.setMetadataProvider(pipelineMeta.getMetadataProvider());
    assertFalse(
        new SparkSchemaMappingHandler()
            .accepts(trimmed, trimmed.findTransform("map"), new Variables()));
  }
}
