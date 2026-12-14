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
import static org.apache.spark.sql.functions.lit;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.getvariable.GetVariableMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Get variables as Spark literals gives Hop's values. */
class SparkGetVariableHandlerTest {

  private static final StructType INPUT = new StructType().add("id", DataTypes.LongType, false);

  private static GetVariableMeta.FieldDefinition field(String name, String variable, String type) {
    GetVariableMeta.FieldDefinition field = new GetVariableMeta.FieldDefinition();
    field.setFieldName(name);
    field.setVariableString(variable);
    field.setFieldType(type);
    field.setFieldLength(-1);
    field.setFieldPrecision(-1);
    return field;
  }

  private static PipelineMeta getVariables(String... variables) {
    GetVariableMeta meta = new GetVariableMeta();
    for (int i = 0; i < variables.length; i += 3) {
      meta.getFieldDefinitions().add(field(variables[i], variables[i + 1], variables[i + 2]));
    }
    return pipeline(injector("src", "id", "Integer"), transform("vars", "GetVariable", meta));
  }

  private static Variables variables() {
    Variables variables = new Variables();
    variables.setVariable("COUNTRY", "BE");
    variables.setVariable("LIMIT", "250");
    return variables;
  }

  @Test
  void theVariablesAreHops() throws Exception {
    assertSameRows(
        getVariables(
            "country",
            "${COUNTRY}",
            "String",
            "limit",
            "${LIMIT}",
            "Integer",
            "both",
            "${COUNTRY}-${LIMIT}",
            "String",
            "missing",
            "${NOT_SET}",
            "String"),
        "vars",
        new SparkGetVariableHandler(),
        rows(INPUT, 40, 4, i -> new Object[] {i}),
        variables());
  }

  @Test
  void aVariableOfThePartitionStaysAHopTransform() throws Exception {
    PipelineMeta pipelineMeta = getVariables("copy", "${Internal.Transform.CopyNr}", "Integer");
    assertFalse(
        new SparkGetVariableHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("vars"), new Variables()));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Get variables",
        getVariables("country", "${COUNTRY}", "String", "limit", "${LIMIT}", "Integer"),
        "vars",
        new SparkGetVariableHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i}),
        variables(),
        in -> in.withColumn("country", lit("BE")).withColumn("limit", lit(250L)));
  }

  @Test
  void aVariableWithACopyNumberLeftToHop() throws Exception {
    GetVariableMeta meta = new GetVariableMeta();
    GetVariableMeta.FieldDefinition field = new GetVariableMeta.FieldDefinition();
    field.setFieldName("label");
    field.setVariableString("${LABEL}");
    field.setFieldType("String");
    field.setFieldLength(-1);
    field.setFieldPrecision(-1);
    meta.getFieldDefinitions().add(field);
    PipelineMeta pipelineMeta =
        pipeline(injector("src", "id", "Integer"), transform("get", "GetVariable", meta));
    Variables variables = new Variables();
    variables.setVariable("LABEL", "part-${Internal.Transform.CopyNr}");
    assertFalse(
        new SparkGetVariableHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("get"), variables));
  }
}
