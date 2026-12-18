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

package org.apache.hop.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class PipelineOutputFieldsTest {

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  /** A transform whose fields can not be worked out, like a query on a database that is down. */
  static class BrokenMeta extends DummyMeta {
    @Override
    public void getFields(
        IRowMeta inputRowMeta,
        String name,
        IRowMeta[] info,
        TransformMeta nextTransform,
        IVariables variables,
        IHopMetadataProvider metadataProvider)
        throws HopTransformException {
      throw new HopTransformException("Connection refused");
    }
  }

  private static PipelineMeta pipeline(TransformMeta... transforms) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta transform : transforms) {
      pipelineMeta.addTransform(transform);
    }
    for (int i = 1; i < transforms.length; i++) {
      pipelineMeta.addPipelineHop(new PipelineHopMeta(transforms[i - 1], transforms[i]));
    }
    return pipelineMeta;
  }

  private static TransformMeta injector(String name) {
    InjectorMeta meta = new InjectorMeta();
    meta.setInjectorFields(
        List.of(
            new InjectorField("id", "Integer", "9", "0"),
            new InjectorField("name", "String", "50", "")));
    return new TransformMeta("Injector", name, meta);
  }

  @Test
  void fieldsAreListedPerTransformWithTheirTypes() {
    PipelineMeta pipelineMeta =
        pipeline(injector("Rows"), new TransformMeta("Dummy", "Pass", new DummyMeta()));

    List<PipelineOutputFields.TransformOutput> outputs =
        PipelineOutputFields.of(pipelineMeta, new Variables());

    assertEquals(2, outputs.size());
    for (PipelineOutputFields.TransformOutput output : outputs) {
      assertNull(output.error(), output.transformName());
      IRowMeta fields = output.fields();
      assertEquals(List.of("id", "name"), List.of(fields.getFieldNames()));
      assertEquals(IValueMeta.TYPE_INTEGER, fields.getValueMeta(0).getType());
      assertEquals(IValueMeta.TYPE_STRING, fields.getValueMeta(1).getType());
    }
    assertEquals("Pass", outputs.get(1).transformName());
  }

  /** Show output fields in Hop GUI asks the pipeline the same question. */
  @Test
  void theFieldsAreTheOnesTheGuiShows() throws Exception {
    TransformMeta pass = new TransformMeta("Dummy", "Pass", new DummyMeta());
    PipelineMeta pipelineMeta = pipeline(injector("Rows"), pass);
    Variables variables = new Variables();

    IRowMeta shown = pipelineMeta.getTransformFields(variables, pass);

    assertEquals(
        shown.toStringMeta(),
        PipelineOutputFields.of(pipelineMeta, variables, pass).fields().toStringMeta());
  }

  @Test
  void aTransformThatFailsGetsAnErrorAndTheOthersAreStillListed() {
    TransformMeta broken = new TransformMeta("Dummy", "Lookup", new BrokenMeta());
    PipelineMeta pipelineMeta = pipeline(injector("Rows"), broken);

    List<PipelineOutputFields.TransformOutput> outputs =
        PipelineOutputFields.of(pipelineMeta, new Variables());

    assertNotNull(outputs.get(0).fields());
    assertNull(outputs.get(1).fields());
    assertEquals("Connection refused", outputs.get(1).error());
  }

  /** A query on a database that is down: working out its fields connects and fails. */
  static class QueryMeta extends BrokenMeta {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    String connection = "warehouse";
  }

  /** Without connecting, a transform that names a connection and the ones after it are skipped. */
  @Test
  void withoutConnectingTheTransformsThatNeedADatabaseAreSkipped() {
    TransformMeta query = new TransformMeta("Dummy", "Query", new QueryMeta());
    TransformMeta after = new TransformMeta("Dummy", "After", new DummyMeta());
    TransformMeta rows = injector("Rows");
    TransformMeta pass = new TransformMeta("Dummy", "Pass", new DummyMeta());
    PipelineMeta pipelineMeta = pipeline(query, after);
    pipelineMeta.addTransform(rows);
    pipelineMeta.addTransform(pass);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(rows, pass));

    List<PipelineOutputFields.TransformOutput> outputs =
        PipelineOutputFields.of(pipelineMeta, new Variables(), false);

    assertTrue(outputs.get(0).skipped());
    assertNull(outputs.get(0).fields());
    assertTrue(outputs.get(0).error().contains("'warehouse'"), outputs.get(0).error());
    assertTrue(outputs.get(1).skipped());
    assertTrue(outputs.get(1).error().contains("'Query'"), outputs.get(1).error());
    for (PipelineOutputFields.TransformOutput output : outputs.subList(2, 4)) {
      assertFalse(output.skipped(), output.transformName());
      assertEquals(List.of("id", "name"), List.of(output.fields().getFieldNames()));
    }

    // Asked to connect, the query is tried and fails, as in Hop GUI.
    PipelineOutputFields.TransformOutput connected =
        PipelineOutputFields.of(pipelineMeta, new Variables(), query, true);
    assertFalse(connected.skipped());
    assertEquals("Connection refused", connected.error());
  }
}
