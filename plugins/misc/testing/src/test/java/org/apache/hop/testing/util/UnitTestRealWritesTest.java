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

package org.apache.hop.testing.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.util.List;
import java.util.Set;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.databaselookup.DatabaseLookupMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.testing.transforms.datasetoutput.DataSetOutputMeta;
import org.apache.hop.testing.util.UnitTestRealWrites.RealWrite;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Which transforms of a unit test's pipeline write for real. */
class UnitTestRealWritesTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  /** A transform that declares it writes a file, as Text file output does. */
  private static TransformMeta fileWriter(String name, String filename) {
    ITransformMeta meta =
        mock(ITransformMeta.class, withSettings().extraInterfaces(IDeclaresLineage.class));
    when(((IDeclaresLineage) meta).declaredLineage(any(), any()))
        .thenReturn(
            List.of(new IDeclaresLineage.DeclaredFile(FileIoOperation.WRITE, filename, null)));
    TransformMeta transformMeta = new TransformMeta(name, name, meta);
    transformMeta.setTransformPluginId("FakeWriter");
    return transformMeta;
  }

  private static TransformMeta transform(String name, ITransformMeta meta) {
    return new TransformMeta(name, name, meta);
  }

  private static PipelineMeta pipeline(TransformMeta... transforms) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta transform : transforms) {
      pipelineMeta.addTransform(transform);
    }
    return pipelineMeta;
  }

  private static TransformMeta lookup(String name, String connection) {
    DatabaseLookupMeta lookupMeta = new DatabaseLookupMeta();
    lookupMeta.setConnection(connection);
    return transform(name, lookupMeta);
  }

  @Test
  void aTransformThatDeclaresAWrittenFileWritesForReal() {
    List<RealWrite> realWrites =
        UnitTestRealWrites.find(
            pipeline(fileWriter("Write customers", "/data/out/customers.csv")),
            Set.of(),
            new Variables());

    assertEquals(1, realWrites.size(), realWrites.toString());
    assertEquals("Write customers", realWrites.get(0).transformName());
    assertEquals(List.of("file /data/out/customers.csv"), realWrites.get(0).datasets());
    assertTrue(
        realWrites.get(0).describe().endsWith("writes file /data/out/customers.csv"),
        realWrites.get(0).describe());
  }

  @Test
  void anOutputTransformThatDeclaresNothingWritesForReal() {
    TransformMeta dataSetOutput = transform("Write the data set", new DataSetOutputMeta());

    List<RealWrite> realWrites =
        UnitTestRealWrites.find(pipeline(dataSetOutput), Set.of(), new Variables());

    assertTrue(UnitTestRealWrites.isOutputTransform(dataSetOutput));
    assertEquals(1, realWrites.size(), realWrites.toString());
    assertTrue(realWrites.get(0).datasets().isEmpty());
  }

  @Test
  void aDummyLeftByABypassOrAGoldenDataSetDoesNotWrite() {
    List<RealWrite> realWrites =
        UnitTestRealWrites.find(
            pipeline(transform("Bypassed", new DummyMeta()), lookup("Look up", "db")),
            Set.of(),
            new Variables());

    assertTrue(realWrites.isEmpty(), realWrites.toString());
  }

  @Test
  void aTransformWhoseConnectionsAllPointToAReplacementDatabaseIsLeftOut() {
    IVariables variables = new Variables();
    variables.setVariable("DB", "test-db");

    assertTrue(
        UnitTestRealWrites.writesToReplacements(
            lookup("Look up", "${DB}"), Set.of("test-db"), variables));
    assertFalse(
        UnitTestRealWrites.writesToReplacements(
            lookup("Look up", "prod-db"), Set.of("test-db"), variables));
    assertFalse(
        UnitTestRealWrites.writesToReplacements(lookup("Look up", "test-db"), Set.of(), variables));
    // A transform without a connection doesn't write to a replacement database
    assertFalse(
        UnitTestRealWrites.writesToReplacements(
            transform("Bypassed", new DummyMeta()), Set.of("test-db"), variables));
  }
}
