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

package org.apache.hop.beam.pipeline.handler;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Which transforms Beam runs on all the rows of their input at once. */
class BeamWholeStreamTransformsTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  private static TransformMeta transform(String pluginId) {
    TransformMeta transformMeta = new TransformMeta("transform", new DummyMeta());
    transformMeta.setTransformPluginId(pluginId);
    return transformMeta;
  }

  /**
   * Transforms that write their result when the input ends, write all rows into one file, or must
   * run in one place to stay unique.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "RuleAccumulator",
        "ClosureGenerator",
        "TransformMetaStructure",
        "DDL",
        "SurefireReportOutput",
        "Neo4jImport",
        "Neo4jLoad",
        "GoogleSheetsOutput",
        "DataStreamOutput",
        "PropertyOutput",
        "CubeOutput",
        "DataSetOutput",
        "AdvancedXMLOutput",
        "SnowflakeId"
      })
  void theyGetTheWholeStream(String pluginId) throws Exception {
    assertTrue(BeamGenericTransformHandler.needsWholeStream(transform(pluginId)), pluginId);
  }

  /** Combination lookup/update runs in the fact stream: it stays parallel. */
  @ParameterizedTest
  @ValueSource(
      strings = {"Dummy", "Calculator", "TextFileOutput", "TableOutput", "CombinationLookup"})
  void rowByRowTransformsDoNot(String pluginId) throws Exception {
    assertFalse(BeamGenericTransformHandler.needsWholeStream(transform(pluginId)), pluginId);
  }
}
