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

package org.apache.hop.beam.core.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.beam.sdk.io.gcp.bigquery.BigQueryOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.jupiter.api.Test;

class BeamBQInputTransformTest {

  /** Options with no project at all: set to null so no gcloud default is picked up. */
  private static BigQueryOptions withoutProject() {
    BigQueryOptions options = PipelineOptionsFactory.create().as(BigQueryOptions.class);
    options.setProject(null);
    return options;
  }

  @Test
  void queryRunsInTheProjectIdWithoutPipelineProject() {
    BigQueryOptions options = withoutProject();

    assertEquals(
        "apache-hop", BeamBQInputTransform.applyQueryProject(options, "apache-hop", "input"));
    assertEquals("apache-hop", options.getBigQueryProject());
  }

  @Test
  void pipelineProjectIsKept() {
    BigQueryOptions options = withoutProject();
    options.setProject("run-project");

    assertEquals(
        "run-project", BeamBQInputTransform.applyQueryProject(options, "apache-hop", "input"));
    assertNull(options.getBigQueryProject());
  }

  @Test
  void bigQueryProjectIsKept() {
    BigQueryOptions options = withoutProject();
    options.setBigQueryProject("bq-project");

    assertEquals(
        "bq-project", BeamBQInputTransform.applyQueryProject(options, "apache-hop", "input"));
    assertEquals("bq-project", options.getBigQueryProject());
  }

  @Test
  void firstQueryInputWinsInOnePipeline() {
    BigQueryOptions options = withoutProject();

    BeamBQInputTransform.applyQueryProject(options, "first", "input 1");
    assertEquals("first", BeamBQInputTransform.applyQueryProject(options, "second", "input 2"));
    assertEquals("first", options.getBigQueryProject());
  }

  @Test
  void emptyProjectIdChangesNothing() {
    BigQueryOptions options = withoutProject();

    assertNull(BeamBQInputTransform.applyQueryProject(options, "", "input"));
    assertNull(options.getBigQueryProject());
  }
}
