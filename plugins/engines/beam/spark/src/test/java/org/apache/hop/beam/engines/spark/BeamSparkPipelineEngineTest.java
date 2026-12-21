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

package org.apache.hop.beam.engines.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.hop.beam.engines.BeamBasePipelineEngineTest;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.Test;

/**
 * Embedded Spark local-mode smoke test for the Beam Spark pipeline engine.
 *
 * <p>Requires spark-core on the test classpath (see hop-engines-beam pom). Hop runs on Java 21;
 * Spark 3.5.x is used for local mode. Cluster multi-version coverage lives in {@code
 * integration-tests/spark} / {@code run-spark-matrix.sh}.
 */
class BeamSparkPipelineEngineTest extends BeamBasePipelineEngineTest {

  @Test
  void testSparkPipelineEngine() throws Exception {
    // No spark.ui.enabled: the engine turns the web UI off when Hop's Jersey can't serve it
    System.clearProperty(BeamSparkPipelineEngine.SPARK_UI_ENABLED);
    System.setProperty("spark.driver.host", "127.0.0.1");
    System.setProperty("spark.driver.bindAddress", "127.0.0.1");

    BeamSparkPipelineRunConfiguration configuration = new BeamSparkPipelineRunConfiguration();
    configuration.setSparkMaster("local[2]");
    configuration.setTempLocation(System.getProperty("java.io.tmpdir"));
    configuration.setEnginePluginId("BeamSparkPipelineEngine");
    PipelineRunConfiguration pipelineRunConfiguration =
        new PipelineRunConfiguration(
            "spark",
            "description",
            "",
            Arrays.asList(new DescribedVariable("VAR1", "spark1", "description1")),
            configuration,
            null,
            false);

    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(pipelineRunConfiguration);

    PipelineMeta pipelineMeta =
        BeamPipelineMetaUtil.generateBeamInputOutputPipelineMeta(
            "input-process-output", "INPUT", "OUTPUT", metadataProvider);

    IPipelineEngine<PipelineMeta> engine =
        createAndExecutePipeline(
            pipelineRunConfiguration.getName(), metadataProvider, pipelineMeta);
    validateInputOutputEngineMetrics(engine);

    assertEquals("spark1", engine.getVariable("VAR1"));
  }

  @Test
  void testSparkConf() {
    System.clearProperty(BeamSparkPipelineEngine.SPARK_UI_ENABLED);
    SparkPipelineOptions options = PipelineOptionsFactory.as(SparkPipelineOptions.class);
    options.setSparkMaster("local[2]");
    options.setAppName("hop-test");
    options.setFilesToStage(List.of("/tmp/hop-fat.jar"));

    SparkConf conf = BeamSparkPipelineEngine.createSparkConf(options);

    assertEquals("local[2]", conf.get("spark.master"));
    assertEquals("hop-test", conf.get("spark.app.name"));
    assertEquals(
        "org.apache.beam.runners.spark.coders.SparkRunnerKryoRegistrator",
        conf.get("spark.kryo.registrator"));
    // A local master runs the executors in this JVM: no jars to stage
    assertFalse(conf.contains("spark.jars"));
  }

  /** The web UI starts only when the Jersey servlet Spark finds is a javax.servlet one. */
  @Test
  void testCanStartWebUi() {
    assertTrue(BeamSparkPipelineEngine.canStartWebUi(jerseyServlet(JavaxServlet.class)));
    assertFalse(BeamSparkPipelineEngine.canStartWebUi(jerseyServlet(Object.class)));
    assertFalse(BeamSparkPipelineEngine.canStartWebUi(jerseyServlet(null)));
  }

  /** A classloader that finds the given class as the Jersey servlet, or none when it is null. */
  private static ClassLoader jerseyServlet(Class<?> servlet) {
    return new ClassLoader(BeamSparkPipelineEngineTest.class.getClassLoader()) {
      @Override
      public Class<?> loadClass(String name) throws ClassNotFoundException {
        if (!"org.glassfish.jersey.servlet.ServletContainer".equals(name)) {
          return super.loadClass(name);
        }
        if (servlet == null) {
          throw new ClassNotFoundException(name);
        }
        return servlet;
      }
    };
  }

  private abstract static class JavaxServlet implements javax.servlet.Servlet {}

  @Test
  void testSparkConfKeepsWebUiSetting() {
    System.setProperty(BeamSparkPipelineEngine.SPARK_UI_ENABLED, "true");
    try {
      SparkPipelineOptions options = PipelineOptionsFactory.as(SparkPipelineOptions.class);
      options.setSparkMaster("spark://spark-master:7077");
      options.setFilesToStage(List.of("/tmp/hop-fat.jar"));

      SparkConf conf = BeamSparkPipelineEngine.createSparkConf(options);

      assertEquals("true", conf.get(BeamSparkPipelineEngine.SPARK_UI_ENABLED));
      assertEquals("/tmp/hop-fat.jar", conf.get("spark.jars"));
    } finally {
      System.clearProperty(BeamSparkPipelineEngine.SPARK_UI_ENABLED);
    }
  }
}
