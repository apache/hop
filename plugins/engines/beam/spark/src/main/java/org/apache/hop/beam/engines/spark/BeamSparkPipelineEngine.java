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

import org.apache.beam.runners.spark.SparkCommonPipelineOptions;
import org.apache.beam.runners.spark.SparkContextOptions;
import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.runners.spark.SparkRunner;
import org.apache.beam.runners.spark.translation.SparkContextFactory;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.hop.beam.engines.BeamPipelineEngine;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEnginePlugin;
import org.apache.spark.api.java.JavaSparkContext;

@PipelineEnginePlugin(
    id = "BeamSparkPipelineEngine",
    name = "Beam Spark pipeline engine",
    description = "This is an Apache Spark pipeline engine provided by the Apache Beam community")
public class BeamSparkPipelineEngine extends BeamPipelineEngine
    implements IPipelineEngine<PipelineMeta> {

  /** The Spark context of the run, stopped when the run ends. */
  private JavaSparkContext sparkContext;

  /**
   * Beam's SparkContextFactory sets the context classloader of the thread to its own (lib/core)
   * when it creates the Spark context, and leaves it set. SparkRunner then translates the pipeline
   * on a thread it starts after that, which inherits it and no longer sees the classes of this
   * plugin (ClassNotFoundException of StaticHopRowFn). So the context is created here through Beam,
   * with the same settings, the classloader is put back, and Beam runs on that context.
   */
  @Override
  protected PipelineResult runPipeline(Pipeline pipeline) {
    SparkPipelineOptions options = pipeline.getOptions().as(SparkPipelineOptions.class);
    ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
    try {
      // As SparkRunner does before it creates the context: the fat jar to give to the cluster
      SparkCommonPipelineOptions.prepareFilesToStage(options);
      sparkContext = SparkContextFactory.getSparkContext(options);
    } finally {
      Thread.currentThread().setContextClassLoader(contextClassLoader);
    }
    SparkContextOptions contextOptions = options.as(SparkContextOptions.class);
    contextOptions.setUsesProvidedSparkContext(true);
    contextOptions.setProvidedSparkContext(sparkContext);
    try {
      return SparkRunner.fromOptions(options).run(pipeline);
    } catch (RuntimeException e) {
      runEnded();
      throw e;
    }
  }

  /** Beam does not stop a context it was given: stop it, as Beam did when it made the context. */
  @Override
  protected void runEnded() {
    if (sparkContext == null) {
      return;
    }
    try {
      SparkContextFactory.clearProvidedSparkContext();
      sparkContext.stop();
    } catch (RuntimeException e) {
      logChannel.logError("Unable to stop the Spark context of the Beam run", e);
    } finally {
      sparkContext = null;
    }
  }

  @Override
  public IPipelineEngineRunConfiguration createDefaultPipelineEngineRunConfiguration() {
    BeamSparkPipelineRunConfiguration runConfiguration = new BeamSparkPipelineRunConfiguration();
    runConfiguration.setUserAgent("Hop");
    return runConfiguration;
  }

  @Override
  public void validatePipelineRunConfigurationClass(
      IPipelineEngineRunConfiguration engineRunConfiguration) throws HopException {
    if (!(engineRunConfiguration instanceof BeamSparkPipelineRunConfiguration)) {
      throw new HopException(
          "A Beam Direct pipeline engine needs a direct run configuration, not of class "
              + engineRunConfiguration.getClass().getName());
    }
  }
}
