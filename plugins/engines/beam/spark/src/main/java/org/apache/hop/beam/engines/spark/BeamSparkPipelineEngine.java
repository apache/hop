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

import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.beam.runners.spark.SparkCommonPipelineOptions;
import org.apache.beam.runners.spark.SparkContextOptions;
import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.runners.spark.SparkRunner;
import org.apache.beam.runners.spark.coders.SparkRunnerKryoRegistrator;
import org.apache.beam.runners.spark.translation.SparkContextFactory;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.hop.beam.core.transform.RowBlocks;
import org.apache.hop.beam.engines.BeamPipelineEngine;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEnginePlugin;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;

@PipelineEnginePlugin(
    id = "BeamSparkPipelineEngine",
    name = "Beam Spark pipeline engine",
    description = "This is an Apache Spark pipeline engine provided by the Apache Beam community")
public class BeamSparkPipelineEngine extends BeamPipelineEngine
    implements IPipelineEngine<PipelineMeta> {

  /** The Spark setting that turns the web UI of the driver on or off. */
  static final String SPARK_UI_ENABLED = "spark.ui.enabled";

  /** The Spark context of the run, stopped when the run ends. */
  private JavaSparkContext sparkContext;

  /**
   * Beam's SparkContextFactory sets the context classloader of the thread to its own (lib/core)
   * when it creates the Spark context, and leaves it set. SparkRunner then translates the pipeline
   * on a thread it starts after that, which inherits it and no longer sees the classes of this
   * plugin (ClassNotFoundException of StaticHopRowFn). So the context is created here, with the
   * settings Beam uses (see {@link #createSparkConf}), the classloader is put back, and Beam runs
   * on that context.
   */
  @Override
  protected PipelineResult runPipeline(Pipeline pipeline) {
    SparkPipelineOptions options = pipeline.getOptions().as(SparkPipelineOptions.class);
    if (hasRowBlocks(pipeline)) {
      // Beam keeps a group in memory by default, and here one group can hold every row
      options.setPreferGroupByKeyToHandleHugeValues(true);
    }
    ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
    try {
      // As SparkRunner does before it creates the context: the fat jar to give to the cluster
      SparkCommonPipelineOptions.prepareFilesToStage(options);
      SparkConf conf = createSparkConf(options);
      // A local master runs the executor in this JVM, and its task classloader sits on top of the
      // context classloader of this moment. Beam sets its own (lib/core), which does not see the
      // classes of this plugin, and every task fails to deserialize (ClassCastException:
      // SerializedLambda to MapPartitionsRDD.f). This plugin's classloader sees both. Like Beam's,
      // it is never a stale ExecutorClassLoader of an earlier Spark job.
      Thread.currentThread().setContextClassLoader(BeamSparkPipelineEngine.class.getClassLoader());
      sparkContext = new JavaSparkContext(conf);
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

  /**
   * Whether a transform of the pipeline gets its rows in {@link RowBlocks}: all of them in one
   * group, or in a fixed number of groups, which grow with the number of rows.
   */
  static boolean hasRowBlocks(Pipeline pipeline) {
    AtomicBoolean found = new AtomicBoolean();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
            if (node.getTransform() instanceof RowBlocks) {
              found.set(true);
            }
            return CompositeBehavior.ENTER_TRANSFORM;
          }
        });
    return found.get();
  }

  /**
   * The Spark settings of the context, as Beam's SparkContextFactory sets them, but without the web
   * UI when it can't start (see {@link #canStartWebUi}). A spark.ui.enabled setting is kept.
   *
   * @param options the Spark options of the pipeline
   * @return the settings to create the Spark context with
   */
  static SparkConf createSparkConf(SparkPipelineOptions options) {
    // Reads the spark.* system properties
    SparkConf conf = new SparkConf();
    if (!conf.contains("spark.master")) {
      conf.setMaster(options.getSparkMaster());
    }
    // Local masters run the executors in this JVM: nothing to stage
    if (options.getFilesToStage() != null
        && !options.getFilesToStage().isEmpty()
        && !SparkCommonPipelineOptions.isLocalSparkMaster(options)) {
      conf.setJars(options.getFilesToStage().toArray(new String[0]));
    }
    conf.setAppName(options.getAppName());
    // The serializers of the immutable collections the Beam SDK uses
    conf.set("spark.kryo.registrator", SparkRunnerKryoRegistrator.class.getName());
    if (!conf.contains(SPARK_UI_ENABLED)
        && !canStartWebUi(JavaSparkContext.class.getClassLoader())) {
      conf.set(SPARK_UI_ENABLED, "false");
    }
    return conf;
  }

  /**
   * Whether the web UI of the driver can start. It needs Jersey 2 on javax.servlet. In a Hop
   * installation the only Jersey servlet is the one in lib/core, Jersey 4 on jakarta.servlet: with
   * the UI on, the context does not start ("Servlet class
   * org.glassfish.jersey.servlet.ServletContainer is not a javax.servlet.Servlet"). With
   * spark-submit the Jersey 2 of the Spark distribution comes first, and the UI works.
   *
   * @param sparkClassLoader the classloader Spark finds its classes with
   * @return true when the Jersey servlet Spark finds is a javax.servlet.Servlet
   */
  static boolean canStartWebUi(ClassLoader sparkClassLoader) {
    try {
      return sparkClassLoader
          .loadClass("javax.servlet.Servlet")
          .isAssignableFrom(
              sparkClassLoader.loadClass("org.glassfish.jersey.servlet.ServletContainer"));
    } catch (ClassNotFoundException | LinkageError e) {
      return false;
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
