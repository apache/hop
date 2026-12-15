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
 *
 */

package org.apache.hop.beam.engines;

import org.apache.beam.sdk.PipelineRunner;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.hop.beam.metadata.RunnerType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;

public interface IBeamPipelineEngineRunConfiguration extends IPipelineEngineRunConfiguration {

  RunnerType getRunnerType();

  /**
   * The Beam runner this configuration runs on. Each runner's run configuration lives with that
   * runner, so the shared Beam code never imports a runner class it may not have.
   *
   * @return the runner class
   */
  Class<? extends PipelineRunner<?>> getRunnerClass();

  PipelineOptions getPipelineOptions() throws HopException;

  boolean isRunningAsynchronous();

  String getUserAgent();

  String getTempLocation();

  String getStreamingHopTransformsFlushInterval();

  String getStreamingHopTransformsBufferSize();

  String getFatJar();
}
