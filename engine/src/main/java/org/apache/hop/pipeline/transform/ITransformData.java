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

package org.apache.hop.pipeline.transform;

import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;

/**
 * This defines the basic interface for the data used by a thread. This will allow us to stop
 * execution of threads and restart them later on without loosing track of the situation. Typically
 * the ITransformData implementing class will contain result sets, temporary data, caching indexes,
 * etc.
 */
public interface ITransformData {

  /**
   * Sets the status.
   *
   * @param status the new status
   */
  void setStatus(ComponentExecutionStatus status);

  /**
   * Gets the status.
   *
   * @return the status
   */
  ComponentExecutionStatus getStatus();

  /**
   * Checks if is empty.
   *
   * @return true, if is empty
   */
  boolean isEmpty();

  /**
   * Checks if is initialising.
   *
   * @return true, if is initialising
   */
  boolean isInitialising();

  /**
   * Checks if is running.
   *
   * @return true, if is running
   */
  boolean isRunning();

  /**
   * Checks if is idle.
   *
   * @return true, if is idle
   */
  boolean isIdle();

  /**
   * Checks if is finished.
   *
   * @return true, if is finished
   */
  boolean isFinished();

  /**
   * Checks if is disposed.
   *
   * @return true, if is disposed
   */
  boolean isDisposed();

  /**
   * Whether the transform runs in bundles that an engine hands it, a Beam bundle or a native Spark
   * partition, rather than on the whole stream of a local pipeline. {@code batchComplete()} then
   * ends a bundle, not the input: a writer keeps its file open and an aggregation keeps its state
   * until the last bundle. The engine reports lineage and result files, so the transform leaves
   * them out.
   *
   * <p>This does not say that other copies of the transform run at the same time and need file
   * names of their own: see {@link BaseTransform#isParallelCopy()}.
   *
   * @return true if the transform runs in bundles of an engine
   */
  boolean isBundled();

  /**
   * @param bundled true if the transform runs in bundles of an engine, see {@link #isBundled()}
   */
  void setBundled(boolean bundled);

  /**
   * The number of the bundle the transform works on, when it {@link #isBundled() runs in bundles}:
   * the bundle on Beam, the partition on native Spark.
   *
   * @return the bundle number
   */
  int getBundleNr();

  /**
   * @param bundleNr the number of the bundle the transform works on, see {@link #getBundleNr()}
   */
  void setBundleNr(int bundleNr);

  /**
   * @return {@link #isBundled()}
   * @deprecated the flag is not about Beam: use {@link #isBundled()}
   */
  @Deprecated(since = "2.21")
  default boolean isBeamContext() {
    return isBundled();
  }

  /**
   * @param beamContext see {@link #setBundled(boolean)}
   * @deprecated the flag is not about Beam: use {@link #setBundled(boolean)}
   */
  @Deprecated(since = "2.21")
  default void setBeamContext(boolean beamContext) {
    setBundled(beamContext);
  }

  /**
   * @return {@link #getBundleNr()}
   * @deprecated the number is not about Beam: use {@link #getBundleNr()}
   */
  @Deprecated(since = "2.21")
  default int getBeamBundleNr() {
    return getBundleNr();
  }

  /**
   * @param beamBundleNr see {@link #setBundleNr(int)}
   * @deprecated the number is not about Beam: use {@link #setBundleNr(int)}
   */
  @Deprecated(since = "2.21")
  default void setBeamBundleNr(int beamBundleNr) {
    setBundleNr(beamBundleNr);
  }
}
