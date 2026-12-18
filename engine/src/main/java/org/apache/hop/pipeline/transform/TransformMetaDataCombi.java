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

import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;

public class TransformMetaDataCombi {

  private final AtomicBoolean disposalAnnounced = new AtomicBoolean();

  public boolean isDisposalAnnounced() {
    return disposalAnnounced.get();
  }

  /** Observes disposal once for this local copy, before pipeline waiters are released. */
  public void announceDisposal() {
    if (!disposalAnnounced.compareAndSet(false, true)) {
      return;
    }
    final var log = transform.getLogChannel();
    ExtensionPointHandler.observe(
        log, transform.getPipeline(), HopExtensionPoint.TransformDisposed, this);
  }

  public TransformMeta transformMeta;
  public String transformName;
  public int copy;

  public ITransform transform;
  public ITransformMeta meta;
  public ITransformData data;

  /** Initialization threw even when it did not set a transform error counter. */
  public volatile boolean initFailed;

  /**
   * The transform's init() succeeded. A transform is initialized once: a {@link
   * org.apache.hop.pipeline.SingleThreadedPipelineExecutor} of a prepared pipeline leaves it alone.
   */
  public volatile boolean initialized;

  public String toString() {
    return transform.toString();
  }
}
