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

package org.apache.hop.pipeline.source;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfsNamespace;
import org.apache.hop.core.vfs.HopVfsNamespaces;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Pull adapter for engines which schedule a bounded source split as an independent task. */
public final class SplitSourceReader implements AutoCloseable {
  private final ReaderPipeline pipeline;
  private final ITransform transform;
  private Object[] current;
  private IRowMeta rowMeta;
  private boolean eof;
  private boolean closed;

  private SplitSourceReader(ReaderPipeline pipeline, ITransform transform) {
    this.pipeline = pipeline;
    this.transform = transform;
    transform.addRowListener(
        new RowAdapter() {
          @Override
          public void rowWrittenEvent(IRowMeta meta, Object[] row)
              throws org.apache.hop.core.exception.HopTransformException {
            if (current != null) {
              throw new org.apache.hop.core.exception.HopTransformException(
                  "A split source emitted more than one row per call");
            }
            current = row;
            rowMeta = meta;
          }
        });
  }

  public static SplitSourceReader open(
      String transformName,
      String pluginId,
      String transformXml,
      SourceSplit split,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    final var meta =
        PluginRegistry.getInstance()
            .loadClass(TransformPluginType.class, pluginId, ITransformMeta.class);
    if (!(meta instanceof ISplittableSource)) {
      throw new HopException("Not a split source: " + pluginId);
    }
    final var node =
        XmlHandler.getSubNode(XmlHandler.loadXmlString(transformXml), TransformMeta.XML_TAG);
    if (node == null) {
      throw new HopException("Missing metadata for split source " + transformName);
    }
    meta.loadXml(node, metadataProvider);
    final var pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(transformName + " source split");
    pipelineMeta.setMetadataProvider(metadataProvider);
    final var transformMeta = new TransformMeta(transformName, meta);
    transformMeta.setTransformPluginId(pluginId);
    pipelineMeta.addTransform(transformMeta);
    final var pipeline = new ReaderPipeline(pipelineMeta, variables, split);
    try {
      pipeline.prepareExecution();
      final var transform = pipeline.getTransform(transformName, 0);
      if (transform == null || pipeline.getErrors() != 0) {
        throw new HopException("Cannot initialize split source " + transformName);
      }
      pipeline.setRunning(true);
      return new SplitSourceReader(pipeline, transform);
    } catch (HopException | RuntimeException | Error failure) {
      try {
        pipeline.closeReader();
      } catch (RuntimeException | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  public boolean advance() throws HopException {
    current = null;
    if (closed || eof) {
      return false;
    }
    final var previous = pipeline.bindReaderNamespace();
    try (final var scope = ExecutionContexts.activate(transform.getLogChannelId())) {
      while (current == null && !eof) {
        if (Thread.currentThread().isInterrupted()) {
          throw new HopException("Source split interrupted");
        }
        eof = !transform.processRow();
        if (transform.getErrors() != 0 || transform.isStopped()) {
          throw new HopException("Failure reading split of " + transform.getTransformName());
        }
      }
      return current != null;
    } finally {
      HopVfsNamespaces.restoreThread(previous);
    }
  }

  public Object[] current() {
    return current;
  }

  public IRowMeta rowMeta() {
    return rowMeta;
  }

  @Override
  public void close() {
    if (!closed) {
      closed = true;
      current = null;
      pipeline.closeReader();
    }
  }

  private static final class ReaderPipeline extends LocalPipelineEngine {
    private final SourceSplit split;

    private ReaderPipeline(PipelineMeta meta, IVariables variables, SourceSplit split) {
      super(meta, variables, new LoggingObject("source-split"));
      this.split = split;
      setPipelineType(PipelineMeta.PipelineType.SingleThreaded);
      setPreparingTransformsOnce(false);
    }

    @Override
    protected List<SourceSplit> planSourceSplits(TransformMeta transform, int copies) {
      return List.of(split);
    }

    private HopVfsNamespace bindReaderNamespace() {
      return bindExecutionVfsNamespace();
    }

    private void closeReader() {
      final var previous = bindReaderNamespace();
      try {
        setRunning(false);
        cleanup();
      } finally {
        HopVfsNamespaces.restoreThread(previous);
      }
    }
  }
}
