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

package org.apache.hop.beam.core.source;

import java.io.IOException;
import java.io.Serial;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.io.BoundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.apache.hop.beam.core.shared.VariableValue;
import org.apache.hop.beam.core.util.HopBeamUtil;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.DeclaredRowLayout;
import org.apache.hop.pipeline.source.SourceSplit;
import org.apache.hop.pipeline.source.SplitSourceReader;

/** A bounded Beam read over the splits a Hop source planned on the driver. */
public final class HopSplitBoundedSource extends BoundedSource<HopRow> {
  @Serial private static final long serialVersionUID = 1L;

  private final String transformName;
  private final String pluginId;
  private final String transformXml;
  private final List<SourceSplit> splits;
  private final List<VariableValue> variableValues;
  private final String metastoreJson;
  private final String rowMetaJson;

  public HopSplitBoundedSource(
      String transformName,
      String pluginId,
      String transformXml,
      List<SourceSplit> splits,
      List<VariableValue> variableValues,
      String metastoreJson,
      String rowMetaJson) {
    this.transformName = transformName;
    this.pluginId = pluginId;
    this.transformXml = transformXml;
    this.splits = List.copyOf(splits);
    this.variableValues = List.copyOf(variableValues);
    this.metastoreJson = metastoreJson;
    this.rowMetaJson = rowMetaJson;
  }

  @Override
  public List<HopSplitBoundedSource> split(long desiredBundleSizeBytes, PipelineOptions options) {
    // Hop owns split boundaries. A leaf must not be subdivided or planned again.
    if (splits.size() <= 1) {
      return List.of(this);
    }
    List<HopSplitBoundedSource> sources = new ArrayList<>(splits.size());
    for (SourceSplit split : splits) {
      sources.add(
          new HopSplitBoundedSource(
              transformName,
              pluginId,
              transformXml,
              List.of(split),
              variableValues,
              metastoreJson,
              rowMetaJson));
    }
    return sources;
  }

  @Override
  public long getEstimatedSizeBytes(PipelineOptions options) {
    // Range lengths are only a rough size hint; the source decides what the offsets mean.
    long size = 0;
    for (SourceSplit split : splits) {
      final var length = split.end() - split.start();
      if (Long.MAX_VALUE - size < length) {
        return Long.MAX_VALUE;
      }
      size += length;
    }
    return size;
  }

  @Override
  public Coder<HopRow> getOutputCoder() {
    return new HopRowCoder();
  }

  @Override
  public BoundedReader<HopRow> createReader(PipelineOptions options) {
    return new Reader(this);
  }

  private static final class Reader extends BoundedReader<HopRow> {
    private final HopSplitBoundedSource source;
    private int nextSplit;
    private IVariables variables;
    private IHopMetadataProvider metadataProvider;
    private DeclaredRowLayout layout;
    private SplitSourceReader splitReader;
    private HopRow current;
    private boolean closed;

    private Reader(HopSplitBoundedSource source) {
      this.source = source;
    }

    @Override
    public boolean start() throws IOException {
      try {
        BeamHop.init();
        variables = new Variables();
        for (VariableValue value : source.variableValues) {
          if (StringUtils.isNotEmpty(value.getVariable())) {
            variables.setVariable(value.getVariable(), value.getValue());
          }
        }
        metadataProvider = new SerializableMetadataProvider(source.metastoreJson);
        layout =
            new DeclaredRowLayout(
                source.transformName,
                "its main output",
                JsonRowMeta.fromJson(source.rowMetaJson),
                true,
                LogChannel.GENERAL);
      } catch (Exception e) {
        throw new IOException("Unable to initialize Hop source '" + source.transformName + "'", e);
      }
      return advance();
    }

    @Override
    public boolean advance() throws IOException {
      current = null;
      try {
        // A runner can also read the original (unsplit) source. Open its splits one at a time.
        while (!closed) {
          if (splitReader == null) {
            if (nextSplit == source.splits.size()) {
              return false;
            }
            splitReader =
                SplitSourceReader.open(
                    source.transformName,
                    source.pluginId,
                    source.transformXml,
                    source.splits.get(nextSplit++),
                    variables,
                    metadataProvider);
          }
          if (splitReader.advance()) {
            final var written = splitReader.rowMeta();
            final var normal = HopBeamUtil.toNormalStorage(written, splitReader.current());
            // Trim to the declared layout and detach from any array reused by the Hop reader.
            current = new HopRow(Arrays.copyOf(layout.toDeclared(written, normal), layout.size()));
            return true;
          }
          closeSplit();
        }
        return false;
      } catch (Exception e) {
        IOException failure =
            new IOException("Unable to read Hop source '" + source.transformName + "'", e);
        try {
          close();
        } catch (IOException closeFailure) {
          failure.addSuppressed(closeFailure);
        }
        throw failure;
      }
    }

    @Override
    public HopRow getCurrent() {
      if (current == null) {
        throw new NoSuchElementException();
      }
      return current;
    }

    @Override
    public HopSplitBoundedSource getCurrentSource() {
      return source;
    }

    @Override
    public void close() throws IOException {
      closed = true;
      current = null;
      closeSplit();
    }

    private void closeSplit() throws IOException {
      if (splitReader != null) {
        SplitSourceReader reader = splitReader;
        splitReader = null;
        try {
          reader.close();
        } catch (Exception e) {
          throw new IOException("Unable to close Hop source '" + source.transformName + "'", e);
        }
      }
    }
  }
}
