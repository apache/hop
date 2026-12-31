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
package org.apache.hop.pipeline.transforms.mapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.multimapping.MultiMappingMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A mapping prepares its child pipeline while it gets ready, and starts it with its first row. When
 * it is stopped in between, the transforms of the child still have to give back what they took.
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class MappingStoppedBeforeItStartsTest {

  private static final AtomicInteger CONNECTIONS = new AtomicInteger();
  private static final AtomicInteger OPENED = new AtomicInteger();

  @TempDir Path tempDir;

  @Transform(
      id = "MappingTestConnecting",
      name = "Connecting",
      image = "",
      categoryDescription = "")
  public static class ConnectingMeta extends BaseTransformMeta<Connecting, BaseTransformData> {
    @Override
    public BaseTransformData createTransformData() {
      return new BaseTransformData() {};
    }
  }

  /** Connects while it gets ready, as a transform on a database does. */
  public static class Connecting extends BaseTransform<ConnectingMeta, BaseTransformData> {
    public Connecting(
        TransformMeta transformMeta,
        ConnectingMeta meta,
        BaseTransformData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean init() {
      CONNECTIONS.incrementAndGet();
      OPENED.incrementAndGet();
      return super.init();
    }

    @Override
    public boolean processRow() {
      setOutputDone();
      return false;
    }

    @Override
    public void dispose() {
      CONNECTIONS.decrementAndGet();
      super.dispose();
    }
  }

  static List<ITransformMeta> mappings() {
    SimpleMappingMeta simple = new SimpleMappingMeta();
    simple.setNoInput(true);
    simple.setNoOutput(true);
    return List.of(simple, new MultiMappingMeta());
  }

  @BeforeEach
  void setUp() throws Exception {
    TransformPluginType.getInstance().registerClassPathPlugin(ConnectingMeta.class);
    CONNECTIONS.set(0);
    OPENED.set(0);
  }

  @ParameterizedTest
  @MethodSource("mappings")
  void theChildPipelineGivesBackItsConnections(ITransformMeta mapping) throws Exception {
    LocalPipelineEngine pipeline = parentOf(mapping);

    pipeline.prepareExecution();
    assertEquals(1, CONNECTIONS.get());
    pipeline.stopAll();
    pipeline.startThreads();
    pipeline.waitUntilFinished();

    assertEquals(0, CONNECTIONS.get());
    assertEquals(0, pipeline.getErrors());
  }

  @ParameterizedTest
  @MethodSource("mappings")
  void aMappingThatRunsGivesThemBackOnce(ITransformMeta mapping) throws Exception {
    LocalPipelineEngine pipeline = parentOf(mapping);

    pipeline.execute();
    pipeline.waitUntilFinished();

    assertTrue(OPENED.get() > 0);
    assertEquals(0, CONNECTIONS.get());
    assertEquals(0, pipeline.getErrors());
  }

  /** A pipeline with this mapping, whose child has one transform that connects. */
  private LocalPipelineEngine parentOf(ITransformMeta mapping) throws Exception {
    PipelineMeta child = new PipelineMeta();
    child.setName("child");
    child.addTransform(new TransformMeta("Connecting", new ConnectingMeta()));
    Path file = tempDir.resolve("child.hpl");
    Files.writeString(file, child.getXml(new Variables()));
    ((TransformWithMappingMeta<?, ?>) mapping).setFilename(file.toString());

    PipelineMeta parent = new PipelineMeta();
    parent.setName("parent");
    parent.addTransform(new TransformMeta("Mapping", mapping));
    LocalPipelineEngine pipeline = new LocalPipelineEngine(parent);
    pipeline.setMetadataProvider(new MemoryMetadataProvider());
    return pipeline;
  }
}
