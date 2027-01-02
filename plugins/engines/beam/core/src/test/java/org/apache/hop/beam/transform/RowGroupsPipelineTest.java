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

package org.apache.hop.beam.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.hop.beam.metadata.FileDefinition;
import org.apache.hop.beam.pipeline.HopPipelineMetaToBeamPipelineConverter;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.beam.transforms.io.BeamOutputMeta;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.uniquerowsbyhashset.UniqueRowsByHashSetMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Unique rows (HashSet) on Beam: groups of rows with the same key, spread over the workers. */
class RowGroupsPipelineTest extends SingleTransformPipelineTestBase {

  private static final String CUSTOMERS_TWICE = "/tmp/customers/io/customers-twice.txt";

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void registerTheTransform() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            UniqueRowsByHashSetMeta.class.getName(), TransformPluginType.class, Transform.class);
    List<String> customers = Files.readAllLines(new File(INPUT_CUSTOMERS_FILE).toPath());
    Files.write(
        new File(CUSTOMERS_TWICE).toPath(),
        Stream.concat(customers.stream(), customers.stream()).toList());
  }

  /** Every state comes out once, also when the transform is set to run on one worker. */
  @ParameterizedTest
  @ValueSource(strings = {"1", "SINGLE_BEAM"})
  void everyKeyComesOutOnce(String copies) throws Exception {
    PipelineMeta pipelineMeta = pipeline(CUSTOMERS_TWICE, "stateCode");
    pipelineMeta.findTransform("unique").setCopiesString(copies);

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEquals(states(), new HashSet<>(states(lines)));
    assertEquals(states().size(), lines.size(), "one row per state: " + lines);
  }

  /** Without compare fields every field counts. */
  @Test
  void withoutCompareFieldsWholeRowsAreCompared() throws Exception {
    List<String> lines = runAndGetOutputLines(pipeline(CUSTOMERS_TWICE));

    assertEquals(100, lines.size());
    assertEquals(100, new HashSet<>(lines).size());
  }

  /** The duplicates go to the error hop: no row is lost. */
  @Test
  void duplicatesGoToTheErrorHop() throws Exception {
    PipelineMeta pipelineMeta = pipeline(CUSTOMERS_TWICE, "stateCode");
    TransformMeta unique = pipelineMeta.findTransform("unique");
    ((UniqueRowsByHashSetMeta) unique.getTransform()).setRejectDuplicateRow(true);
    TransformMeta duplicates = output("DUPLICATES", "duplicates");
    pipelineMeta.addTransform(duplicates);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(unique, duplicates));
    TransformErrorMeta errorMeta =
        new TransformErrorMeta(
            unique, duplicates, "nr_errors", "error_description", "error_fields", "error_codes");
    errorMeta.setEnabled(true);
    unique.setTransformErrorMeta(errorMeta);

    List<String> rows = new ArrayList<>();
    List<String> errorRows = new ArrayList<>();
    for (File file : runAndGetOutputFiles(pipelineMeta)) {
      List<String> target = file.getName().startsWith("duplicates") ? errorRows : rows;
      target.addAll(Files.readAllLines(file.toPath()).stream().filter(l -> !l.isBlank()).toList());
    }

    assertEquals(states().size(), rows.size());
    assertEquals(200 - states().size(), errorRows.size());
    errorRows.forEach(line -> assertTrue(line.endsWith("UNRH001"), line));
  }

  /** One worker gets all rows only when the transform is set to run once. */
  @Test
  void theGroupsAreSpreadUnlessTheTransformRunsOnce() throws Exception {
    PipelineMeta pipelineMeta = pipeline(CUSTOMERS_TWICE, "stateCode");
    List<String> spread = beamTransforms(pipelineMeta);
    pipelineMeta.findTransform("unique").setCopiesString("SINGLE_BEAM");
    List<String> single = beamTransforms(pipelineMeta);

    assertTrue(
        contains(spread, "(rows in groups)") && !contains(spread, "(all rows)"), "" + spread);
    assertTrue(
        !contains(single, "(rows in groups)") && contains(single, "(all rows)"), "" + single);
  }

  @Test
  void aCompareFieldThatIsNotInTheInputIsNamed() throws Exception {
    PipelineMeta pipelineMeta = pipeline(CUSTOMERS_TWICE, "country");

    Exception failure = assertThrows(Exception.class, () -> beamTransforms(pipelineMeta));

    StringBuilder messages = new StringBuilder();
    for (Throwable t = failure; t != null; t = t.getCause()) {
      messages.append(t.getMessage()).append('\n');
    }
    assertTrue(messages.toString().contains("Field 'country'"), messages.toString());
  }

  private static boolean contains(List<String> names, String text) {
    return names.stream().anyMatch(name -> name.contains(text));
  }

  /** The Beam transforms the pipeline is translated to. */
  private List<String> beamTransforms(PipelineMeta pipelineMeta) throws Exception {
    Pipeline pipeline =
        new HopPipelineMetaToBeamPipelineConverter(
                variables, pipelineMeta, metadataProvider, NAME_RUN_CONFIG, List.of(), null)
            .createPipeline();
    List<String> names = new ArrayList<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            names.add(node.getFullName());
          }
        });
    return names;
  }

  private static Set<String> states() throws Exception {
    Set<String> states = new HashSet<>();
    for (String line : Files.readAllLines(new File(INPUT_CUSTOMERS_FILE).toPath())) {
      if (!line.isBlank()) {
        states.add(line.split(";")[8].trim());
      }
    }
    return states;
  }

  private static List<String> states(List<String> lines) {
    return lines.stream().map(line -> line.split(",")[8].trim()).toList();
  }

  private static TransformMeta output(String name, String prefix) {
    BeamOutputMeta outputMeta = new BeamOutputMeta();
    outputMeta.setOutputLocation(OUTPUT_FOLDER);
    outputMeta.setFileDefinitionName(null);
    outputMeta.setFilePrefix(prefix);
    outputMeta.setFileSuffix(".csv");
    outputMeta.setWindowed(false);
    TransformMeta output = new TransformMeta(name, outputMeta);
    output.setTransformPluginId("BeamOutput");
    return output;
  }

  /** INPUT -> unique -> OUTPUT. */
  private PipelineMeta pipeline(String inputFile, String... compareFields) throws Exception {
    FileDefinition fileDefinition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(fileDefinition);
    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(inputFile);
    inputMeta.setFileDefinitionName(fileDefinition.getName());
    TransformMeta input = new TransformMeta("INPUT", inputMeta);
    input.setTransformPluginId("BeamInput");

    UniqueRowsByHashSetMeta uniqueMeta = new UniqueRowsByHashSetMeta();
    uniqueMeta.setStoreValues(true);
    List<UniqueRowsByHashSetMeta.CompareField> fields = new ArrayList<>();
    for (String compareField : compareFields) {
      UniqueRowsByHashSetMeta.CompareField field = new UniqueRowsByHashSetMeta.CompareField();
      field.setName(compareField);
      fields.add(field);
    }
    uniqueMeta.setCompareFields(fields);
    TransformMeta unique = new TransformMeta("unique", uniqueMeta);
    unique.setTransformPluginId("UniqueRowsByHashSet");
    TransformMeta output = output("OUTPUT", "unique");

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("row-groups");
    pipelineMeta.setMetadataProvider(metadataProvider);
    pipelineMeta.addTransform(input);
    pipelineMeta.addTransform(unique);
    pipelineMeta.addTransform(output);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(input, unique));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(unique, output));
    return pipelineMeta;
  }
}
