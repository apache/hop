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

package org.apache.hop.testing.xp;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.testing.DataSet;
import org.apache.hop.testing.PipelineUnitTest;
import org.apache.hop.testing.PipelineUnitTestDatabaseReplacement;
import org.apache.hop.testing.PipelineUnitTestSetLocation;
import org.apache.hop.testing.PipelineUnitTestTweak;
import org.apache.hop.testing.util.DataSetConst;

public class PipelineMetaModifier {

  private final IVariables variables;
  private final PipelineMeta pipelineMeta;
  private final PipelineUnitTest unitTest;

  /** The connections the unit test replaces others with, once the test pipeline is made. */
  private final Set<String> replacementConnections = new LinkedHashSet<>();

  private static final String REPLACING_TRANSFORM = "Replacing transform '";

  public PipelineMetaModifier(
      IVariables variables, PipelineMeta pipelineMeta, PipelineUnitTest unitTest) {
    this.variables = variables;
    this.pipelineMeta = pipelineMeta;
    this.unitTest = unitTest;
  }

  public PipelineMeta getTestPipeline(
      ILogChannel log, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    // OK, so now replace an input transform with a data set attached with an Injector transform...
    // However, we don't want to have the user see this so we need to copy pipeline.pipelineMeta
    // first...
    //
    // Clone seems to has problems so we'll take the long (XML) way around...
    //
    InputStream stream;
    stream =
        new ByteArrayInputStream(pipelineMeta.getXml(variables).getBytes(StandardCharsets.UTF_8));
    PipelineMeta copyPipelineMeta = new PipelineMeta(stream, metadataProvider, variables);

    // Pass the metadata references...
    //
    copyPipelineMeta.setMetadataProvider(pipelineMeta.getMetadataProvider());

    // Connections are metadata loaded by name. Rewriting the name on the test copy is what
    // transforms such as Database Lookup read at runtime. Do not call DatabaseMeta.replaceMeta():
    // findDatabase() returns either a throwaway load or the shared metadata object.
    //
    Map<String, String> connectionReplacements = new LinkedHashMap<>();
    for (PipelineUnitTestDatabaseReplacement dbReplacement : unitTest.getDatabaseReplacements()) {
      String sourceDatabaseName = variables.resolve(dbReplacement.getOriginalDatabaseName());
      String replacementDatabaseName =
          variables.resolve(dbReplacement.getReplacementDatabaseName());

      DatabaseMeta sourceDatabaseMeta =
          copyPipelineMeta.findDatabase(sourceDatabaseName, variables);
      DatabaseMeta replacementDatabaseMeta =
          copyPipelineMeta.findDatabase(replacementDatabaseName, variables);
      if (sourceDatabaseMeta == null) {
        throw new HopException(
            "Unable to find source database connection '"
                + sourceDatabaseName
                + "', can not be replaced");
      }
      if (replacementDatabaseMeta == null) {
        throw new HopException(
            "Unable to find replacement database connection '"
                + replacementDatabaseName
                + "', can not be used to replace");
      }
      connectionReplacements.put(sourceDatabaseName, replacementDatabaseName);
      replacementConnections.add(replacementDatabaseName);
    }

    int replacedFields = 0;
    if (!connectionReplacements.isEmpty()) {
      for (TransformMeta transformMeta : copyPipelineMeta.getTransforms()) {
        replacedFields +=
            HopMetadataPropertyWalker.rewriteStrings(
                transformMeta.getTransform(),
                HopMetadataPropertyType.RDBMS_CONNECTION,
                value -> replacementFor(variables, connectionReplacements, value));
      }
    }

    if (log.isDetailed()) {
      for (Map.Entry<String, String> replacement : connectionReplacements.entrySet()) {
        log.logDetailed(
            "Replaced database connection '"
                + replacement.getKey()
                + "' with connection '"
                + replacement.getValue()
                + "'");
      }
      if (!connectionReplacements.isEmpty()) {
        log.logDetailed(
            "Rewrote " + replacedFields + " relational connection reference(s) for this unit test");
      }
    }

    // Replace all transforms with an Input Data Set marker with an Injector
    // Replace all transforms with a Golden Data Set marker with a Dummy
    // Apply the tweaks to the transforms:
    //   - Bypass : replace with Dummy
    //   - Remove : remove transform and all connected hops.
    //
    // Loop over the original pipeline to allow us to safely modify the copy
    //
    List<TransformMeta> transforms = pipelineMeta.getTransforms();
    for (TransformMeta transform : transforms) {
      TransformMeta transformMeta = copyPipelineMeta.findTransform(transform.getName());
      PipelineUnitTestSetLocation inputLocation =
          unitTest.findInputLocation(transformMeta.getName());
      PipelineUnitTestSetLocation goldenLocation =
          unitTest.findGoldenLocation(transformMeta.getName());
      PipelineUnitTestTweak transformTweak = unitTest.findTweak(transformMeta.getName());

      // See if there's a unit test if the transform isn't flagged...
      //
      if (inputLocation != null) {
        handleInputDataSet(
            log, inputLocation, unitTest, pipelineMeta, transformMeta, metadataProvider);
      }

      // Capture golden data in a dummy transform instead of the regular one?
      //
      if (goldenLocation != null) {
        handleGoldenDataSet(log, goldenLocation, transformMeta, metadataProvider);
      }

      if (transformTweak != null && transformTweak.getTweak() != null) {
        switch (transformTweak.getTweak()) {
          case NONE:
            break;
          case REMOVE_TRANSFORM:
            handleTweakRemoveTransform(log, copyPipelineMeta, transformMeta);
            break;
          case BYPASS_TRANSFORM:
            handleTweakBypassTransform(log, transformMeta);
            break;
          default:
            break;
        }
      }
    }

    return copyPipelineMeta;
  }

  /**
   * Map a connection name to its replacement once. A later replacement of the replacement name does
   * not chain. Variable expressions are resolved before matching, and a match is stored as the
   * literal replacement name.
   */
  private static String replacementFor(
      IVariables variables, Map<String, String> connectionReplacements, String value) {
    if (value == null) {
      return null;
    }
    String replacement = connectionReplacements.get(variables.resolve(value));
    return replacement == null ? value : replacement;
  }

  private void handleInputDataSet(
      ILogChannel log,
      PipelineUnitTestSetLocation inputLocation,
      PipelineUnitTest unitTest,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IHopMetadataProvider metadataProvider)
      throws HopException {

    String inputSetName = inputLocation.getDataSetName();

    if (log.isDetailed()) {
      log.logDetailed(
          REPLACING_TRANSFORM
              + transformMeta.getName()
              + "' with an Injector for dataset '"
              + inputSetName
              + "'");
    }

    DataSet dataSet;
    try {
      dataSet = metadataProvider.getSerializer(DataSet.class).load(inputSetName);
    } catch (HopException e) {
      throw new HopException("Unable to load data set '" + inputSetName + "'");
    }

    // OK, this transform needs to be replaced by an Injector transform...
    // Which fields do we need to use?
    //
    final IRowMeta transformFields = DataSetConst.getTransformOutputFields(dataSet, inputLocation);

    if (log.isDetailed()) {
      log.logDetailed(
          "Input Data Set '" + inputSetName + "' Injector fields : '" + transformFields.toString());
    }

    InjectorMeta injectorMeta = new InjectorMeta();
    for (IValueMeta valueMeta : transformFields.getValueMetaList()) {
      injectorMeta
          .getInjectorFields()
          .add(
              new InjectorField(
                  valueMeta.getName(),
                  valueMeta.getTypeDesc(),
                  Integer.toString(valueMeta.getLength()),
                  Integer.toString(valueMeta.getPrecision())));
    }

    // Only the transform metadata, type...
    //
    transformMeta.setTransform(injectorMeta);
    transformMeta.setTransformPluginId(
        PluginRegistry.getInstance().getPluginId(TransformPluginType.class, injectorMeta));
  }

  private void handleGoldenDataSet(
      ILogChannel log,
      PipelineUnitTestSetLocation goldenSetName,
      TransformMeta transformMeta,
      IHopMetadataProvider metadataProvider) {

    if (log.isDetailed()) {
      log.logDetailed(
          REPLACING_TRANSFORM
              + transformMeta.getName()
              + "' with an Dummy for golden dataset '"
              + goldenSetName
              + "'");
    }

    replaceTransformWithDummy(log, transformMeta);
  }

  private void replaceTransformWithDummy(ILogChannel log, TransformMeta transformMeta) {
    DummyMeta dummyTransformMeta = new DummyMeta();
    transformMeta.setTransform(dummyTransformMeta);
    transformMeta.setTransformPluginId(
        PluginRegistry.getInstance().getPluginId(TransformPluginType.class, dummyTransformMeta));

    // Also remove partitioning or number of copies.  This makes sure that you can test on all the
    // rows, not a portion.
    //
    transformMeta.setCopies(1);

    // The default partitioning is: PARTITIONING_METHOD_NONE
    transformMeta.setTransformPartitioningMeta(new TransformPartitioningMeta());
  }

  private void handleTweakBypassTransform(ILogChannel log, TransformMeta transformMeta) {
    if (log.isDetailed()) {
      log.logDetailed(
          REPLACING_TRANSFORM
              + transformMeta.getName()
              + "' with an Dummy for Bypass transform tweak");
    }

    replaceTransformWithDummy(log, transformMeta);
  }

  private void handleTweakRemoveTransform(
      ILogChannel log, PipelineMeta copyPipelineMeta, TransformMeta transformMeta) {
    if (log.isDetailed()) {
      log.logDetailed(
          "Removing transform '" + transformMeta.getName() + "' for Remove transform tweak");
    }

    // Remove all hops connecting to the transform to be removed...
    //
    List<TransformMeta> prevTransforms = copyPipelineMeta.findPreviousTransforms(transformMeta);
    for (TransformMeta prevTransform : prevTransforms) {
      PipelineHopMeta hop = copyPipelineMeta.findPipelineHop(prevTransform, transformMeta);
      if (hop != null) {
        int hopIndex = copyPipelineMeta.indexOfPipelineHop(hop);
        copyPipelineMeta.removePipelineHop(hopIndex);
      }
    }
    List<TransformMeta> nextTransforms = copyPipelineMeta.findNextTransforms(transformMeta);
    for (TransformMeta nextTransform : nextTransforms) {
      PipelineHopMeta hop = copyPipelineMeta.findPipelineHop(transformMeta, nextTransform);
      if (hop != null) {
        int hopIndex = copyPipelineMeta.indexOfPipelineHop(hop);
        copyPipelineMeta.removePipelineHop(hopIndex);
      }
    }

    int idx = copyPipelineMeta.indexOfTransform(transformMeta);
    if (idx >= 0) {
      copyPipelineMeta.removeTransform(idx);
    }
  }

  /**
   * Gets pipelineMeta
   *
   * @return value of pipelineMeta
   */
  public PipelineMeta getPipelineMeta() {
    return pipelineMeta;
  }

  /**
   * Gets unitTest
   *
   * @return value of unitTest
   */
  public PipelineUnitTest getUnitTest() {
    return unitTest;
  }

  /** The names of the connections the unit test replaces others with, resolved. */
  public Set<String> getReplacementConnections() {
    return replacementConnections;
  }
}
