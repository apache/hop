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

package org.apache.hop.pipeline.transforms.metainject;

import java.io.OutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.Result;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.injection.InjectionSupported;
import org.apache.hop.core.injection.bean.BeanInjectionInfo;
import org.apache.hop.core.injection.bean.BeanInjector;
import org.apache.hop.core.parameters.SubExecutionParameters;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.ExecutorUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.inject.HopMetadataInjector;
import org.apache.hop.metadata.util.ReflectionUtil;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RowProducer;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Read a simple CSV file Just output Strings found in the file... */
public class MetaInject extends BaseTransform<MetaInjectMeta, MetaInjectData> {
  private static final Class<?> PKG = MetaInject.class;

  /** Legacy injection target key, replaced by {@link #CONDITION_STREAM_BEHAVIOR_INJECTION_KEY}. */
  private static final String LEGACY_ALLOW_EMPTY_STREAM_INJECTION_KEY =
      "ALLOW_EMPTY_STREAM_ON_EXECUTION";

  /** Current injection target key for {@link ConditionStreamBehavior}. */
  private static final String CONDITION_STREAM_BEHAVIOR_INJECTION_KEY = "CONDITION_STREAM_BEHAVIOR";

  public MetaInject(
      TransformMeta transformMeta,
      MetaInjectMeta meta,
      MetaInjectData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline trans) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, trans);
  }

  /**
   * Decides whether execution should be skipped based on the stream state and the configured {@link
   * ConditionStreamBehavior}.
   *
   * @param receivedRows {@code true} when at least one input stream produced a row.
   * @param hasEmptyList {@code true} when at least one input stream produced no rows.
   * @param behavior The configured {@link ConditionStreamBehavior}.
   * @return {@code true} when the template execution must be skipped.
   */
  static boolean shouldSkipExecution(
      boolean receivedRows, boolean hasEmptyList, ConditionStreamBehavior behavior) {
    return (!receivedRows && !behavior.allowsAllEmpty())
        || (hasEmptyList && behavior.requiresAllNonEmpty());
  }

  @Override
  public boolean processRow() throws HopException {
    // Read the data from all input transforms and keep it in memory...
    // Skip the transform from which we stream data. Keep that available for runtime action.
    //
    data.rowMap = new HashMap<>();
    data.receivedRows = false;
    data.hasEmptyList = false;

    // If there are no previous transforms we will set receivedRows to true. This allows execution
    // using constants only
    if (getPipelineMeta().getPrevTransformNames(getTransformMeta()).length == 0) {
      data.receivedRows = true;
    }

    readDataFromSourceTransforms();

    injectMetadataIntoTemplateTransforms();

    // Check if all previous transforms are returning data. The ConditionStreamBehavior controls
    // whether empty streams are tolerated: ALL_NON_EMPTY requires every stream to have data,
    // AT_LEAST_ONE_NON_EMPTY runs as soon as one stream has data, and ALWAYS runs even when every
    // stream is empty (e.g. templates relying on constant mappings alone).
    //
    if (shouldSkipExecution(
        data.receivedRows, data.hasEmptyList, meta.getConditionStreamBehavior())) {
      setOutputDone();
      return false;
    }

    postInjectionHandling();

    if (!meta.isNoExecution()) {
      executeTemplatePipeline();
    }

    // We let the pipeline complete its execution to allow for any customizations to MDI to
    // happen in the init methods of transforms.
    //
    String targetFile = resolve(meta.getTargetFile());
    if (!Utils.isEmpty(targetFile)) {
      writeInjectedHpl(targetFile);
    }

    // All done!
    setOutputDone();

    return false;
  }

  private void executeTemplatePipeline() throws HopException {
    // Now we can execute this modified transformation metadata.
    //
    final Pipeline injectPipeline = createInjectPipeline();
    injectPipeline.setParentPipeline(getPipeline());
    injectPipeline.setMetadataProvider(getMetadataProvider());
    if (getPipeline().getParentWorkflow() != null) {
      injectPipeline.setParentWorkflow(getPipeline().getParentWorkflow());
    }

    // Copy all variables over...
    //
    injectPipeline.copyFrom(this);

    // Copy parameter definitions with empty values.
    // Then set those parameters to the values if have any.

    injectPipeline.copyParametersFromDefinitions(data.pipelineMeta);

    // The template resolves its parameters like any other child pipeline: a value on the
    // Parameters tab wins, then the parent's value of the same name when that option is on,
    // then the template's own default.
    //
    List<MetaInjectParameter> injectParameters =
        meta.getParameters() == null ? new ArrayList<>() : meta.getParameters();
    List<String> names = new ArrayList<>();
    List<String> values = new ArrayList<>();
    for (MetaInjectParameter parameter : injectParameters) {
      if (StringUtils.isNotEmpty(parameter.getVariable())
          && StringUtils.isNotEmpty(Const.trim(parameter.getInput()))) {
        names.add(parameter.getVariable());
        values.add(Const.NVL(resolve(parameter.getInput()), ""));
      }
    }
    SubExecutionParameters.activate(
        injectPipeline,
        injectPipeline,
        this,
        injectPipeline.listParameters(),
        names.toArray(new String[0]),
        values.toArray(new String[0]),
        meta.isInheritingAllVariables(),
        false);

    getPipeline().addExecutionStoppedListener(e -> injectPipeline.stopAll());

    injectPipeline.setLogLevel(getLogLevel());

    // Parameters get activated below so we need to make sure they have values
    //
    injectPipeline.prepareExecution();

    // See if we need to stream some data over...
    //
    RowProducer rowProducer =
        data.streaming ? injectPipeline.addRowProducer(data.streamingTargetTransformName, 0) : null;

    // Finally, add the mapping transformation to the active sub-transformations
    // map in the parent transformation
    //
    getPipeline().addActiveSubPipeline(getTransformName(), injectPipeline);

    if (!Utils.isEmpty(meta.getSourceTransformName())) {
      handleReadingFromSourceTransform(injectPipeline);
    }

    // Told when the template is done, so that the wait below ends at that moment and not up to
    // 50 ms later.
    CountDownLatch templateFinished = new CountDownLatch(1);
    injectPipeline.addExecutionFinishedListener(e -> templateFinished.countDown());
    injectPipeline.addExecutionStoppedListener(e -> templateFinished.countDown());

    injectPipeline.startThreads();

    Future<HopTransformException> steamingFuture = handleStreamingToTargetTransform(rowProducer);

    // Wait until the child transformation finished processing...
    //
    while (!injectPipeline.isFinished() && !injectPipeline.isStopped() && !isStopped()) {
      copyResult(injectPipeline);

      // Wait a little bit: until the template is done, or to bring the line counters up to date.
      try {
        if (templateFinished.await(50, TimeUnit.MILLISECONDS)) {
          break;
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    copyResult(injectPipeline);
    waitUntilFinished(injectPipeline);
    try {
      if (steamingFuture != null && steamingFuture.get() != null) {
        throw steamingFuture.get();
      }
    } catch (ExecutionException ignore) {
      // Ignore
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private Future<HopTransformException> handleStreamingToTargetTransform(RowProducer rowProducer)
      throws HopException {
    Future<HopTransformException> steamingFuture = null;
    if (data.streaming) {
      // Deplete all the rows from the parent transformation into the modified transformation
      //
      IRowSet rowSet = findInputRowSet(data.streamingSourceTransformName);
      if (rowSet == null) {
        throw new HopException(
            "Unable to find transform '"
                + data.streamingSourceTransformName
                + "' to stream data from");
      }
      steamingFuture = ExecutorUtil.getExecutor().submit(() -> putRows(rowSet, rowProducer));
    }
    return steamingFuture;
  }

  private void handleReadingFromSourceTransform(Pipeline injectPipeline) throws HopException {
    ITransform transformInterface = injectPipeline.getTransform(meta.getSourceTransformName(), 0);
    if (transformInterface == null) {
      throw new HopException(
          "Unable to find transform '" + meta.getSourceTransformName() + "' to read from.");
    }
    transformInterface.addRowListener(
        new RowAdapter() {
          @Override
          public void rowWrittenEvent(IRowMeta rowMeta, Object[] row) throws HopTransformException {
            // Just pass along the data as output of this transform...
            //
            MetaInject.this.putRow(rowMeta, row);
          }
        });
  }

  private void postInjectionHandling() {
    List<TransformMeta> targetTransforms = data.pipelineMeta.getTransforms();
    for (Entry<String, ITransformMeta> en : data.transformInjectionMetasMap.entrySet()) {
      en.getValue().resetTransformIoMeta();
      en.getValue().searchInfoAndTargetTransforms(targetTransforms);
    }

    for (String targetTransformName : data.transformInjectionMetasMap.keySet()) {
      if (!data.transformInjectionMetasMap.containsKey(targetTransformName)) {
        TransformMeta targetTransform =
            TransformMeta.findTransform(targetTransforms, targetTransformName);
        if (targetTransform != null) {
          targetTransform.getTransform().searchInfoAndTargetTransforms(targetTransforms);
        }
      }
    }
  }

  private void readDataFromSourceTransforms() throws HopTransformException {
    for (String prevTransformName : getPipelineMeta().getPrevTransformNames(getTransformMeta())) {
      // Don't read from the streaming source transform
      //
      if (!data.streaming
          || !prevTransformName.equalsIgnoreCase(data.streamingSourceTransformName)) {
        List<RowMetaAndData> list = new ArrayList<>();
        IRowSet rowSet = findInputRowSet(prevTransformName);
        Object[] row = getRowFrom(rowSet);
        while (row != null) {
          RowMetaAndData rd = new RowMetaAndData();
          rd.setRowMeta(rowSet.getRowMeta());
          rd.setData(row);
          list.add(rd);

          row = getRowFrom(rowSet);
        }
        if (!list.isEmpty()) {
          data.receivedRows = true;
          data.rowMap.put(prevTransformName, list);
        } else {
          data.hasEmptyList = true;
        }
      }
    }
  }

  private void injectMetadataIntoTemplateTransforms() throws HopException {
    for (Entry<String, ITransformMeta> entry : data.transformInjectionMetasMap.entrySet()) {
      String targetTransformName = entry.getKey();
      ITransformMeta targetTransformMeta = entry.getValue();

      checkInjectionSupported(targetTransformMeta.getClass());

      InjectionSupported annotation =
          targetTransformMeta.getClass().getAnnotation(InjectionSupported.class);
      if (annotation == null) {
        // Injects using @HopMetadataProperty annotations.
        injectMetadataIntoTemplateTransform(targetTransformMeta, targetTransformName);
      } else {
        // Old style metadata injection (Legacy)
        newInjection(targetTransformName, targetTransformMeta);
        newInjectionConstants(this, targetTransformName, targetTransformMeta);
      }
    }
  }

  private void checkInjectionSupported(Class<?> clazz) throws HopException {
    InjectionSupported annotation = clazz.getAnnotation(InjectionSupported.class);
    if (annotation != null) {
      return;
    }

    // See if there are any Hop metadata properties we can use...
    //
    for (Field field : ReflectionUtil.findAllFields(clazz)) {
      HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
      if (property != null) {
        return;
      }
    }
    throw new HopException("Injection is not supported for class " + clazz.getSimpleName());
  }

  private void injectMetadataIntoTemplateTransform(
      ITransformMeta targetTransformMeta, String targetTransformName) throws HopException {
    // Find the injection key-to-group mapping
    //
    Map<String, Set<String>> injectionKeyGroupMap =
        HopMetadataInjector.findInjectionGroupKeys(targetTransformMeta.getClass());

    // Which keys need injection into the class (not group rows of data)?
    //
    Map<String, Object> injectionKeyData = new HashMap<>();

    // These are the values to inject into keys belonging to the groups.
    //
    Map<String, RowBuffer> injectionGroupData = new HashMap<>();
    Map<String, List<GroupColumn>> groupColumnsMap = new HashMap<>();

    // We already have the rows.  We just need to rename the fields to the injection key
    //
    for (MetaInjectMapping mapping : meta.getMappings()) {
      collectDataForOneMapping(
          targetTransformName,
          mapping,
          injectionKeyGroupMap,
          groupColumnsMap,
          injectionGroupData,
          injectionKeyData,
          targetTransformMeta.getClass());
    }

    for (Entry<String, List<GroupColumn>> e : groupColumnsMap.entrySet()) {
      String groupKey = e.getKey();
      RowBuffer rowBuffer = buildGroupRowBuffer(e.getValue(), data.rowMap);

      // A group can mix streamed keys and constant keys. Merge them
      RowBuffer constantBuffer = injectionGroupData.get(groupKey);
      if (constantBuffer != null) {
        mergeConstantsIntoGroupBuffer(rowBuffer, constantBuffer);
      }
      injectionGroupData.put(groupKey, rowBuffer);
    }

    // Now everything is ready to be injected into the target transform
    //
    if (!injectionKeyData.isEmpty() || !injectionGroupData.isEmpty()) {
      HopMetadataInjector.inject(
          metadataProvider, targetTransformMeta, injectionKeyData, injectionGroupData);
    }
  }

  void collectDataForOneMapping(
      String targetTransformName,
      MetaInjectMapping mapping,
      Map<String, Set<String>> injectionKeyGroupMap,
      Map<String, List<GroupColumn>> groupColumnsMap,
      Map<String, RowBuffer> injectionGroupData,
      Map<String, Object> injectionKeyData,
      Class<?> targetMetaClass)
      throws HopException {
    if (!targetTransformName.equalsIgnoreCase(mapping.getTargetTransformName())) {
      // Covered elsewhere.
      return;
    }
    List<RowMetaAndData> sourceRows = data.rowMap.get(mapping.getSourceTransformName());

    // A mapping may target a legacy injection key (e.g. ALLOW_EMPTY_STREAM_ON_EXECUTION) that
    // before the property was renamed mapped to a @HopMetadataProperty field. Resolve it up front
    // so that lookupGroupKey and isTopLevelInjectionKey below, which test membership against the
    // current keys, see the normalized key. collectInjectionKeyValue re-resolves internally, which
    // is idempotent.
    //
    String targetAttributeKey = resolveInjectionKey(mapping);

    // To which group does this belong?
    //
    String groupKey = lookupGroupKey(injectionKeyGroupMap, targetAttributeKey);
    if (groupKey != null) {
      if (sourceRows != null && !sourceRows.isEmpty()) {
        // We need to collect the data for the mapping
        //
        collectDataForOneMappingGroup(mapping, groupColumnsMap, groupKey, sourceRows);
      } else {
        // See if this is a constant without a source
        //
        if (StringUtils.isEmpty(mapping.getSourceTransformName())) {
          addConstantToGroupData(this, mapping, injectionGroupData, groupKey);
        }
      }
    } else if (mapping.isTargetDetail()) {
      // Detail flag is often used for grouped (list) keys. Scalar HopMetadataProperty keys (e.g.
      // ExecSqlRow UPDATE_STATS) are not part of any injection group; treat them as simple keys.
      //
      if (HopMetadataInjector.isTopLevelInjectionKey(targetMetaClass, targetAttributeKey)) {
        collectInjectionKeyValue(this, mapping, sourceRows, injectionKeyData);
      } else {
        logBasic(
            BaseMessages.getString(
                PKG,
                "MetaInject.TargetKeyNotFound.Warning",
                targetAttributeKey,
                targetTransformName));
      }
    } else {
      // A simple property from the first row.
      // This also captures the "Constant" mappings where we don't have source rows to feed the
      // injection.
      //
      collectInjectionKeyValue(this, mapping, sourceRows, injectionKeyData);
    }
  }

  // Package-private for unit testing (see MetaInjectTest).
  static void collectDataForOneMappingGroup(
      MetaInjectMapping mapping,
      Map<String, List<GroupColumn>> groupColumnsMap,
      String groupKey,
      List<RowMetaAndData> sourceRows)
      throws HopTransformException {
    IRowMeta sourceRowMeta = sourceRows.getFirst().getRowMeta();
    int index = sourceRowMeta.indexOfValue(mapping.getSourceField());
    if (index < 0) {
      throw new HopTransformException(
          "The field '"
              + mapping.getSourceField()
              + "' from transform '"
              + mapping.getSourceTransformName()
              + "' to inject could not be found");
    }
    groupColumnsMap
        .computeIfAbsent(groupKey, f -> new ArrayList<>())
        .add(
            new GroupColumn(
                mapping.getTargetAttributeKey(), mapping.getSourceTransformName(), index));
  }

  /**
   * Build the row buffer for a single injection group by reading each column from its own source
   * transform and zipping them together by row index. Columns may come from different source
   * transforms with different row counts; shorter columns leave a {@code null} (which the injector
   * skips) for the missing rows.
   */
  static RowBuffer buildGroupRowBuffer(
      List<GroupColumn> columns, Map<String, List<RowMetaAndData>> rowMap) {
    // Build the group's row layout (one value per column, named after its injection key) and find
    // the longest column so every row of every source is represented.
    //
    RowMeta groupRowMeta = new RowMeta();
    int rowCount = 0;
    for (GroupColumn column : columns) {
      List<RowMetaAndData> sourceRows = rowMap.get(column.sourceTransformName());
      IValueMeta valueMeta =
          sourceRows.getFirst().getRowMeta().getValueMeta(column.columnIndex()).clone();
      valueMeta.setName(column.targetKey());
      groupRowMeta.addValueMeta(valueMeta);
      rowCount = Math.max(rowCount, sourceRows.size());
    }

    RowBuffer rowBuffer = new RowBuffer(groupRowMeta);
    for (int r = 0; r < rowCount; r++) {
      Object[] row = RowDataUtil.allocateRowData(columns.size());
      for (int c = 0; c < columns.size(); c++) {
        GroupColumn column = columns.get(c);
        List<RowMetaAndData> sourceRows = rowMap.get(column.sourceTransformName());
        if (r < sourceRows.size()) {
          row[c] = sourceRows.get(r).getData()[column.columnIndex()];
        }
      }
      rowBuffer.getBuffer().add(row);
    }
    return rowBuffer;
  }

  /**
   * A single streamed column of an injection group: which injection key it feeds, which source
   * transform it is read from, and the index of the source field in that transform's row.
   */
  record GroupColumn(String targetKey, String sourceTransformName, int columnIndex) {}

  // Package-private for unit testing of the constant-injection path (see MetaInjectTest).
  static void addConstantToGroupData(
      IVariables variables,
      MetaInjectMapping mapping,
      Map<String, RowBuffer> injectionGroupData,
      String groupKey) {
    // We need to add or extend a single row in a row buffer for the given group.
    //
    RowBuffer rowBuffer = injectionGroupData.computeIfAbsent(groupKey, f -> new RowBuffer());

    // We need to extend this row buffer with one value in the metadata and keep it to one
    // row.
    //
    IRowMeta rowMeta = rowBuffer.getRowMeta();
    rowMeta.addValueMeta(new ValueMetaString(mapping.getTargetAttributeKey()));
    List<Object[]> rows = rowBuffer.getBuffer();
    Object[] row;
    if (rows.isEmpty()) {
      row = RowDataUtil.allocateRowData(1);
      rows.add(row);
    } else {
      row = rows.getFirst();
    }
    row = RowDataUtil.createResizedCopy(row, rowMeta.size());
    // Resolve variables in the constant value, just like the legacy newInjectionConstants() path.
    row[rowMeta.size() - 1] = variables.resolve(mapping.getSourceField());
    // Let's not forget to update the row after re-sizing it.
    rows.set(0, row);
  }

  /**
   * Merge the constant values collected for a group (a single row holding one value per constant
   * key) into every streamed row of that same group. Without this, a group that mixes streamed keys
   * and constant keys would lose its constants when the streamed buffer replaces the constant
   * buffer in injectionGroupData
   */
  // Package-private for unit testing (see MetaInjectTest).
  static void mergeConstantsIntoGroupBuffer(RowBuffer streamedBuffer, RowBuffer constantBuffer) {
    List<Object[]> constantRows = constantBuffer.getBuffer();
    if (constantRows.isEmpty()) {
      return;
    }
    IRowMeta streamedMeta = streamedBuffer.getRowMeta();
    IRowMeta constantMeta = constantBuffer.getRowMeta();
    Object[] constantValues = constantRows.getFirst();
    int streamedSize = streamedMeta.size();
    int constantSize = constantMeta.size();

    // Extend the metadata with the constant columns.
    //
    for (int c = 0; c < constantSize; c++) {
      streamedMeta.addValueMeta(constantMeta.getValueMeta(c).clone());
    }
    // Extend every streamed row with the (identical) constant values.
    //
    List<Object[]> streamedRows = streamedBuffer.getBuffer();
    for (int r = 0; r < streamedRows.size(); r++) {
      Object[] row = RowDataUtil.createResizedCopy(streamedRows.get(r), streamedMeta.size());
      for (int c = 0; c < constantSize; c++) {
        row[streamedSize + c] = constantValues[c];
      }
      streamedRows.set(r, row);
    }
  }

  private static String lookupGroupKey(
      Map<String, Set<String>> groupKeysMap, String targetAttributeKey) {
    // Find the first group that matches.
    // If for some reason there is more than one group that matches, we're out of luck.
    // This transform failed to capture the group to which the target attribute key belongs to.
    //
    for (Entry<String, Set<String>> entry : groupKeysMap.entrySet()) {
      if (entry.getValue().contains(targetAttributeKey)) {
        return entry.getKey();
      }
    }
    return null;
  }

  // Package-private for unit testing of the constant-injection path (see MetaInjectTest).
  static void collectInjectionKeyValue(
      IVariables variables,
      MetaInjectMapping mapping,
      List<RowMetaAndData> sourceRows,
      Map<String, Object> injectionKeyData)
      throws HopTransformException, HopValueException {
    if (sourceRows == null || sourceRows.isEmpty()) {
      if (StringUtils.isEmpty(mapping.getSourceTransformName())) {
        // This is a constant String value to set.
        // The value is set in the source field.
        // Resolve variables in the constant, just like the legacy newInjectionConstants() path.
        //
        injectionKeyData.put(
            resolveInjectionKey(mapping),
            resolveInjectionValue(mapping, variables.resolve(mapping.getSourceField())));
      }
      return;
    }
    RowMetaAndData sourceRow = sourceRows.getFirst();
    int index = sourceRow.getRowMeta().indexOfValue(mapping.getSourceField());
    if (index < 0) {
      throw new HopTransformException(
          "The field '"
              + mapping.getSourceField()
              + "' from transform '"
              + mapping.getSourceTransformName()
              + "' to inject could not be found");
    }
    // We have the field, we can rename it to the target key
    //
    IValueMeta valueMeta = sourceRow.getRowMeta().getValueMeta(index);
    Object valueData = valueMeta.getNativeDataType(sourceRow.getData()[index]);
    injectionKeyData.put(resolveInjectionKey(mapping), resolveInjectionValue(mapping, valueData));
  }

  /**
   * Returns the injection key under which the mapped value must be stored. The legacy {@code
   * ALLOW_EMPTY_STREAM_ON_EXECUTION} target key, used by metadata-injection mappings written before
   * {@link ConditionStreamBehavior} existed, is translated to its modern {@code
   * CONDITION_STREAM_BEHAVIOR} counterpart. Any other key is returned unchanged.
   *
   * <p>Resolving up front keeps every key comparison consistent, not just the injection itself:
   * {@code collectDataForOneMapping} (group and top-level lookups), {@code
   * getUnavailableTargetKeys} (whether a saved key still maps to a property), the dialog tree
   * matching, and the enter-mapping target-row lookup all run against the normalized key, so a
   * legacy mapping is neither reported missing, offered for removal, nor dropped on confirm.
   *
   * @param mapping the mapping being injected
   * @return the normalized injection (target attribute) key
   */
  protected static String resolveInjectionKey(MetaInjectMapping mapping) {
    if (LEGACY_ALLOW_EMPTY_STREAM_INJECTION_KEY.equals(mapping.getTargetAttributeKey())) {
      return CONDITION_STREAM_BEHAVIOR_INJECTION_KEY;
    }
    return mapping.getTargetAttributeKey();
  }

  /**
   * Returns the value to store under the {@link #resolveInjectionKey(MetaInjectMapping) resolved}
   * injection key. When the mapping ultimately targets {@link
   * #CONDITION_STREAM_BEHAVIOR_INJECTION_KEY} and the injected value is a legacy boolean token
   * ({@code Y}/{@code N}/{@code true}/{@code false}), the boolean is mapped to the equivalent
   * {@link ConditionStreamBehavior} enum code so that the generic metadata injector can resolve it
   * ({@code Y}/{@code true} to {@code at-least-one-non-empty}, anything else to {@code
   * all-non-empty}). This covers both the mapping that still uses the old {@code
   * ALLOW_EMPTY_STREAM_ON_EXECUTION} key (remapped by {@link
   * #resolveInjectionKey(MetaInjectMapping)}) and a mapping already renamed to the new key but
   * still fed legacy boolean values. The current enum codes and any other value are returned
   * unchanged.
   *
   * @param mapping the mapping being injected
   * @param value the raw injected value
   * @return the normalized value to store
   */
  private static Object resolveInjectionValue(MetaInjectMapping mapping, Object value) {
    if (value != null
        && CONDITION_STREAM_BEHAVIOR_INJECTION_KEY.equals(resolveInjectionKey(mapping))
        && ConditionStreamBehavior.isLegacyBoolean(value.toString())) {
      return ConditionStreamBehavior.fromLegacyBoolean(value.toString()).getCode();
    }
    return value;
  }

  HopTransformException putRows(IRowSet rowSet, RowProducer rowProducer) {
    try {
      Object[] row;
      while (!isStopped() && (row = getRowFrom(rowSet)) != null) {
        rowProducer.putRow(rowSet.getRowMeta(), row);
      }
    } catch (HopTransformException e) {
      return e;
    } finally {
      rowProducer.finished();
    }
    return null;
  }

  void waitUntilFinished(Pipeline injectTrans) {
    injectTrans.waitUntilFinished();
  }

  Pipeline createInjectPipeline() throws HopException {
    LocalPipelineEngine lpe = new LocalPipelineEngine(data.pipelineMeta, this, this);
    if (!Utils.isEmpty(meta.getRunConfigurationName())) {
      PipelineRunConfiguration prc =
          metadataProvider
              .getSerializer(PipelineRunConfiguration.class)
              .load(meta.getRunConfigurationName());
      lpe.setPipelineRunConfiguration(prc);
    }
    return lpe;
  }

  private void writeInjectedHpl(String targetFilPath) throws HopException {

    writeInjectedHplToFs(targetFilPath);
  }

  /**
   * Writes the generated meta injection transformation to the file system.
   *
   * @param targetFilePath the filesystem path to which to save the generated injection hpl
   * @throws HopException In case we couldn't write the pipeline XML to the given target path.
   */
  private void writeInjectedHplToFs(String targetFilePath) throws HopException {
    if (meta.isCreateParentFolder()) {
      createParentFolder(targetFilePath);
    }
    try (OutputStream os = HopVfs.getOutputStream(targetFilePath, false, variables)) {
      os.write(XmlHandler.getXmlHeader().getBytes(StandardCharsets.UTF_8));
      os.write(data.pipelineMeta.getXml(this).getBytes(StandardCharsets.UTF_8));
    } catch (Exception e) {
      throw new HopException(
          "Unable to write target file (hpl after injection) to file '" + targetFilePath + "'", e);
    }
  }

  private void createParentFolder(String filename) throws HopException {
    // Check for parent folder
    //
    try (FileObject parentFolder = HopVfs.getFileObject(filename, variables).getParent()) {
      // Check the parent folder
      if (parentFolder.exists()) {
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG, "MetaInject.Log.ParentFolderExist", HopVfs.getFriendlyURI(parentFolder)));
        }
      } else {
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG, "MetaInject.Log.ParentFolderNotExist", HopVfs.getFriendlyURI(parentFolder)));
        }
        if (meta.isCreateParentFolder()) {
          parentFolder.createFolder();
          if (isDetailed()) {
            logDetailed(
                BaseMessages.getString(
                    PKG,
                    "MetaInject.Log.ParentFolderCreated",
                    HopVfs.getFriendlyURI(parentFolder)));
          }
        } else {
          throw new HopException(
              BaseMessages.getString(
                  PKG,
                  "MetaInject.Log.ParentFolderNotExistCreateIt",
                  HopVfs.getFriendlyURI(parentFolder),
                  HopVfs.getFriendlyURI(filename, variables)));
        }
      }
    } catch (Exception e) {
      throw new HopException(
          "Unable to create parent folder for injected pipeline file: " + filename, e);
    }
  }

  /** Inject values from transforms. */
  private void newInjection(String targetTransform, ITransformMeta targetTransformMeta)
      throws HopException {
    if (isDetailed()) {
      logDetailed("Handing transform '" + targetTransform + "' injection!");
    }
    BeanInjectionInfo<?> injectionInfo = new BeanInjectionInfo<>(targetTransformMeta.getClass());
    BeanInjector<?> injector = new BeanInjector<>(injectionInfo, metadataProvider);

    // Collect all the metadata for this target transform...
    //
    boolean wasInjection = false;
    for (MetaInjectMapping mapping : meta.getMappings()) {
      if (mapping.getTargetTransformName().equalsIgnoreCase(targetTransform)
          && StringUtils.isNotEmpty(mapping.getSourceTransformName())) {
        // This is the transform to collect data for...
        // We also know which transform to read the data from. (source)
        //
        // from specified transform
        List<RowMetaAndData> rows = data.rowMap.get(mapping.getSourceTransformName());
        if (!Utils.isEmpty(rows)) {
          // Which metadata key is this referencing? Find the attribute key in the metadata
          // entries...
          //
          if (injector.hasProperty(targetTransformMeta, mapping.getTargetAttributeKey())) {
            // target transform has specified key
            boolean skip = false;
            for (RowMetaAndData r : rows) {
              if (r.getRowMeta().indexOfValue(mapping.getSourceField()) < 0) {
                logError(
                    BaseMessages.getString(
                        PKG,
                        "MetaInject.SourceFieldIsNotDefined.Message",
                        mapping.getSourceField(),
                        getPipelineMeta().getName()));
                // source transform doesn't contain specified field
                skip = true;
              }
            }
            if (!skip) {
              // specified field exist - need to inject
              injector.setProperty(
                  targetTransformMeta,
                  mapping.getTargetAttributeKey(),
                  rows,
                  mapping.getSourceField());
              wasInjection = true;
            }
          } else {
            // target transform doesn't have specified key - just report but don't fail like in
            logError(
                BaseMessages.getString(
                    PKG,
                    "MetaInject.TargetKeyIsNotDefined.Message",
                    mapping.getTargetAttributeKey(),
                    getPipelineMeta().getName()));
          }
        }
      }
    }
    if (wasInjection) {
      injector.runPostInjectionProcessing(targetTransformMeta);
    }
  }

  /**
   * Inject constant values.
   *
   * @param variables
   * @param targetTransform
   * @param targetTransformMeta
   */
  // Package-private for unit testing of the constant-injection path (see MetaInjectTest).
  void newInjectionConstants(
      IVariables variables, String targetTransform, ITransformMeta targetTransformMeta)
      throws HopException {
    if (isDetailed()) {
      logDetailed("Handing transform '" + targetTransform + "' constants injection!");
    }
    BeanInjectionInfo<?> injectionInfo = new BeanInjectionInfo<>(targetTransformMeta.getClass());
    BeanInjector<?> injector = new BeanInjector<>(injectionInfo, metadataProvider);

    // Collect all the metadata for this target transform...
    //
    for (MetaInjectMapping mapping : meta.getMappings()) {

      if (mapping.getTargetTransformName().equalsIgnoreCase(targetTransform)
          && StringUtils.isEmpty(mapping.getSourceTransformName())) {
        // This is the transform to collect data for...
        // We also know which transform to read the data from. (source)
        //
        // inject constant
        if (injector.hasProperty(targetTransformMeta, mapping.getTargetAttributeKey())) {
          // target transform has specified key
          String value = variables.resolve(mapping.getSourceField());
          injector.setProperty(targetTransformMeta, mapping.getTargetAttributeKey(), null, value);
        } else {
          // target transform doesn't have specified key - just report but don't fail like in 6.0
          logError(
              BaseMessages.getString(
                  PKG,
                  "MetaInject.TargetKeyIsNotDefined.Message",
                  mapping.getTargetAttributeKey(),
                  getPipelineMeta().getName()));
        }
      }
    }
  }

  private void copyResult(Pipeline trans) {
    Result result = trans.getResult();
    setLinesInput(result.getNrLinesInput());
    setLinesOutput(result.getNrLinesOutput());
    setLinesRead(result.getNrLinesRead());
    setLinesWritten(result.getNrLinesWritten());
    setLinesUpdated(result.getNrLinesUpdated());
    setLinesRejected(result.getNrLinesRejected());
    setErrors(result.getNrErrors());
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put(
        "hop.inject.mapping_count",
        (long) (meta.getMappings() == null ? 0 : meta.getMappings().size()));
    attributes.put(
        "hop.inject.parameter_count",
        (long) (meta.getParameters() == null ? 0 : meta.getParameters().size()));
    attributes.put("hop.inject.no_execution", meta.isNoExecution());
    if (meta.getConditionStreamBehavior() != null) {
      attributes.put(
          "hop.inject.condition_stream_behavior", meta.getConditionStreamBehavior().getCode());
    }
    attributes.put("hop.inject.inherit_variables", meta.isInheritingAllVariables());
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);

    if (super.init()) {
      try {
        data.pipelineMeta = loadPipelineMeta();
        checkSourceTransformsAvailability();
        checkTargetTransformsAvailability();
        // Get a mapping between the transform name and the injection...
        //
        // Get new injection info
        data.transformInjectionMetasMap = new HashMap<>();
        for (TransformMeta transformMeta : data.pipelineMeta.getUsedTransforms()) {
          ITransformMeta meta = transformMeta.getTransform();
          if (BeanInjectionInfo.isInjectionSupported(meta.getClass())) {
            data.transformInjectionMetasMap.put(transformMeta.getName(), meta);
          }
        }

        // See if we need to stream data from a specific transform into the template
        //
        if (StringUtils.isNotEmpty(meta.getStreamSourceTransformName())) {
          data.streaming = true;
          data.streamingSourceTransformName = meta.getStreamSourceTransformName();
          data.streamingTargetTransformName = meta.getStreamTargetTransformName();
        }
        return true;
      } catch (Exception e) {
        logError(BaseMessages.getString(PKG, "MetaInject.BadEncoding.Message"), e);
        return false;
      }
    }

    return false;
  }

  private void checkTargetTransformsAvailability() {
    Set<String> unavailableTargetTransforms =
        getUnavailableTargetTransforms(meta.getMappings(), data.pipelineMeta);
    for (String unavailableTargetTransform : unavailableTargetTransforms) {
      logError(
          BaseMessages.getString(
              PKG,
              "MetaInject.TargetTransformIsNotDefined.Message",
              unavailableTargetTransform,
              data.pipelineMeta.getName()));
    }
  }

  public static void removeUnavailableTransformsFromMapping(
      List<MetaInjectMapping> mappings,
      Set<String> unavailableSourceTransforms,
      Set<String> unavailableTargetTransforms) {
    mappings.removeIf(
        mapping ->
            unavailableSourceTransforms.contains(mapping.getSourceTransformName())
                || unavailableTargetTransforms.contains(mapping.getTargetTransformName()));
  }

  public static Set<String> getUnavailableTargetTransforms(
      List<MetaInjectMapping> mappings, PipelineMeta injectedPipelineMeta) {
    // If we remove the available transforms from the used set,
    // the ones that are left are the unavailable target transforms.
    //
    Set<String> availableTargetTransforms = getTransformsInPipeline(injectedPipelineMeta);
    Set<String> usedTargetTransforms = getUsedTargetTransforms(mappings);
    usedTargetTransforms.removeAll(availableTargetTransforms);
    return Collections.unmodifiableSet(usedTargetTransforms);
  }

  public static Set<MetaInjectMapping> getUnavailableTargetKeys(
      List<MetaInjectMapping> mappings,
      PipelineMeta injectedPipelineMeta,
      Set<String> unavailableTargetTransforms) {
    Set<MetaInjectMapping> missingKeys = new HashSet<>();
    Map<String, BeanInjectionInfo<?>> beanInfos = getUsedTransformBeanInfos(injectedPipelineMeta);
    for (MetaInjectMapping mapping : mappings) {
      if (!unavailableTargetTransforms.contains(mapping.getTargetTransformName())) {
        BeanInjectionInfo<?> info = beanInfos.get(mapping.getTargetTransformName().toUpperCase());
        if (info != null && !info.getProperties().containsKey(resolveInjectionKey(mapping))) {
          missingKeys.add(mapping);
        }
      }
    }
    return missingKeys;
  }

  private static Map<String, BeanInjectionInfo<?>> getUsedTransformBeanInfos(
      PipelineMeta pipelineMeta) {
    Map<String, BeanInjectionInfo<?>> res = new HashMap<>();
    for (TransformMeta transformMeta : pipelineMeta.getUsedTransforms()) {
      Class<? extends ITransformMeta> transformMetaClass = transformMeta.getTransform().getClass();
      if (BeanInjectionInfo.isInjectionSupported(transformMetaClass)) {
        res.put(transformMeta.getName().toUpperCase(), new BeanInjectionInfo<>(transformMetaClass));
      }
    }
    return res;
  }

  private static Set<String> getTransformsInPipeline(PipelineMeta pipelineMeta) {
    Set<String> usedTransformNames = new HashSet<>();
    for (TransformMeta currentTransform : pipelineMeta.getUsedTransforms()) {
      usedTransformNames.add(currentTransform.getName().toUpperCase());
    }
    return usedTransformNames;
  }

  private static Set<String> getUsedSourceTransforms(List<MetaInjectMapping> mappings) {
    Set<String> transforms = new HashSet<>();
    for (MetaInjectMapping mapping : mappings) {
      // Watch out for constant values where the source transform is not specified.
      if (StringUtils.isNotEmpty(mapping.getSourceTransformName())) {
        transforms.add(mapping.getSourceTransformName().toUpperCase());
      }
    }
    return transforms;
  }

  private static Set<String> getUsedTargetTransforms(List<MetaInjectMapping> mappings) {
    Set<String> transforms = new HashSet<>();
    for (MetaInjectMapping mapping : mappings) {
      transforms.add(mapping.getTargetTransformName().toUpperCase());
    }
    return transforms;
  }

  public static Set<String> getUnavailableSourceTransforms(
      List<MetaInjectMapping> mappings, PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    // The unavailable source transforms are the used ones minus the available
    //
    Set<String> availableSourceTransforms =
        new HashSet<>(convertToUpperCaseSet(pipelineMeta.getPrevTransformNames(transformMeta)));
    Set<String> usedSourceTransforms = getUsedSourceTransforms(mappings);
    usedSourceTransforms.removeAll(availableSourceTransforms);
    return Collections.unmodifiableSet(usedSourceTransforms);
  }

  private void checkSourceTransformsAvailability() {
    Set<String> unavailableSourceTransforms =
        getUnavailableSourceTransforms(meta.getMappings(), getPipelineMeta(), getTransformMeta());

    for (String unavailableTransform : unavailableSourceTransforms) {
      logError(
          BaseMessages.getString(
              PKG,
              "MetaInject.SourceTransformIsNotAvailable.Message",
              unavailableTransform,
              getPipelineMeta().getName()));
    }
  }

  /** package-local visibility for testing purposes */
  static Set<String> convertToUpperCaseSet(String[] array) {
    if (array == null) {
      return Collections.emptySet();
    }
    Set<String> strings = new HashSet<>();
    for (String currentString : array) {
      strings.add(currentString.toUpperCase());
    }
    return strings;
  }

  /** package-local visibility for testing purposes */
  PipelineMeta loadPipelineMeta() throws HopException {
    return MetaInjectMeta.loadPipelineMeta(meta, getPipeline().getMetadataProvider(), this);
  }
}
