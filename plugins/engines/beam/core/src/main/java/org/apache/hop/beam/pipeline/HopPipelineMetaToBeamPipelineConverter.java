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

package org.apache.hop.beam.pipeline;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineRunner;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.apache.hop.beam.core.fn.ToLayoutFn;
import org.apache.hop.beam.core.util.HopBeamUtil;
import org.apache.hop.beam.engines.HopPipelineExecutionOptions;
import org.apache.hop.beam.engines.IBeamPipelineEngineRunConfiguration;
import org.apache.hop.beam.pipeline.handler.BeamAddSequenceTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamAvroInputTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamAvroOutputTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamBQInputTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamBQOutputTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamGenericTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamMemoryGroupByTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamMergeJoinTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamParquetInputTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamParquetOutputTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamRowGeneratorTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamSortRowsTransformHandler;
import org.apache.hop.beam.util.BeamConst;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.plugins.EngineCompatibilityResolver;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.sampler.IExecutionDataSampler;
import org.apache.hop.execution.sampler.IExecutionDataSamplerStore;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.DistributedPartitioning;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.transform.TransformMeta;

public class HopPipelineMetaToBeamPipelineConverter {

  public static final String CONST_TRANSFORM = "Transform ";

  /**
   * Transform plugin ids that have a dedicated, hand-written Beam handler installed by {@link
   * #addDefaultTransformHandlers()}. Used by {@code BeamPipelineEngine.supports} to surface a
   * SUPPORTED verdict at design time without instantiating a converter. Keep this in lockstep with
   * {@link #addDefaultTransformHandlers()}.
   */
  public static final Set<String> EXPLICIT_HANDLER_PLUGIN_IDS =
      Set.of(
          BeamConst.STRING_MERGE_JOIN_PLUGIN_ID,
          BeamConst.STRING_BEAM_ROW_GENERATOR_PLUGIN_ID,
          BeamConst.STRING_MEMORY_GROUP_BY_PLUGIN_ID,
          BeamConst.STRING_SORT_ROWS_PLUGIN_ID,
          BeamConst.STRING_ADD_SEQUENCE_PLUGIN_ID,
          BeamConst.STRING_AVRO_FILE_INPUT_PLUGIN_ID,
          BeamConst.STRING_AVRO_OUTPUT_PLUGIN_ID,
          BeamConst.STRING_PARQUET_FILE_INPUT_PLUGIN_ID,
          BeamConst.STRING_PARQUET_FILE_OUTPUT_PLUGIN_ID,
          BeamConst.STRING_BEAM_BIGQUERY_INPUT_PLUGIN_ID,
          BeamConst.STRING_BEAM_BIGQUERY_OUTPUT_PLUGIN_ID);

  /** Advice for a transform that only gives the local engine's result on rows in their order. */
  private static final String ORDERED_ROWS =
      " A Beam pipeline spreads the rows over workers and does not keep their order between"
          + " transforms, so the transform would see the rows in no particular order.";

  /**
   * Why Beam refuses a Sort rows that only passes unique rows. Without that option it runs, and
   * passes the rows on unsorted: see {@code BeamSortRowsTransformHandler}.
   */
  public static final String SORT_ROWS_UNIQUE_ROWS =
      "Sort rows with 'Only pass unique rows' is not supported on Beam. It compares each sorted row with the one before it."
          + ORDERED_ROWS
          + " Use Unique rows (HashSet) or Memory group by instead.";

  /** Why Beam refuses a transform that reads the previous result or a parent's rows. */
  private static final String NO_PREVIOUS_RESULT =
      " is not supported on Beam. It reads rows or files that the Hop engine hands to the"
          + " pipeline, from the previous result or a parent pipeline, and Beam workers never get"
          + " them: it would read nothing.";

  /** Why Beam refuses a transform that hands rows, files or variables back to the Hop engine. */
  private static final String NO_RESULT_BACK =
      " is not supported on Beam. It hands rows, files or variables back to the Hop engine for the"
          + " workflow or the parent pipeline, and Beam workers have no way back to them: they would"
          + " be lost.";

  /** Why Beam refuses a transform that works with other transforms of the Hop pipeline. */
  private static final String NO_OTHER_TRANSFORMS =
      " is not supported on Beam. It works with other transforms of the running Hop pipeline by"
          + " name, and on Beam every transform runs on its own on the workers: they are not there.";

  /** Why Beam refuses a transform that the Hop engine feeds itself. */
  private static final String FED_BY_HOP =
      " is not supported on Beam. Only the Hop engine feeds it rows, so on Beam it would read"
          + " nothing.";

  /** Why Beam refuses a reader that listens until it is stopped. */
  private static final String LISTENS_UNTIL_STOPPED =
      " is not supported on Beam. It listens on one worker until it is stopped and passes nothing"
          + " on before that, and it acknowledges messages before Beam has processed them.";

  /** Why Beam refuses a transform that writes one file on the local disk. */
  private static final String ONE_LOCAL_FILE =
      " is not supported on Beam. Every worker would write its own copy of the same local file,"
          + " on its own disk.";

  /**
   * Why Beam refuses a bulk loader that loads at the end of its input. On Beam a transform never
   * sees the end of its input, and its last rows are only flushed in dispose(), which Dataflow
   * doesn't promise to call. These could be made to load per bundle.
   */
  private static final String LOADS_AT_THE_END =
      " is not supported on Beam yet. It loads its rows when its input ends, which a transform on"
          + " Beam never sees: rows would be lost without an error. Use Table output instead.";

  /**
   * Plugin ids Beam refuses to run, mapped to the user-facing reason. The runtime check in {@link
   * #validatePipeline} consults this map; {@code BeamPipelineEngine.supports} surfaces the same
   * reason at design time.
   *
   * <p>Transforms are banned by plugin id, never by meta class: in an installed Hop a transform's
   * meta class comes from its own plugin class loader, so a class literal on the Beam plugin class
   * loader is another class and never matches.
   *
   * <p>Most of these need their rows in order: sorted on a key, or compared with the row before
   * them. Transforms that only need all their rows at once run on Beam, see {@code
   * BeamGenericTransformHandler#WHOLE_STREAM_PLUGIN_IDS}.
   */
  public static final Map<String, String> HARD_BANNED_PLUGIN_IDS =
      Map.ofEntries(
          Map.entry(
              BeamConst.STRING_MASK_FIELDS_PLUGIN_ID,
              "Mask fields is not supported on Beam. Each worker keeps its own mapping and sequence, so the same source value would not stay the same token."),
          Map.entry(
              "JoinRows",
              "Join rows is not supported on Beam. A cartesian product needs every row of every input in one place, but every worker would only combine the rows it happens to hold, so combinations would go missing. Add the same constant field to both inputs and use a Merge join on that field instead."),
          Map.entry(
              "AnalyticQuery",
              "Analytic query is not supported on Beam. LEAD and LAG take the rows next to the current row."
                  + ORDERED_ROWS),
          Map.entry(
              "FieldsChangeSequence",
              "Add value fields changing sequence is not supported on Beam. It compares each row with the one before it."
                  + ORDERED_ROWS),
          Map.entry(
              "RepeatFields",
              "Repeat fields is not supported on Beam. It repeats values from the rows before the current one."
                  + ORDERED_ROWS),
          Map.entry(
              "Flattener",
              "Row flattener is not supported on Beam. It combines rows that follow each other."
                  + ORDERED_ROWS),
          Map.entry(
              "Flatterner",
              "Row flattener is not supported on Beam. It combines rows that follow each other."
                  + ORDERED_ROWS),
          Map.entry(
              "SortedMerge",
              "Sorted merge is not supported on Beam. It needs every input sorted." + ORDERED_ROWS),
          Map.entry(
              "MergeRows",
              "Merge rows (diff) is not supported on Beam. It needs both inputs sorted on the keys."
                  + ORDERED_ROWS),
          Map.entry(
              "MultiwayMergeJoin",
              "Multiway merge join is not supported on Beam. It needs every input sorted on the keys."
                  + ORDERED_ROWS),
          Map.entry(
              BeamConst.STRING_SALESFORCE_BULK_LOAD_PLUGIN_ID,
              "Salesforce bulk load is not supported on Beam. The transform buffers rows and sends them as one Bulk API job, so splitting the rows across workers would open separate jobs."),
          Map.entry(
              BeamConst.STRING_SALESFORCE_BULK_INPUT_PLUGIN_ID,
              "Salesforce bulk input is not supported on Beam. The transform runs one query job and reads the result pages in order."),
          // Need the previous result or a parent pipeline
          Map.entry("FilesFromResult", "Get files from result" + NO_PREVIOUS_RESULT),
          Map.entry("RowsFromResult", "Get rows from result" + NO_PREVIOUS_RESULT),
          Map.entry("RecordsFromStream", "Get records from stream" + NO_PREVIOUS_RESULT),
          Map.entry("FilesToResult", "Set files in result" + NO_RESULT_BACK),
          Map.entry("RowsToResult", "Copy rows to result" + NO_RESULT_BACK),
          Map.entry("SetVariable", "Set variables" + NO_RESULT_BACK),
          // Need the other transforms of the Hop pipeline
          Map.entry(
              "MetaInject",
              "Metadata injection"
                  + NO_OTHER_TRANSFORMS
                  + " Run the injected pipeline on Beam from a workflow instead."),
          Map.entry(
              "MultiMapping",
              "Mapping (multiple inputs and outputs)"
                  + NO_OTHER_TRANSFORMS
                  + " Use a Simple mapping instead."),
          Map.entry(
              "BlockUntilTransformsFinish",
              "Blocking until transforms finish" + NO_OTHER_TRANSFORMS),
          Map.entry("TransformsMetrics", "Output transforms metrics" + NO_OTHER_TRANSFORMS),
          Map.entry("StepsMetrics", "Output transforms metrics" + NO_OTHER_TRANSFORMS),
          Map.entry("Injector", "Injector" + FED_BY_HOP),
          Map.entry("PipelineDataProbe", "Pipeline data probe" + FED_BY_HOP),
          Map.entry("PipelineLogging", "Pipeline logging" + FED_BY_HOP),
          Map.entry("WorkflowLogging", "Workflow logging" + FED_BY_HOP),
          Map.entry(
              "SortedSchemaMerge",
              "Sorted schema merge is not supported on Beam. Beam flattens its inputs into one, and it"
                  + " needs every input sorted."
                  + ORDERED_ROWS),
          // Streaming readers that run until stopped
          Map.entry(
              "KafkaConsumer",
              "Kafka consumer" + LISTENS_UNTIL_STOPPED + " Use Beam Kafka consume instead."),
          Map.entry(
              "MQTTSubscriberMeta",
              "MQTT subscriber" + LISTENS_UNTIL_STOPPED + " Use Beam MQTT input instead."),
          Map.entry("AzureListener", "Azure event hubs listener" + LISTENS_UNTIL_STOPPED),
          // One file on the local disk
          Map.entry("AccessOutput", "Microsoft Access output" + ONE_LOCAL_FILE),
          Map.entry("SSTableOutput", "SSTable output" + ONE_LOCAL_FILE),
          // Bulk loaders that load at the end of the input
          Map.entry("PGBulkLoader", "PostgreSQL bulk loader" + LOADS_AT_THE_END),
          Map.entry("DuckDbBulkLoader", "DuckDB bulk loader" + LOADS_AT_THE_END),
          Map.entry("SnowflakeBulkLoader", "Snowflake bulk loader" + LOADS_AT_THE_END),
          Map.entry("RedshiftBulkLoader", "Redshift bulk loader" + LOADS_AT_THE_END),
          Map.entry("CrateDBBulkLoader", "CrateDB bulk loader" + LOADS_AT_THE_END),
          Map.entry("TeraFast", "Teradata Fastload bulk loader" + LOADS_AT_THE_END),
          Map.entry("OraBulkLoader", "Oracle bulk loader" + LOADS_AT_THE_END),
          Map.entry("MonetDBBulkLoader", "MonetDB bulk loader" + LOADS_AT_THE_END),
          Map.entry("MsSqlServerBulkLoader", "SQL Server bulk loader" + LOADS_AT_THE_END),
          Map.entry("VerticaBulkLoader", "Vertica bulk loader" + LOADS_AT_THE_END),
          Map.entry("MySqlBulkLoader", "MySQL bulk loader" + LOADS_AT_THE_END));

  protected final String runConfigName;
  protected final PipelineRunConfiguration runConfiguration;

  protected IVariables variables;
  protected PipelineMeta pipelineMeta;
  protected SerializableMetadataProvider metadataProvider;
  protected String metaStoreJson;
  protected Map<String, IBeamPipelineTransformHandler> transformHandlers;
  protected IBeamPipelineTransformHandler genericTransformHandler;
  protected IBeamPipelineEngineRunConfiguration pipelineRunConfiguration;
  protected final String dataSamplersJson;
  protected final String parentLogChannelId;
  protected PipelineOptions pipelineOptions;

  public HopPipelineMetaToBeamPipelineConverter(
      IVariables variables,
      PipelineMeta pipelineMeta,
      IHopMetadataProvider metadataProvider,
      String runConfigName,
      List<IExecutionDataSampler<? extends IExecutionDataSamplerStore>> dataSamplers,
      String parentLogChannelId)
      throws HopException {
    this.transformHandlers = new HashMap<>();

    // Serialize the data samplers to JSON
    this.dataSamplersJson = serializeDataSamplers(dataSamplers);
    this.parentLogChannelId = parentLogChannelId;

    this.variables = variables;
    this.pipelineMeta = pipelineMeta;
    this.metadataProvider = new SerializableMetadataProvider(metadataProvider);
    this.metaStoreJson = this.metadataProvider.toJson();
    this.runConfigName = runConfigName;

    this.runConfiguration =
        metadataProvider.getSerializer(PipelineRunConfiguration.class).load(runConfigName);

    if (!(runConfiguration.getEngineRunConfiguration()
        instanceof IBeamPipelineEngineRunConfiguration)) {
      throw new HopException("You need to provide a Beam run configuration");
    }
    this.pipelineRunConfiguration =
        (IBeamPipelineEngineRunConfiguration) runConfiguration.getEngineRunConfiguration();
    this.pipelineOptions = pipelineRunConfiguration.getPipelineOptions();

    try {
      setAdditionalPipelineOption();
    } catch (Exception e) {
      throw new HopException("Could not set Additional pipeline options");
    }

    addDefaultTransformHandlers();
  }

  /**
   * Constructor used when the pipeline options are provided by the caller, for example a Dataflow
   * template. The caller also provides the run configuration: this shared code knows no runner.
   *
   * @param variables
   * @param pipelineMeta
   * @param metadataProvider
   * @param pipelineOptions the options to run with
   * @param runConfiguration a run configuration with a Beam engine run configuration for sane
   *     defaults; it is saved in the given metadata provider
   * @param dataSamplers
   * @param parentLogChannelId
   * @throws HopException
   */
  public HopPipelineMetaToBeamPipelineConverter(
      IVariables variables,
      PipelineMeta pipelineMeta,
      IHopMetadataProvider metadataProvider,
      PipelineOptions pipelineOptions,
      PipelineRunConfiguration runConfiguration,
      List<IExecutionDataSampler<? extends IExecutionDataSamplerStore>> dataSamplers,
      String parentLogChannelId)
      throws HopException {
    this.transformHandlers = new HashMap<>();

    // Serialize the data samplers to JSON
    this.dataSamplersJson = serializeDataSamplers(dataSamplers);
    this.parentLogChannelId = parentLogChannelId;
    this.variables = variables;
    this.pipelineMeta = pipelineMeta;
    this.metadataProvider = new SerializableMetadataProvider(metadataProvider);
    this.metaStoreJson = this.metadataProvider.toJson();
    this.runConfigName = runConfiguration.getName();

    // store temp run configuration
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(runConfiguration);

    this.runConfiguration = runConfiguration;
    this.pipelineRunConfiguration =
        (IBeamPipelineEngineRunConfiguration) runConfiguration.getEngineRunConfiguration();

    this.pipelineOptions = pipelineOptions;

    addDefaultTransformHandlers();
  }

  private String serializeDataSamplers(
      List<IExecutionDataSampler<? extends IExecutionDataSamplerStore>> dataSamplers)
      throws HopException {
    try {
      return HopJson.newMapper().writeValueAsString(dataSamplers);
    } catch (Exception e) {
      throw new HopException("Error serializing data samplers to JSON", e);
    }
  }

  protected List<String> splitPluginClasses(String transformPluginClasses) {
    List<String> list = new ArrayList<>();
    if (StringUtils.isNotEmpty(transformPluginClasses)) {
      list.addAll(Arrays.asList(transformPluginClasses.split(",")));
    }
    return list;
  }

  public void addDefaultTransformHandlers() {
    // Add the transform handlers for the special cases, functionality which Beams handles
    // specifically
    //
    transformHandlers.put(
        BeamConst.STRING_MERGE_JOIN_PLUGIN_ID, new BeamMergeJoinTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_BEAM_ROW_GENERATOR_PLUGIN_ID, new BeamRowGeneratorTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_MEMORY_GROUP_BY_PLUGIN_ID, new BeamMemoryGroupByTransformHandler());
    transformHandlers.put(BeamConst.STRING_SORT_ROWS_PLUGIN_ID, new BeamSortRowsTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_ADD_SEQUENCE_PLUGIN_ID, new BeamAddSequenceTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_AVRO_FILE_INPUT_PLUGIN_ID, new BeamAvroInputTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_AVRO_OUTPUT_PLUGIN_ID, new BeamAvroOutputTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_PARQUET_FILE_INPUT_PLUGIN_ID, new BeamParquetInputTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_PARQUET_FILE_OUTPUT_PLUGIN_ID, new BeamParquetOutputTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_BEAM_BIGQUERY_INPUT_PLUGIN_ID, new BeamBQInputTransformHandler());
    transformHandlers.put(
        BeamConst.STRING_BEAM_BIGQUERY_OUTPUT_PLUGIN_ID, new BeamBQOutputTransformHandler());
    genericTransformHandler = new BeamGenericTransformHandler();
  }

  public void setAdditionalPipelineOption() throws Exception {
    // Create a new Pipeline
    //
    Class<? extends PipelineRunner<?>> runnerClass = pipelineRunConfiguration.getRunnerClass();
    // The generic options
    //
    pipelineOptions.setUserAgent(variables.resolve(pipelineRunConfiguration.getUserAgent()));
    pipelineOptions.setTempLocation(variables.resolve(pipelineRunConfiguration.getTempLocation()));

    pipelineOptions.setJobName(sanitizeJobName(pipelineMeta.getName()));

    // The log level for the per-transform pipelines executed inside the Beam workers.
    // The engine sets this as a runtime variable on its live run configuration, but this converter
    // reloads a fresh copy of the run configuration from the metadata, so that runtime variable is
    // not present here. When it is absent we default to BASIC (the documented default of
    // HopPipelineExecutionOptions and the behaviour of the local pipeline engine); defaulting to a
    // lower level such as MINIMAL would silently swallow BASIC-level transform logging (e.g. the
    // "Write to log" transform) when running on Beam.
    pipelineOptions
        .as(HopPipelineExecutionOptions.class)
        .setLogLevel(
            LogLevel.lookupCode(
                Const.NVL(
                    pipelineRunConfiguration.getVariable(
                        BeamConst.STRING_LOCAL_PIPELINE_FLAG_LOG_LEVEL),
                    LogLevel.BASIC.getCode())));

    pipelineOptions.setRunner(runnerClass);
  }

  // Safe: the stack trace goes to the local stderr only, never to a remote client
  @SuppressWarnings("java:S4507")
  public Pipeline createPipeline() throws Exception {
    try {
      ILogChannel log = LogChannel.GENERAL;

      // Not every caller checked the pipeline before, as the engine does
      validatePipeline();

      Pipeline pipeline = Pipeline.create(pipelineOptions);

      pipeline.getCoderRegistry().registerCoderForClass(HopRow.class, new HopRowCoder());

      log.logBasic("Created Apache Beam pipeline with name '" + pipelineOptions.getJobName() + "'");

      // Keep track of which transform outputs which Collection
      //
      Map<String, PCollection<HopRow>> transformCollectionMap = new HashMap<>();

      // Handle input
      //
      handleBeamInputTransforms(log, transformCollectionMap, pipeline);

      // Transform all the other transforms...
      //
      handleGenericTransform(transformCollectionMap, pipeline);

      // Output handling
      //
      handleBeamOutputTransforms(log, transformCollectionMap, pipeline);

      return pipeline;
    } catch (Throwable e) {
      e.printStackTrace();
      throw new Exception("Error converting Hop pipeline to Beam", e);
    }
  }

  /**
   * Clean up the name for Dataflow and others...
   *
   * @param name The name of the job to sanitize for Beam
   * @return The sanitezed name without spaces and other special characters
   */
  private String sanitizeJobName(String name) {
    String newName = name.toLowerCase(Locale.ROOT);
    if (name.matches("^[0-9].*")) {
      newName = "hop-" + newName;
    }
    StringBuilder builder = new StringBuilder(newName);
    for (int i = 0; i < builder.length(); i++) {
      String c = "" + builder.charAt(i);
      if (!c.matches("[-0-9a-z]")) {
        builder.setCharAt(i, '-');
      }
    }
    return builder.toString();
  }

  private void handleBeamInputTransforms(
      ILogChannel log, Map<String, PCollection<HopRow>> transformCollectionMap, Pipeline pipeline)
      throws HopException {

    List<TransformMeta> beamInputTransformMetas = findBeamInputs();
    for (TransformMeta transformMeta : beamInputTransformMetas) {
      IBeamPipelineTransformHandler transformHandler =
          transformHandlers.get(transformMeta.getTransformPluginId());
      if (transformHandler == null
          && transformMeta.getTransform()
              instanceof IBeamPipelineTransformHandler iBeamPipelineTransformHandler) {
        // See if the transform knows how to handle a Beam pipeline...
        //
        transformHandler = iBeamPipelineTransformHandler;
      }
      if (transformHandler == null) {
        throw new HopException(
            "Unable to find Beam pipeline transform handler for transform: "
                + transformMeta.getName());
      }

      transformHandler.handleTransform(
          log,
          variables,
          runConfigName,
          pipelineRunConfiguration,
          dataSamplersJson,
          metadataProvider,
          pipelineMeta,
          transformMeta,
          transformCollectionMap,
          pipeline,
          pipelineMeta.getTransformFields(variables, transformMeta),
          null,
          null,
          parentLogChannelId);
    }
  }

  private void handleBeamOutputTransforms(
      ILogChannel log, Map<String, PCollection<HopRow>> transformCollectionMap, Pipeline pipeline)
      throws HopException {
    List<TransformMeta> beamOutputTransformMetas = findBeamOutputs();
    for (TransformMeta transformMeta : beamOutputTransformMetas) {
      IBeamPipelineTransformHandler transformHandler =
          transformHandlers.get(transformMeta.getTransformPluginId());
      if (transformHandler == null
          && transformMeta.getTransform()
              instanceof IBeamPipelineTransformHandler iBeamPipelineTransformHandler) {
        // See if the transform knows how to handle a Beam pipeline...
        //
        transformHandler = iBeamPipelineTransformHandler;
      }
      if (transformHandler == null) {
        throw new HopException(
            "Unable to find Beam pipeline transform handler for transform: "
                + transformMeta.getName());
      }

      List<TransformMeta> previousTransforms =
          pipelineMeta.findPreviousTransforms(transformMeta, false);
      if (previousTransforms.size() > 1) {
        throw new HopException("Combining data from multiple transforms is not supported yet!");
      }
      TransformMeta previousTransform = previousTransforms.get(0);

      // See if this output transform isn't targeted specifically by the previous transform.
      //
      // Check in the map to see if previousTransform isn't targeting this one
      //
      String targetName =
          HopBeamUtil.createTargetTupleId(previousTransform.getName(), transformMeta.getName());
      PCollection<HopRow> input = transformCollectionMap.get(targetName);
      if (input == null) {
        input = transformCollectionMap.get(previousTransform.getName());
        if (input == null) {
          throw new HopException(
              "Previous PCollection for transform "
                  + previousTransform.getName()
                  + " could not be found");
        }
      } else {
        log.logBasic(
            CONST_TRANSFORM
                + transformMeta.getName()
                + " reading from previous transform targeting this one using : "
                + targetName);
      }

      // What fields are we getting from the previous transform(s)?
      //
      // The layout of the hop into this transform: an error hop carries error rows
      IRowMeta rowMeta =
          pipelineMeta.getTransformFields(variables, previousTransform, transformMeta, null);

      transformHandler.handleTransform(
          log,
          variables,
          runConfigName,
          pipelineRunConfiguration,
          dataSamplersJson,
          metadataProvider,
          pipelineMeta,
          transformMeta,
          transformCollectionMap,
          pipeline,
          rowMeta,
          previousTransforms,
          input,
          parentLogChannelId);
    }
  }

  private void handleGenericTransform(
      Map<String, PCollection<HopRow>> transformCollectionMap, Pipeline pipeline)
      throws HopException {

    ILogChannel log = LogChannel.GENERAL;

    // Perform topological sort
    //
    List<TransformMeta> transforms = getSortedTransformsList();

    for (TransformMeta transformMeta : transforms) {

      // Input and output transforms are handled else where.
      //
      IBeamPipelineTransformHandler transformHandler = handlerFor(transformMeta);

      if (transformHandler == null
          || (!transformHandler.isInput() && !transformHandler.isOutput())) {

        // Lookup all the previous transforms for this one, excluding info transforms like
        // StreamLookup...
        // So the usecase is : we read from multiple io transforms and join to one location...
        //
        List<TransformMeta> previousTransforms =
            pipelineMeta.findPreviousTransforms(transformMeta, false);

        TransformMeta firstPreviousTransform;
        IRowMeta rowMeta;
        PCollection<HopRow> input = null;

        // Transforms like Merge Join or Merge have no io, only info transforms reaching in
        //
        if (previousTransforms.isEmpty()) {
          rowMeta = new RowMeta();
        } else {

          // Lookup the previous collection to apply this transforms transform to.
          // We can take any of the inputs so the first one will do.
          //
          firstPreviousTransform = previousTransforms.get(0);

          // No fuss with info fields sneaking in, all previous transforms need to emit the same
          // layout anyway
          //
          rowMeta =
              pipelineMeta.getTransformFields(
                  variables, firstPreviousTransform, transformMeta, null);

          // Check in the map to see if previousTransform isn't targeting this one
          //
          String targetName =
              HopBeamUtil.createTargetTupleId(
                  firstPreviousTransform.getName(), transformMeta.getName());
          input = transformCollectionMap.get(targetName);
          if (input == null) {
            input = transformCollectionMap.get(firstPreviousTransform.getName());
          } else {
            log.logBasic(
                CONST_TRANSFORM
                    + transformMeta.getName()
                    + " reading from previous transform targeting this one using : "
                    + targetName);
          }

          // If there are multiple io streams into this transform, flatten all the data sources by
          // default
          // This means to simply merge the data.
          //
          if (previousTransforms.size() > 1) {
            List<PCollection<HopRow>> extraInputs = new ArrayList<>();
            for (int i = 1; i < previousTransforms.size(); i++) {
              TransformMeta previousTransform = previousTransforms.get(i);
              PCollection<HopRow> previousPCollection;
              targetName =
                  HopBeamUtil.createTargetTupleId(
                      previousTransform.getName(), transformMeta.getName());
              previousPCollection = transformCollectionMap.get(targetName);
              if (previousPCollection == null) {
                previousPCollection = transformCollectionMap.get(previousTransform.getName());
              } else {
                log.logBasic(
                    CONST_TRANSFORM
                        + transformMeta.getName()
                        + " reading from previous transform targetting this one using : "
                        + targetName);
              }
              if (previousPCollection == null) {
                throw new HopException(
                    "Previous collection was not found for transform "
                        + previousTransform.getName()
                        + ", a previous transform to "
                        + transformMeta.getName());
              } else {
                extraInputs.add(
                    toLayoutOfFirstInput(
                        log, transformMeta, previousTransform, previousPCollection, rowMeta));
              }
            }

            // Flatten the extra inputs...
            //
            PCollectionList<HopRow> inputList = PCollectionList.of(input);

            for (PCollection<HopRow> extraInput : extraInputs) {
              inputList = inputList.and(extraInput);
            }

            // Flatten all the collections.  It's business as usual behind this.
            //
            input = inputList.apply(transformMeta.getName() + " Flatten", Flatten.pCollections());
          }
        }

        if (transformMeta.isPartitioned() && ignoresPartitioning(transformMeta, transformHandler)) {
          // Memory group by, Merge join, Sort rows ... group on their keys over all the rows
          log.logBasic(
              CONST_TRANSFORM
                  + transformMeta.getName()
                  + " runs natively on Beam, over all its rows: its partition schema is not used");
        }
        if (transformHandler == null) {
          transformHandler = genericTransformHandler;
        }

        transformHandler.handleTransform(
            log,
            variables,
            runConfigName,
            pipelineRunConfiguration,
            dataSamplersJson,
            metadataProvider,
            pipelineMeta,
            transformMeta,
            transformCollectionMap,
            pipeline,
            rowMeta,
            previousTransforms,
            input,
            parentLogChannelId);
      }
    }
  }

  /**
   * The rows of an extra input of a transform with several inputs, in the layout of its first
   * input. Beam merges the inputs into one, and the transform reads every row with the layout of
   * the first input, by position: rows of another layout would make it fail, or read the wrong
   * values.
   */
  private PCollection<HopRow> toLayoutOfFirstInput(
      ILogChannel log,
      TransformMeta transformMeta,
      TransformMeta previousTransform,
      PCollection<HopRow> previousPCollection,
      IRowMeta firstRowMeta)
      throws HopException {
    IRowMeta previousRowMeta =
        pipelineMeta.getTransformFields(variables, previousTransform, transformMeta, null);
    if (!ToLayoutFn.needsMapping(previousRowMeta, firstRowMeta)) {
      return previousPCollection;
    }
    log.logBasic(
        "WARNING: transform '"
            + transformMeta.getName()
            + "' gets rows with the fields "
            + List.of(previousRowMeta.getFieldNames())
            + " from '"
            + previousTransform.getName()
            + "' and "
            + List.of(firstRowMeta.getFieldNames())
            + " from its first input. Beam reads all its rows with the fields of its first input:"
            + " the values are taken by name, and fields '"
            + previousTransform.getName()
            + "' lacks are null.");
    return previousPCollection
        .apply(
            transformMeta.getName() + " (layout of " + previousTransform.getName() + ")",
            ParDo.of(
                new ToLayoutFn(
                    transformMeta.getName(),
                    JsonRowMeta.toJson(previousRowMeta),
                    JsonRowMeta.toJson(firstRowMeta))))
        .setCoder(previousPCollection.getCoder());
  }

  /** The handler of its own of a transform, or null when the generic handler runs it. */
  private IBeamPipelineTransformHandler handlerFor(TransformMeta transformMeta) {
    IBeamPipelineTransformHandler transformHandler =
        transformHandlers.get(transformMeta.getTransformPluginId());
    if (transformHandler == null
        && transformMeta.getTransform()
            instanceof IBeamPipelineTransformHandler iBeamPipelineTransformHandler) {
      // This metadata knows about Beam
      transformHandler = iBeamPipelineTransformHandler;
    }
    return transformHandler;
  }

  /**
   * Refuses a pipeline the Beam engines can't run as the local engine does, with every reason at
   * once. The engine asks this before the once-per-run work of the transforms: a pipeline that is
   * refused must not truncate or recreate a table first.
   */
  public void validatePipeline() throws HopException {
    List<String> refusals = new ArrayList<>();
    for (TransformMeta transformMeta : pipelineMeta.getPipelineHopTransforms(false)) {
      String refusal = refusal(transformMeta);
      if (refusal != null) {
        refusals.add(refusal);
      }
    }
    if (!refusals.isEmpty()) {
      throw new HopException(String.join(Const.CR, refusals));
    }
  }

  /** Why Beam can't run the transform, or null when it can. */
  private String refusal(TransformMeta transformMeta) throws HopException {
    IBeamPipelineTransformHandler transformHandler = handlerFor(transformMeta);
    if (transformHandler != null && (transformHandler.isInput() || transformHandler.isOutput())) {
      return null;
    }
    String pluginId = transformMeta.getTransformPluginId();
    if (pluginId == null) {
      return null;
    }
    String pluginBan = HARD_BANNED_PLUGIN_IDS.get(pluginId);
    if (pluginBan != null) {
      return pluginBan;
    }
    if (BeamConst.STRING_SORT_ROWS_PLUGIN_ID.equals(pluginId)
        && BeamSortRowsTransformHandler.isPassingUniqueRows(transformMeta)) {
      return SORT_ROWS_UNIQUE_ROWS;
    }
    String setting = BeamSettingRefusals.refusal(pipelineMeta, transformMeta, variables);
    if (setting != null) {
      return setting;
    }
    String declared = declaredRefusal(transformMeta, enginePluginId());
    if (declared != null) {
      return declared;
    }
    String partitioning = partitioningRefusal(transformMeta, transformHandler);
    if (partitioning != null) {
      return partitioning;
    }
    if (transformHandler != null && transformMeta.isDoingErrorHandling()) {
      // A native handler has no rows with errors to hand on: the error transform would read the
      // transform's output instead
      return CONST_TRANSFORM
          + "'"
          + transformMeta.getName()
          + "' runs natively on Beam, which has no error hop: remove the error hop or run the"
          + " pipeline on the Local engine. plugin id="
          + pluginId;
    }
    return null;
  }

  /**
   * Why Beam can't run the partitioning of the transform, or null. A transform that runs natively
   * doesn't use its partition schema, and one without input runs once.
   */
  private String partitioningRefusal(
      TransformMeta transformMeta, IBeamPipelineTransformHandler transformHandler)
      throws HopException {
    if (!transformMeta.isPartitioned()
        || ignoresPartitioning(transformMeta, transformHandler)
        || pipelineMeta.findPreviousTransforms(transformMeta, false).isEmpty()) {
      return null;
    }
    try {
      DistributedPartitioning.placement(transformMeta, "Beam");
      BeamGenericTransformHandler.partitionIds(transformMeta, variables);
      return null;
    } catch (HopException e) {
      return e.getSuperMessage();
    }
  }

  /** Whether the transform runs natively on Beam: over all its rows, not per partition. */
  private static boolean ignoresPartitioning(
      TransformMeta transformMeta, IBeamPipelineTransformHandler transformHandler)
      throws HopException {
    return transformHandler != null
        && !(transformHandler instanceof BeamMemoryGroupByTransformHandler memoryGroupBy
            && !memoryGroupBy.runsNatively(transformMeta));
  }

  /** The id of the Beam engine plugin this pipeline runs on. */
  private String enginePluginId() {
    return runConfiguration.getEngineRunConfiguration().getEnginePluginId();
  }

  /**
   * Why the transform's plugin refuses the engine, from the engines its annotation supports or
   * excludes, or null. The run gate asks the same before the run, but can be told to run anyway:
   * the converter can't, because the transform would not run on Beam at all.
   */
  static String declaredRefusal(TransformMeta transformMeta, String engineId) {
    IPlugin plugin =
        PluginRegistry.getInstance()
            .findPluginWithId(TransformPluginType.class, transformMeta.getTransformPluginId());
    if (plugin == null
        || !EngineCompatibilityResolver.resolveAnnotation(plugin, engineId).isUnsupported()) {
      return null;
    }
    String[] supported = plugin.getSupportedEngines();
    return CONST_TRANSFORM
        + "'"
        + transformMeta.getName()
        + "' ("
        + plugin.getName()
        + ") does not run on "
        + engineId
        + (supported != null && supported.length > 0
            ? ": it only runs on " + String.join(", ", supported) + "."
            : ": its plugin excludes this engine.");
  }

  /** Find the Beam Input transforms, return them */
  private List<TransformMeta> findBeamInputs() {
    List<TransformMeta> transforms = new ArrayList<>();
    for (TransformMeta transformMeta : pipelineMeta.getPipelineHopTransforms(false)) {

      IBeamPipelineTransformHandler transformHandler =
          transformHandlers.get(transformMeta.getTransformPluginId());
      if (transformHandler != null && transformHandler.isInput()) {
        transforms.add(transformMeta);
      } else {
        if (transformMeta.getTransform()
                instanceof IBeamPipelineTransformHandler iBeamPipelineTransformHandler
            && iBeamPipelineTransformHandler.isInput()) {
          transforms.add(transformMeta);
        }
      }
    }
    return transforms;
  }

  private List<TransformMeta> findBeamOutputs() {
    List<TransformMeta> transforms = new ArrayList<>();
    for (TransformMeta transformMeta : pipelineMeta.getPipelineHopTransforms(false)) {
      IBeamPipelineTransformHandler transformHandler =
          transformHandlers.get(transformMeta.getTransformPluginId());
      if (transformHandler != null && transformHandler.isOutput()) {
        transforms.add(transformMeta);
      } else {
        if (transformMeta.getTransform()
                instanceof IBeamPipelineTransformHandler iBeamPipelineTransformHandler
            && iBeamPipelineTransformHandler.isOutput()) {
          transforms.add(transformMeta);
        }
      }
    }
    return transforms;
  }

  /** Sort the transforms from start to finish... */
  private List<TransformMeta> getSortedTransformsList() {

    // Create a copy of the transforms
    //
    List<TransformMeta> transforms = new ArrayList<>(pipelineMeta.getPipelineHopTransforms(false));

    // The bubble sort algorithm in contrast to the QuickSort or MergeSort
    // algorithms
    // does indeed cover all possibilities.
    // Sorting larger transformations with hundreds of transforms might be too slow
    // though.
    // We should consider caching PipelineMeta.findPrevious() results in that case.
    //
    pipelineMeta.clearCaches();

    //
    // Cocktail sort (bi-directional bubble sort)
    //
    // Original sort was taking 3ms for 30 transforms
    // cocktail sort takes about 8ms for the same 30, but it works :)

    // set these to true if you are working on this algorithm and don't like
    // flying blind.
    //

    int transformsMinSize = 0;
    int transformsSize = transforms.size();

    // Noticed a problem with an immediate shrinking iteration window
    // trapping rows that need to be sorted.
    // This threshold buys us some time to get the sorting close before
    // starting to decrease the window size.
    //
    // TODO: this could become much smarter by tracking row movement
    // and reacting to that each outer iteration verses
    // using a threshold.
    //
    // After this many iterations enable trimming inner iteration
    // window on no change being detected.
    //
    int windowShrinkThreshold = (int) Math.round(transformsSize * 0.75);

    // give ourselves some room to sort big lists. the window threshold should
    // stop us before reaching this anyway.
    //
    int totalIterations = transformsSize * 2;

    boolean isBefore;
    boolean forwardChange = false;
    boolean backwardChange = false;

    boolean lastForwardChange = true;
    boolean keepSortingForward = true;

    TransformMeta one;
    TransformMeta two;

    long startTime = System.currentTimeMillis();

    for (int x = 0; x < totalIterations; x++) {

      // Go forward through the list
      //
      if (keepSortingForward) {
        for (int y = transformsMinSize; y < transformsSize - 1; y++) {
          one = transforms.get(y);
          two = transforms.get(y + 1);
          isBefore = pipelineMeta.findPrevious(one, two);
          if (isBefore) {
            // two was found to be positioned BEFORE one so we need to
            // switch them...
            //
            transforms.set(y, two);
            transforms.set(y + 1, one);
            forwardChange = true;
          }
        }
      }

      // Go backward through the list
      //
      for (int z = transformsSize - 1; z > transformsMinSize; z--) {
        one = transforms.get(z);
        two = transforms.get(z - 1);

        isBefore = pipelineMeta.findPrevious(one, two);
        if (!isBefore) {
          // two was found NOT to be positioned BEFORE one so we need to
          // switch them...
          //
          transforms.set(z, two);
          transforms.set(z - 1, one);
          backwardChange = true;
        }
      }

      // Shrink transformsSize(max) if there was no forward change
      //
      if (x > windowShrinkThreshold && !forwardChange) {

        // should we keep going? check the window size
        //
        transformsSize--;
        if (transformsSize <= transformsMinSize) {
          break;
        }
      }

      // shrink transformsMinSize(min) if there was no backward change
      //
      if (x > windowShrinkThreshold && !backwardChange) {

        // should we keep going? check the window size
        //
        transformsMinSize++;
        if (transformsMinSize >= transformsSize) {
          break;
        }
      }

      // End of both forward and backward traversal.
      // Time to see if we should keep going.
      //
      if (!forwardChange && !backwardChange) {
        break;
      }

      //
      // if we are past the first iteration and there has been no change twice,
      // quit doing it!
      //
      if (keepSortingForward && x > 0 && !lastForwardChange && !forwardChange) {
        keepSortingForward = false;
      }
      lastForwardChange = forwardChange;
      forwardChange = false;
      backwardChange = false;
    } // finished sorting

    return transforms;
  }

  /**
   * Gets transformHandlers
   *
   * @return value of transformHandlers
   */
  public Map<String, IBeamPipelineTransformHandler> getTransformHandlers() {
    return transformHandlers;
  }

  /**
   * @param transformHandlers The transformHandlers to set
   */
  public void setTransformHandlers(Map<String, IBeamPipelineTransformHandler> transformHandlers) {
    this.transformHandlers = transformHandlers;
  }

  /**
   * Gets genericTransformHandler
   *
   * @return value of genericTransformHandler
   */
  public IBeamPipelineTransformHandler getGenericTransformHandler() {
    return genericTransformHandler;
  }

  /**
   * @param genericTransformHandler The genericTransformHandler to set
   */
  public void setGenericTransformHandler(IBeamPipelineTransformHandler genericTransformHandler) {
    this.genericTransformHandler = genericTransformHandler;
  }
}
