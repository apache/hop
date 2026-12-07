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

package org.apache.hop.workflow.actions.checkdatacatalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.Result;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.datacatalog.CatalogAnswer;
import org.apache.hop.datacatalog.CatalogAnswer.Reason;
import org.apache.hop.datacatalog.CatalogDataset;
import org.apache.hop.datacatalog.CatalogDatasetType;
import org.apache.hop.datacatalog.CatalogEntityId;
import org.apache.hop.datacatalog.DataCatalog;
import org.apache.hop.datacatalog.DatasetRef;
import org.apache.hop.datacatalog.IAssertionCapability;
import org.apache.hop.datacatalog.IDataCatalog;
import org.apache.hop.datacatalog.IDeprecationCapability;
import org.apache.hop.datacatalog.IFreshnessCapability;
import org.apache.hop.datacatalog.ISchemaCapability;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoTabularColumn;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionSerializationTestUtil;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ActionCheckDataCatalogTest {

  private static final CatalogEntityId ORDERS = new CatalogEntityId("urn:orders");

  /** A catalog whose answers each test sets; copies share them, as a real catalog would. */
  @Getter
  @Setter
  public static class FakeCatalog
      implements IDataCatalog, IDeprecationCapability, IFreshnessCapability, IAssertionCapability {
    static CatalogAnswer<CatalogEntityId> resolved;
    static CatalogAnswer<Deprecation> deprecation;
    static CatalogAnswer<Instant> lastUpdated;
    static CatalogAnswer<List<AssertionResult>> assertions;
    static final List<DatasetRef> asked = new ArrayList<>();

    private String pluginId = "fake";
    private String pluginName = "Fake catalog";

    @Override
    public FakeCatalog clone() {
      return new FakeCatalog();
    }

    @Override
    public void initialize(IVariables variables, IHopMetadataProvider metadataProvider) {
      // Nothing to prepare
    }

    @Override
    public CatalogAnswer<String> ping() {
      return CatalogAnswer.known("fake");
    }

    @Override
    public CatalogAnswer<CatalogEntityId> resolve(DatasetRef dataset) {
      asked.add(dataset);
      return resolved;
    }

    @Override
    public CatalogAnswer<Deprecation> deprecation(CatalogEntityId id) {
      return deprecation;
    }

    @Override
    public CatalogAnswer<Instant> lastUpdated(CatalogEntityId id) {
      return lastUpdated;
    }

    @Override
    public CatalogAnswer<List<AssertionResult>> latestAssertionResults(CatalogEntityId id) {
      return assertions;
    }

    @Override
    public void close() {
      // Nothing to release
    }
  }

  /** A catalog that only knows which datasets it has. */
  @Getter
  @Setter
  public static class MinimalCatalog implements IDataCatalog {
    private String pluginId = "minimal";
    private String pluginName = "Minimal catalog";

    @Override
    public MinimalCatalog clone() {
      return new MinimalCatalog();
    }

    @Override
    public void initialize(IVariables variables, IHopMetadataProvider metadataProvider) {
      // Nothing to prepare
    }

    @Override
    public CatalogAnswer<String> ping() {
      return CatalogAnswer.known("minimal");
    }

    @Override
    public CatalogAnswer<CatalogEntityId> resolve(DatasetRef dataset) {
      return CatalogAnswer.known(ORDERS);
    }

    @Override
    public void close() {
      // Nothing to release
    }
  }

  /** A catalog that also knows the fields of datasets, and has datasets by file name. */
  public static class SchemaCatalog extends FakeCatalog implements ISchemaCapability {
    static Map<String, CatalogAnswer<CatalogEntityId>> byName;
    static CatalogAnswer<List<CatalogField>> schema;

    @Override
    public SchemaCatalog clone() {
      return new SchemaCatalog();
    }

    @Override
    public CatalogAnswer<CatalogEntityId> resolve(DatasetRef dataset) {
      asked.add(dataset);
      return byName.getOrDefault(dataset.name(), resolved);
    }

    @Override
    public CatalogAnswer<List<CatalogField>> schema(CatalogEntityId id) {
      return schema;
    }
  }

  /** The action, with the pipeline a test builds instead of one from a file. */
  static class PipelineCheck extends ActionCheckDataCatalog {
    private final PipelineMeta pipelineMeta;

    PipelineCheck(PipelineMeta pipelineMeta) {
      super("check");
      this.pipelineMeta = pipelineMeta;
    }

    @Override
    PipelineMeta loadPipeline(String filename) {
      return pipelineMeta;
    }
  }

  private MemoryMetadataProvider provider;

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    FakeCatalog.resolved = CatalogAnswer.known(ORDERS);
    FakeCatalog.deprecation = CatalogAnswer.notFound();
    FakeCatalog.lastUpdated = CatalogAnswer.known(Instant.now().minus(Duration.ofMinutes(5)));
    FakeCatalog.assertions = CatalogAnswer.notFound();
    FakeCatalog.asked.clear();
    SchemaCatalog.byName = new HashMap<>();
    SchemaCatalog.schema =
        CatalogAnswer.known(
            List.of(
                catalogField("id", "bigint", "NUMBER"),
                catalogField("name", "varchar(80)", "STRING")));

    provider = new MemoryMetadataProvider();
    provider
        .getSerializer(DataCatalog.class)
        .save(new DataCatalog("prod", null, new FakeCatalog()));
    provider
        .getSerializer(DataCatalog.class)
        .save(new DataCatalog("minimal", null, new MinimalCatalog()));
    provider
        .getSerializer(DataCatalog.class)
        .save(new DataCatalog("schema", null, new SchemaCatalog()));
    DatabaseMeta warehouse = new DatabaseMeta();
    warehouse.setName("warehouse");
    warehouse.setHostname("db.example.com");
    warehouse.setPort("5432");
    warehouse.setDBName("sales");
    provider.getSerializer(DatabaseMeta.class).save(warehouse);
  }

  private ActionCheckDataCatalog action(String catalog, CatalogDataset... datasets) {
    ActionCheckDataCatalog action = new ActionCheckDataCatalog("check");
    action.setCatalogName(catalog);
    action.setMaxAge("1");
    action.setMaxAgeUnit(CatalogAgeUnit.HOURS);
    action.getDatasets().addAll(List.of(datasets));
    action.setMetadataProvider(provider);
    action.setParentWorkflowMeta(new WorkflowMeta());
    return action;
  }

  private static ISchemaCapability.CatalogField catalogField(
      String name, String nativeType, String type) {
    return new ISchemaCapability.CatalogField(name, nativeType, type, null, Set.of(), Set.of());
  }

  /** A transform that reads or writes a file with these fields. */
  private static TransformMeta fileTransform(
      String name, FileIoOperation operation, String filename, String... nameAndType) {
    List<FileIoTabularColumn> columns = new ArrayList<>();
    for (int i = 0; i < nameAndType.length; i += 2) {
      columns.add(
          new FileIoTabularColumn(nameAndType[i], nameAndType[i + 1], -1, -1, null, null, false));
    }
    ITransformMeta meta =
        mock(ITransformMeta.class, withSettings().extraInterfaces(IDeclaresLineage.class));
    when(((IDeclaresLineage) meta).declaredLineage(any(), any()))
        .thenReturn(
            List.of(
                new IDeclaresLineage.DeclaredFile(
                    operation,
                    filename,
                    columns.isEmpty()
                        ? null
                        : new FileIoContentSchema("csv", columns, List.of()))));
    TransformMeta transformMeta = new TransformMeta(name, name, meta);
    transformMeta.setTransformPluginId("Fake");
    return transformMeta;
  }

  /** The action checking the datasets of a pipeline with these transforms, and nothing else. */
  private ActionCheckDataCatalog pipelineAction(TransformMeta... transforms) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    for (TransformMeta transform : transforms) {
      pipelineMeta.addTransform(transform);
    }
    ActionCheckDataCatalog action = new PipelineCheck(pipelineMeta);
    action.setCatalogName("schema");
    action.setPipelineFilename("${PROJECT_HOME}/load.hpl");
    action.setMaxAge("1");
    action.setMaxAgeUnit(CatalogAgeUnit.HOURS);
    action.setMetadataProvider(provider);
    action.setParentWorkflowMeta(new WorkflowMeta());
    return action;
  }

  private ActionCheckDataCatalog readCustomers() {
    return pipelineAction(
        fileTransform(
            "Read",
            FileIoOperation.READ,
            "/data/customers.csv",
            "id",
            "Integer",
            "name",
            "String"));
  }

  @Test
  void theFieldsAPipelineDeclaresAreCheckedAgainstTheCatalog() {
    assertTrue(readCustomers().execute(new Result(), 0).isResult());
    assertEquals(DatasetRef.of("file", "/data/customers.csv"), FakeCatalog.asked.get(0));

    // A column the transform reads that is gone
    SchemaCatalog.schema = CatalogAnswer.known(List.of(catalogField("id", "bigint", "NUMBER")));
    Result missing = readCustomers().execute(new Result(), 0);
    assertFalse(missing.isResult());
    assertEquals(0, missing.getNrErrors());

    // A column that holds another kind of value now
    SchemaCatalog.schema =
        CatalogAnswer.known(
            List.of(
                catalogField("id", "varchar(10)", "STRING"),
                catalogField("name", "varchar(80)", "STRING")));
    assertFalse(readCustomers().execute(new Result(), 0).isResult());
  }

  @Test
  void aFieldOnlyTheCatalogHasIsLoggedNotFailed() {
    SchemaCatalog.schema =
        CatalogAnswer.known(
            List.of(
                catalogField("id", "bigint", "NUMBER"),
                catalogField("name", "varchar(80)", "STRING"),
                catalogField("email", "varchar(80)", "STRING")));

    assertTrue(readCustomers().execute(new Result(), 0).isResult());
  }

  @Test
  void aDatasetThePipelineOnlyWritesMayNotBeInTheCatalogYet() {
    SchemaCatalog.byName.put("/data/out.csv", CatalogAnswer.notFound());
    ActionCheckDataCatalog writes =
        pipelineAction(
            fileTransform("Write", FileIoOperation.WRITE, "/data/out.csv", "id", "Integer"));
    assertTrue(writes.execute(new Result(), 0).isResult());

    ActionCheckDataCatalog reads =
        pipelineAction(
            fileTransform("Read", FileIoOperation.READ, "/data/out.csv", "id", "Integer"));
    assertFalse(reads.execute(new Result(), 0).isResult());
  }

  @Test
  void theAgeOfTheDataAndAssertionsOnlyCountForDatasetsThePipelineReads() {
    FakeCatalog.lastUpdated = CatalogAnswer.known(Instant.now().minus(Duration.ofDays(3)));
    FakeCatalog.assertions =
        CatalogAnswer.known(
            List.of(
                new IAssertionCapability.AssertionResult(
                    "a1", "row count", IAssertionCapability.Outcome.FAILED, Instant.now())));

    ActionCheckDataCatalog writes =
        pipelineAction(
            fileTransform("Write", FileIoOperation.WRITE, "/data/customers.csv", "id", "Integer"));
    assertTrue(writes.execute(new Result(), 0).isResult());
    assertFalse(readCustomers().execute(new Result(), 0).isResult());

    // A deprecated dataset fails both
    FakeCatalog.lastUpdated = CatalogAnswer.known(Instant.now());
    FakeCatalog.assertions = CatalogAnswer.notFound();
    FakeCatalog.deprecation =
        CatalogAnswer.known(new IDeprecationCapability.Deprecation(true, null, null));
    writes =
        pipelineAction(
            fileTransform("Write", FileIoOperation.WRITE, "/data/customers.csv", "id", "Integer"));
    assertFalse(writes.execute(new Result(), 0).isResult());
  }

  @Test
  void fieldsTheCatalogDoesNotKnowAreAnUnknownAnswer() {
    SchemaCatalog.schema = CatalogAnswer.notFound();
    assertFalse(readCustomers().execute(new Result(), 0).isResult());

    ActionCheckDataCatalog action = readCustomers();
    action.setUnknownAnswer(CatalogUnknownAnswer.IGNORE);
    assertTrue(action.execute(new Result(), 0).isResult());

    // A dataset without declared fields is not asked for its fields
    ActionCheckDataCatalog noFields =
        pipelineAction(fileTransform("Read", FileIoOperation.READ, "/data/customers.csv"));
    assertTrue(noFields.execute(new Result(), 0).isResult());
  }

  @Test
  void aListedDatasetThePipelineAlsoReadsIsCheckedOnceWithItsFields() {
    assertTrue(readCustomersAndList().execute(new Result(), 0).isResult());
    assertEquals(1, FakeCatalog.asked.size());

    // The fields the pipeline declares are still compared
    SchemaCatalog.schema = CatalogAnswer.known(List.of(catalogField("id", "bigint", "NUMBER")));
    assertFalse(readCustomersAndList().execute(new Result(), 0).isResult());

    // A listed dataset the catalog doesn't have is asked for once
    FakeCatalog.asked.clear();
    SchemaCatalog.byName.put("/data/customers.csv", CatalogAnswer.notFound());
    assertFalse(readCustomersAndList().execute(new Result(), 0).isResult());
    assertEquals(1, FakeCatalog.asked.size());
  }

  private ActionCheckDataCatalog readCustomersAndList() {
    ActionCheckDataCatalog action = readCustomers();
    action
        .getDatasets()
        .add(new CatalogDataset(CatalogDatasetType.FILE, null, null, "/data/customers.csv"));
    return action;
  }

  @Test
  void aPipelineIsEnoughToCheck() {
    ActionCheckDataCatalog action = new ActionCheckDataCatalog("check");
    action.setCatalogName("prod");
    action.setPipelineFilename("load.hpl");
    List<ICheckResult> remarks = new ArrayList<>();

    action.check(remarks, new WorkflowMeta(), new Variables(), provider);

    assertTrue(remarks.isEmpty(), remarks.toString());
  }

  private ActionCheckDataCatalog action() {
    return action("prod", new CatalogDataset(CatalogDatasetType.CATALOG_ID, null, null, "urn:x"));
  }

  @Test
  void aDatasetThatPassesEveryCheckGivesTrue() {
    Result result = action().execute(new Result(), 0);

    assertTrue(result.isResult());
    assertEquals(0, result.getNrErrors());
  }

  @Test
  void aDatasetTheCatalogDoesNotHaveFailsTheCheck() {
    FakeCatalog.resolved = CatalogAnswer.notFound();

    Result result = action().execute(new Result(), 0);

    assertFalse(result.isResult());
    assertEquals(0, result.getNrErrors());
  }

  @Test
  void aDeprecatedDatasetFailsOnlyWhenThatIsChecked() {
    FakeCatalog.deprecation =
        CatalogAnswer.known(new IDeprecationCapability.Deprecation(true, "Use v2", null));
    assertFalse(action().execute(new Result(), 0).isResult());

    ActionCheckDataCatalog action = action();
    action.setCheckDeprecation(false);
    assertTrue(action.execute(new Result(), 0).isResult());
  }

  @Test
  void dataOlderThanTheMaximumAgeFailsTheCheck() {
    FakeCatalog.lastUpdated = CatalogAnswer.known(Instant.now().minus(Duration.ofHours(2)));
    assertFalse(action().execute(new Result(), 0).isResult());

    ActionCheckDataCatalog action = action();
    action.setMaxAge("");
    assertTrue(action.execute(new Result(), 0).isResult());
  }

  @Test
  void unknownFreshnessFailsUnlessUnknownAnswersAreIgnored() {
    FakeCatalog.lastUpdated = CatalogAnswer.notFound();
    assertFalse(action().execute(new Result(), 0).isResult());

    ActionCheckDataCatalog action = action();
    action.setUnknownAnswer(CatalogUnknownAnswer.IGNORE);
    assertTrue(action.execute(new Result(), 0).isResult());
  }

  @Test
  void aFailedOrErroredAssertionFailsTheCheckAndOneThatNeverRanDoesNot() {
    FakeCatalog.assertions =
        CatalogAnswer.known(
            List.of(
                new IAssertionCapability.AssertionResult(
                    "a", "No null ids", IAssertionCapability.Outcome.PASSED, Instant.now()),
                new IAssertionCapability.AssertionResult(
                    "b", null, IAssertionCapability.Outcome.UNKNOWN, null)));
    assertTrue(action().execute(new Result(), 0).isResult());

    FakeCatalog.assertions =
        CatalogAnswer.known(
            List.of(
                new IAssertionCapability.AssertionResult(
                    "c", "Volume", IAssertionCapability.Outcome.ERROR, Instant.now())));
    assertFalse(action().execute(new Result(), 0).isResult());

    ActionCheckDataCatalog action = action();
    action.setCheckAssertions(false);
    assertTrue(action.execute(new Result(), 0).isResult());
  }

  @Test
  void anUnreachableCatalogFailsTheCheckOrIsIgnored() {
    FakeCatalog.resolved = CatalogAnswer.unknown(Reason.UNREACHABLE, "connection refused");
    Result failed = action().execute(new Result(), 0);
    assertFalse(failed.isResult());
    assertEquals(0, failed.getNrErrors());

    ActionCheckDataCatalog action = action();
    action.setUnknownAnswer(CatalogUnknownAnswer.IGNORE);
    assertTrue(action.execute(new Result(), 0).isResult());
  }

  @Test
  void aCheckTheCatalogTypeDoesNotSupportIsAnUnknownAnswer() {
    ActionCheckDataCatalog action =
        action("minimal", new CatalogDataset(CatalogDatasetType.CATALOG_ID, null, null, "urn:x"));
    assertFalse(action.execute(new Result(), 0).isResult());

    action.setUnknownAnswer(CatalogUnknownAnswer.IGNORE);
    assertTrue(action.execute(new Result(), 0).isResult());
  }

  @Test
  void aTableIsAskedForWithTheIdentityLineageGivesIt() {
    ActionCheckDataCatalog action =
        action(
            "prod", new CatalogDataset(CatalogDatasetType.TABLE, "warehouse", "public", "orders"));

    assertTrue(action.execute(new Result(), 0).isResult());

    DatasetRef asked = FakeCatalog.asked.get(0);
    assertTrue(asked.namespace().endsWith("://db.example.com:5432"), asked.namespace());
    assertEquals("sales.public.orders", asked.name());
  }

  @Test
  void aMissingCatalogOrConnectionIsAnError() {
    Result noCatalog = action("not-there").execute(new Result(), 0);
    assertFalse(noCatalog.isResult());
    assertEquals(1, noCatalog.getNrErrors());

    Result noConnection =
        action("prod", new CatalogDataset(CatalogDatasetType.TABLE, "nowhere", null, "orders"))
            .execute(new Result(), 0);
    assertFalse(noConnection.isResult());
    assertEquals(1, noConnection.getNrErrors());
  }

  @Test
  void theOptionsSurviveASaveAndLoad() throws Exception {
    ActionCheckDataCatalog action =
        ActionSerializationTestUtil.testSerialization(
            "/check-data-catalog-action.xml", ActionCheckDataCatalog.class, provider);

    assertEquals("prod-datahub", action.getCatalogName());
    assertTrue(action.isCheckDeprecation());
    assertEquals("26", action.getMaxAge());
    assertEquals(CatalogAgeUnit.HOURS, action.getMaxAgeUnit());
    assertFalse(action.isCheckAssertions());
    assertEquals(CatalogUnknownAnswer.IGNORE, action.getUnknownAnswer());
    assertEquals(3, action.getDatasets().size());
    CatalogDataset table = action.getDatasets().get(0);
    assertEquals(CatalogDatasetType.TABLE, table.getType());
    assertEquals("warehouse", table.getConnection());
    assertEquals("public", table.getSchema());
    assertEquals("orders", table.getName());
    assertEquals(CatalogDatasetType.CATALOG_ID, action.getDatasets().get(2).getType());
    // An action saved before the pipeline option has none
    assertNull(action.getPipelineFilename());
  }

  @Test
  void thePipelineSurvivesASaveAndLoad() throws Exception {
    ActionCheckDataCatalog action =
        ActionSerializationTestUtil.testSerialization(
            "/check-data-catalog-pipeline-action.xml", ActionCheckDataCatalog.class, provider);

    assertEquals("${PROJECT_HOME}/load-customers.hpl", action.getPipelineFilename());
    assertTrue(action.getDatasets().isEmpty());
  }

  @Test
  void aCloneHasItsOwnDatasets() {
    ActionCheckDataCatalog action = action();

    ActionCheckDataCatalog copy = (ActionCheckDataCatalog) action.clone();
    copy.getDatasets().get(0).setName("urn:changed");

    assertEquals("urn:x", action.getDatasets().get(0).getName());
  }

  @Test
  void theCheckReportsWhatIsMissing() {
    ActionCheckDataCatalog action = new ActionCheckDataCatalog("check");
    action.setMaxAge("soon");
    List<ICheckResult> remarks = new ArrayList<>();

    action.check(remarks, new WorkflowMeta(), new Variables(), provider);

    assertEquals(3, remarks.size());
    assertTrue(remarks.stream().allMatch(r -> r.getType() == ICheckResult.TYPE_RESULT_ERROR));
  }

  @Test
  void skippedChecksAreCounted() {
    ActionCheckDataCatalog action = action();
    action.setUnknownAnswer(CatalogUnknownAnswer.IGNORE);
    DatasetRef ref = DatasetRef.ofCatalogId("urn:x");

    FakeCatalog.lastUpdated = CatalogAnswer.notFound();
    FakeCatalog.assertions = CatalogAnswer.unknown(Reason.TIMEOUT, "no answer");
    assertEquals(List.of(), action.check(new FakeCatalog(), ref, Duration.ofHours(1)));
    assertEquals(2, action.skippedChecks());

    // Not knowing the dataset leaves nothing else to ask: all four checks are skipped
    FakeCatalog.resolved = CatalogAnswer.unknown(Reason.UNREACHABLE, "refused");
    assertEquals(List.of(), action.check(new FakeCatalog(), ref, Duration.ofHours(1)));
    assertEquals(4, action.skippedChecks());

    action.setCheckAssertions(false);
    action.check(new FakeCatalog(), ref, null);
    assertEquals(2, action.skippedChecks());
  }

  @Test
  void aTableOfAConnectionWithoutAHostIsAnError() throws Exception {
    DatabaseMeta embedded = new DatabaseMeta();
    embedded.setName("embedded");
    embedded.setDBName("/tmp/local.db");
    provider.getSerializer(DatabaseMeta.class).save(embedded);
    ActionCheckDataCatalog action =
        action("prod", new CatalogDataset(CatalogDatasetType.TABLE, "embedded", null, "orders"));
    action.setUnknownAnswer(CatalogUnknownAnswer.IGNORE);

    Result result = action.execute(new Result(), 0);

    assertFalse(result.isResult());
    assertEquals(1, result.getNrErrors());
    assertTrue(FakeCatalog.asked.isEmpty());
  }

  @Test
  void aStoppedWorkflowStopsTheChecks() {
    @SuppressWarnings("unchecked")
    IWorkflowEngine<WorkflowMeta> workflow = mock(IWorkflowEngine.class);
    when(workflow.isStopped()).thenReturn(true);
    when(workflow.getLogLevel()).thenReturn(LogLevel.BASIC);
    ActionCheckDataCatalog action = action();
    action.setParentWorkflow(workflow);

    Result result = action.execute(new Result(), 0);

    assertFalse(result.isResult());
    assertEquals(0, result.getNrErrors());
    assertTrue(FakeCatalog.asked.isEmpty());
  }

  @Test
  void theProblemsReadWell() {
    FakeCatalog catalog = new FakeCatalog();
    ActionCheckDataCatalog action = action();
    DatasetRef ref = DatasetRef.ofCatalogId("urn:x");

    FakeCatalog.resolved = CatalogAnswer.notFound();
    assertEquals(
        List.of("the catalog doesn't have this dataset"),
        action.check(catalog, ref, Duration.ofHours(1)));

    FakeCatalog.resolved = CatalogAnswer.known(ORDERS);
    FakeCatalog.deprecation =
        CatalogAnswer.known(new IDeprecationCapability.Deprecation(true, "Use v2", null));
    FakeCatalog.lastUpdated = CatalogAnswer.known(Instant.parse("2026-01-01T00:00:00Z"));
    assertEquals(
        List.of(
            "the dataset is deprecated: Use v2",
            "the data last changed at 2026-01-01T00:00:00Z, more than 1 hours ago"),
        action.check(catalog, ref, Duration.ofHours(1)));
  }

  @Test
  void evaluatesSuccessAndFailureHops() {
    assertTrue(new ActionCheckDataCatalog().isEvaluation());
  }
}
