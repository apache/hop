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

package org.apache.hop.datacatalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.datacatalog.ISchemaCapability.CatalogField;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoTabularColumn;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The checks of transforms against the project's default data catalog. */
class CatalogTransformCheckTest {

  private static final String CUSTOMERS = "/data/customers.csv";

  private MemoryMetadataProvider provider;
  private IVariables variables;

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    FakeCatalog.reset();
    FakeCatalog.schemas.put(
        CUSTOMERS,
        CatalogAnswer.known(
            List.of(field("id", "bigint", "NUMBER"), field("name", "varchar(80)", "STRING"))));
    provider = new MemoryMetadataProvider();
    provider
        .getSerializer(DataCatalog.class)
        .save(new DataCatalog("catalog", null, new FakeCatalog()));
    variables = new Variables();
    variables.setVariable(DataCatalog.VARIABLE_DEFAULT_DATA_CATALOG, "${CATALOG}");
    variables.setVariable("CATALOG", "catalog");
  }

  private static CatalogField field(String name, String nativeType, String type) {
    return new CatalogField(name, nativeType, type, null, Set.of(), Set.of());
  }

  private static FileIoTabularColumn column(String name, String type) {
    return new FileIoTabularColumn(name, type, -1, -1, null, null, false);
  }

  /** A transform that reads a file with these columns, as CSV file input does. */
  private static TransformMeta reader(
      String name, String filename, FileIoTabularColumn... columns) {
    ITransformMeta meta =
        mock(ITransformMeta.class, withSettings().extraInterfaces(IDeclaresLineage.class));
    when(((IDeclaresLineage) meta).declaredLineage(any(), any()))
        .thenReturn(
            List.of(
                new IDeclaresLineage.DeclaredFile(
                    FileIoOperation.READ,
                    filename,
                    columns.length == 0
                        ? null
                        : new FileIoContentSchema("csv", List.of(columns), List.of()))));
    TransformMeta transformMeta = new TransformMeta(name, name, meta);
    transformMeta.setTransformPluginId("Fake");
    return transformMeta;
  }

  private List<ICheckResult> check(TransformMeta... transforms) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    List<ICheckResult> remarks = new ArrayList<>();
    try (CatalogTransformCheck check =
        CatalogTransformCheck.forDefaultCatalog(variables, provider)) {
      for (TransformMeta transform : transforms) {
        pipelineMeta.addTransform(transform);
      }
      for (TransformMeta transform : transforms) {
        check.check(remarks, pipelineMeta, transform);
      }
    }
    return remarks;
  }

  private static String types(List<ICheckResult> remarks) {
    return remarks.stream()
        .map(r -> r.getType() + ":" + r.getText())
        .collect(Collectors.joining("\n"));
  }

  @Test
  void fieldsThatMatchTheCatalogAreReportedAsOk() {
    List<ICheckResult> remarks =
        check(reader("Read", CUSTOMERS, column("id", "Integer"), column("name", "String")));

    assertEquals(1, remarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_OK, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().contains("file /data/customers.csv"), types(remarks));
    assertEquals("Read", remarks.get(0).getSourceInfo().getName());
  }

  @Test
  void aMissingFieldAndAnotherTypeAreErrorsAnExtraFieldIsAWarning() {
    FakeCatalog.schemas.put(
        CUSTOMERS,
        CatalogAnswer.known(
            List.of(
                field("id", "varchar(10)", "STRING"), field("email", "varchar(80)", "STRING"))));

    List<ICheckResult> remarks =
        check(reader("Read", CUSTOMERS, column("id", "Integer"), column("name", "String")));

    assertEquals(3, remarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().endsWith(": name"), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(1).getType());
    assertTrue(remarks.get(1).getText().endsWith(": id (Integer, varchar(10))"), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(2).getType());
    assertTrue(remarks.get(2).getText().endsWith(": email"), types(remarks));
  }

  @Test
  void aDeprecatedDatasetIsAWarningEvenWithoutDeclaredFields() {
    FakeCatalog.deprecated.put(CUSTOMERS, "Use customers_v2");

    List<ICheckResult> remarks = check(reader("Read", CUSTOMERS));

    assertEquals(1, remarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().endsWith(": Use customers_v2"), types(remarks));
  }

  @Test
  void aDatasetTheCatalogDoesNotHaveOrCanNotAnswerIsAComment() {
    FakeCatalog.schemas.put(
        "/data/new.csv", CatalogAnswer.unknown(CatalogAnswer.Reason.ERROR, "HTTP 500"));

    List<ICheckResult> remarks =
        check(
            reader("Read old", "/data/old.csv", column("id", "Integer")),
            reader("Read new", "/data/new.csv", column("id", "Integer")));

    assertEquals(2, remarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_COMMENT, remarks.get(0).getType());
    assertEquals(ICheckResult.TYPE_RESULT_COMMENT, remarks.get(1).getType());
    assertTrue(remarks.get(1).getText().contains("ERROR: HTTP 500"), types(remarks));
  }

  @Test
  void theCatalogIsAskedOncePerDataset() {
    check(
        reader("Read", CUSTOMERS, column("id", "Integer")),
        reader("Read again", CUSTOMERS, column("name", "String")));

    assertEquals(1, FakeCatalog.resolves);
    assertEquals(1, FakeCatalog.connects);
  }

  @Test
  void aCatalogThatDoesNotExistIsReportedOnce() {
    variables.setVariable("CATALOG", "nothing");

    List<ICheckResult> remarks =
        check(
            reader("Read", CUSTOMERS, column("id", "Integer")),
            reader("Read more", "/data/more.csv", column("id", "Integer")));

    assertEquals(1, remarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().contains("'nothing'"), types(remarks));
  }

  @Test
  void aCatalogThatCanNotBeReachedIsReportedOnceAndNotAskedAgain() {
    FakeCatalog.resolveAnswer =
        CatalogAnswer.unknown(CatalogAnswer.Reason.UNREACHABLE, "connection refused");

    List<ICheckResult> remarks =
        check(
            reader("Read", CUSTOMERS, column("id", "Integer")),
            reader("Read more", "/data/more.csv", column("id", "Integer")),
            reader("Read even more", "/data/even-more.csv", column("id", "Integer")));

    assertEquals(1, remarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(0).getType());
    assertTrue(
        remarks.get(0).getText().contains("UNREACHABLE: connection refused"), types(remarks));
    assertEquals(1, FakeCatalog.resolves);
  }

  @Test
  void aCatalogThatThrowsIsReportedAsNotCompared() {
    FakeCatalog.resolveFailure = new IllegalStateException("plugin bug");

    List<ICheckResult> remarks =
        check(
            reader("Read", CUSTOMERS, column("id", "Integer")),
            reader("Read more", "/data/more.csv", column("id", "Integer")));

    assertEquals(1, remarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().endsWith(": plugin bug"), types(remarks));
    assertEquals(1, FakeCatalog.resolves);
  }

  @Test
  void transformsThatDeclareNoDatasetDoNotConnect() {
    TransformMeta nothing = new TransformMeta("Nothing", "Nothing", mock(ITransformMeta.class));
    nothing.setTransformPluginId("Fake");

    assertTrue(check(nothing).isEmpty());
    assertEquals(0, FakeCatalog.connects);
  }

  @Test
  void withoutADefaultCatalogThereIsNoCheck() {
    assertNull(CatalogTransformCheck.forDefaultCatalog(new Variables(), provider));
  }

  @Test
  void checkingAPipelineComparesItsTransformsWithTheDefaultCatalog() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(reader("Read", CUSTOMERS, column("id", "Date")));
    List<ICheckResult> remarks = new ArrayList<>();

    pipelineMeta.checkTransforms(remarks, false, null, variables, provider);

    List<ICheckResult> catalogRemarks =
        remarks.stream().filter(r -> r.getText().contains("data catalog 'catalog'")).toList();
    assertEquals(2, catalogRemarks.size(), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, catalogRemarks.get(0).getType());
    assertTrue(catalogRemarks.get(0).getText().endsWith(": id (Date, bigint)"), types(remarks));
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, catalogRemarks.get(1).getType());

    // Without a default data catalog the check of the pipeline is what it was
    remarks.clear();
    pipelineMeta.checkTransforms(remarks, false, null, new Variables(), provider);
    assertTrue(
        remarks.stream().noneMatch(r -> r.getText().contains("data catalog")), types(remarks));
  }

  /** A catalog that knows file datasets by path, with the schemas and deprecations tests set. */
  public static class FakeCatalog extends CatalogSchemasTest.PlainCatalog
      implements ISchemaCapability, IDeprecationCapability {
    static Map<String, CatalogAnswer<List<CatalogField>>> schemas;
    static Map<String, String> deprecated;
    static int resolves;
    static int connects;
    static CatalogAnswer<CatalogEntityId> resolveAnswer;
    static RuntimeException resolveFailure;

    static void reset() {
      schemas = new HashMap<>();
      deprecated = new HashMap<>();
      resolves = 0;
      connects = 0;
      resolveAnswer = null;
      resolveFailure = null;
    }

    @Override
    public FakeCatalog clone() {
      return new FakeCatalog();
    }

    @Override
    public void initialize(IVariables variables, IHopMetadataProvider metadataProvider) {
      connects++;
    }

    @Override
    public CatalogAnswer<CatalogEntityId> resolve(DatasetRef dataset) {
      resolves++;
      if (resolveFailure != null) {
        throw resolveFailure;
      }
      if (resolveAnswer != null) {
        return resolveAnswer;
      }
      String path = dataset.name();
      return schemas.containsKey(path) || deprecated.containsKey(path)
          ? CatalogAnswer.known(new CatalogEntityId(path))
          : CatalogAnswer.notFound();
    }

    @Override
    public CatalogAnswer<List<CatalogField>> schema(CatalogEntityId id) {
      return schemas.getOrDefault(id.value(), CatalogAnswer.notFound());
    }

    @Override
    public CatalogAnswer<Deprecation> deprecation(CatalogEntityId id) {
      String note = deprecated.get(id.value());
      return CatalogAnswer.known(new Deprecation(note != null, note, null));
    }
  }
}
