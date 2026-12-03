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

package org.apache.hop.pipeline.transforms.update;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.loadsave.LoadSaveTester;
import org.apache.hop.pipeline.transforms.loadsave.initializer.IInitializer;
import org.apache.hop.pipeline.transforms.loadsave.validator.IFieldLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.IFieldLoadSaveValidatorFactory;
import org.apache.hop.pipeline.transforms.loadsave.validator.ListLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.ObjectValidator;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.Mockito;

class UpdateMetaTest implements IInitializer<ITransformMeta> {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private TransformMeta transformMeta;
  private Update upd;
  private UpdateData ud;
  private UpdateMeta umi;
  LoadSaveTester loadSaveTester;
  Class<UpdateMeta> testMetaClass = UpdateMeta.class;
  private TransformMockHelper<UpdateMeta, UpdateData> mockHelper;

  @BeforeEach
  void setUp() throws HopException {
    HopEnvironment.init();
    PluginRegistry.init();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("delete1");

    Map<String, String> vars = new HashMap<>();
    vars.put("max.sz", "10");

    umi = new UpdateMeta();
    ud = new UpdateData();

    PluginRegistry plugReg = PluginRegistry.getInstance();
    String deletePid = plugReg.getPluginId(TransformPluginType.class, umi);

    transformMeta = new TransformMeta(deletePid, "delete", umi);
    Pipeline pipeline = new LocalPipelineEngine(pipelineMeta);
    pipeline.setVariables(vars);
    pipelineMeta.addTransform(transformMeta);
    mockHelper = new TransformMockHelper<>("Update", UpdateMeta.class, UpdateData.class);
    Mockito.when(
            mockHelper.logChannelFactory.create(Mockito.any(), Mockito.any(ILoggingObject.class)))
        .thenReturn(mockHelper.iLogChannel);

    upd = new Update(transformMeta, umi, ud, 1, pipelineMeta, pipeline);

    List<String> attributes =
        Arrays.asList(
            "connection",
            "lookup",
            "commit",
            "error_ignored",
            "ignore_flag_field",
            "skip_lookup",
            "compare_in_database",
            "use_batch",
            "rows_per_statement");

    Map<String, String> getterMap =
        new HashMap<>() {
          {
            put("connection", "getConnection");
            put("lookup", "getLookupField");
            put("commit", "getCommitSize");
            put("error_ignored", "isErrorIgnored");
            put("ignore_flag_field", "getIgnoreFlagField");
            put("skip_lookup", "isSkipLookup");
            put("compare_in_database", "isCompareInDatabase");
            put("use_batch", "isUseBatchUpdate");
            put("rows_per_statement", "getRowsPerStatement");
          }
        };
    Map<String, String> setterMap =
        new HashMap<>() {
          {
            put("connection", "setConnection");
            put("lookup", "setLookupField");
            put("commit", "setCommitSize");
            put("error_ignored", "setErrorIgnored");
            put("ignore_flag_field", "setIgnoreFlagField");
            put("skip_lookup", "setSkipLookup");
            put("compare_in_database", "setCompareInDatabase");
            put("use_batch", "setUseBatchUpdate");
            put("rows_per_statement", "setRowsPerStatement");
          }
        };

    Map<String, IFieldLoadSaveValidator<?>> attrValidatorMap = new HashMap<>();
    Map<String, IFieldLoadSaveValidator<?>> typeValidatorMap = new HashMap<>();

    loadSaveTester =
        new LoadSaveTester(
            testMetaClass,
            attributes,
            getterMap,
            setterMap,
            attrValidatorMap,
            typeValidatorMap,
            this);

    IFieldLoadSaveValidatorFactory validatorFactory =
        loadSaveTester.getFieldLoadSaveValidatorFactory();

    validatorFactory.registerValidator(
        validatorFactory.getName(UpdateLookupField.class),
        new ObjectValidator<>(
            validatorFactory,
            UpdateLookupField.class,
            Arrays.asList("schema", "table", "key", "value"),
            new HashMap<>() {
              {
                put("schema", "getSchemaName");
                put("table", "getTableName");
                put("key", "getLookupKeys");
                put("value", "getUpdateFields");
              }
            },
            new HashMap<>() {
              {
                put("schema", "setSchemaName");
                put("table", "setTableName");
                put("key", "setLookupKeys");
                put("value", "setUpdateFields");
              }
            }));

    validatorFactory.registerValidator(
        validatorFactory.getName(List.class, UpdateLookupField.class),
        new ListLoadSaveValidator<>(new UpdateLookupFieldLoadSaveValidator()));

    validatorFactory.registerValidator(
        validatorFactory.getName(UpdateKeyField.class),
        new ObjectValidator<>(
            validatorFactory,
            UpdateKeyField.class,
            Arrays.asList("name", "field", "condition", "name2"),
            new HashMap<>() {
              {
                put("name", "getKeyStream");
                put("field", "getKeyLookup");
                put("condition", "getKeyCondition");
                put("name2", "getKeyStream2");
              }
            },
            new HashMap<>() {
              {
                put("name", "setKeyStream");
                put("field", "setKeyLookup");
                put("condition", "setKeyCondition");
                put("name2", "setKeyStream2");
              }
            }));

    validatorFactory.registerValidator(
        validatorFactory.getName(List.class, UpdateKeyField.class),
        new ListLoadSaveValidator<>(new UpdateKeyFieldLoadSaveValidator()));

    validatorFactory.registerValidator(
        validatorFactory.getName(UpdateField.class),
        new ObjectValidator<>(
            validatorFactory,
            UpdateField.class,
            Arrays.asList("name", "rename"),
            new HashMap<>() {
              {
                put("name", "getUpdateLookup");
                put("rename", "getUpdateStream");
              }
            },
            new HashMap<>() {
              {
                put("name", "setUpdateLookup");
                put("rename", "setUpdateStream");
              }
            }));

    validatorFactory.registerValidator(
        validatorFactory.getName(List.class, UpdateField.class),
        new ListLoadSaveValidator<>(new UpdateFieldLoadSaveValidator()));
  }

  @AfterEach
  void cleanUp() {
    mockHelper.cleanUp();
  }

  @Test
  void testCommitCountFixed() {
    umi.setCommitSize("100");
    assertEquals(100, umi.getCommitSize(upd));
  }

  @Test
  void testCommitCountVar() {
    umi.setCommitSize("${max.sz}");
    assertEquals(10, umi.getCommitSize(upd));
  }

  @Test
  void testCommitCountMissedVar() {
    umi.setCommitSize("missed-var");
    assertThrows(Exception.class, () -> umi.getCommitSize(upd));
  }

  /**
   * The lookup keys build the WHERE clause of the UPDATE, so an empty key grid can only produce
   * invalid SQL - check() has to say so at design time rather than let the database complain at
   * runtime. See <a href="https://github.com/apache/hop/issues/4772">issue #4772</a>.
   */
  @Test
  void checkReportsMissingKeyFields() {
    UpdateLookupField lookupField = new UpdateLookupField();
    lookupField.setTableName("table_name");
    lookupField.setLookupKeys(new ArrayList<>());
    lookupField.setUpdateFields(List.of(new UpdateField("name", "name")));
    umi.setLookupField(lookupField);

    List<ICheckResult> remarks = new ArrayList<>();
    umi.check(
        remarks,
        null,
        transformMeta,
        new RowMeta(),
        new String[] {"previous transform"},
        new String[0],
        null,
        new Variables(),
        new MemoryMetadataProvider());

    assertTrue(
        remarks.stream()
            .anyMatch(
                r ->
                    r.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && r.getText().contains("No key fields are specified")),
        "check() should flag the empty key grid, got: " + remarks);
  }

  // Call the allocate method on the LoadSaveTester meta class
  @Override
  public void modify(ITransformMeta someMeta) {

    if (someMeta instanceof UpdateMeta) {
      UpdateLookupField dlf = ((UpdateMeta) someMeta).getLookupField();
      dlf.getLookupKeys().clear();
      dlf.getLookupKeys()
          .addAll(
              Arrays.asList(
                  new UpdateKeyField("StreamField1", "=", "1", null),
                  new UpdateKeyField("StreamField2", "<>", "20", null),
                  new UpdateKeyField("StreamField3", "BETWEEN", "1", "10"),
                  new UpdateKeyField("StreamField4", "<=", "3", null),
                  new UpdateKeyField("StreamField5", ">=", "40", null)));
      dlf.getUpdateFields()
          .addAll(
              Arrays.asList(
                  new UpdateField("TableField1", "StreamField1"),
                  new UpdateField("TableField2", "StreamField2"),
                  new UpdateField("TableField3", "StreamField3"),
                  new UpdateField("TableField4", "StreamField4"),
                  new UpdateField("TableField5", "StreamField5")));
    }
  }

  @Test
  void testSerialization() throws HopException {
    loadSaveTester.testSerialization();
  }

  public class UpdateLookupFieldLoadSaveValidator
      implements IFieldLoadSaveValidator<UpdateLookupField> {
    final Random rand = new Random();

    @Override
    public UpdateLookupField getTestObject() {
      return new UpdateLookupField(
          UUID.randomUUID().toString(),
          UUID.randomUUID().toString(),
          new ArrayList<>(),
          new ArrayList<>());
    }

    @Override
    public boolean validateTestObject(UpdateLookupField testObject, Object actual) {
      if (!(actual instanceof UpdateLookupField)) {
        return false;
      }
      UpdateLookupField another = (UpdateLookupField) actual;
      return new EqualsBuilder()
          .append(testObject.getSchemaName(), another.getSchemaName())
          .append(testObject.getTableName(), another.getTableName())
          .append(testObject.getLookupKeys(), another.getLookupKeys())
          .append(testObject.getUpdateFields(), another.getUpdateFields())
          .isEquals();
    }
  }

  public class UpdateFieldLoadSaveValidator implements IFieldLoadSaveValidator<UpdateField> {
    final Random rand = new Random();

    @Override
    public UpdateField getTestObject() {
      return new UpdateField(UUID.randomUUID().toString(), UUID.randomUUID().toString());
    }

    @Override
    public boolean validateTestObject(UpdateField testObject, Object actual) {
      if (!(actual instanceof UpdateField)) {
        return false;
      }
      UpdateField another = (UpdateField) actual;
      return new EqualsBuilder()
          .append(testObject.getUpdateLookup(), another.getUpdateLookup())
          .append(testObject.getUpdateStream(), another.getUpdateStream())
          .isEquals();
    }
  }

  public class UpdateKeyFieldLoadSaveValidator implements IFieldLoadSaveValidator<UpdateKeyField> {
    final Random rand = new Random();

    @Override
    public UpdateKeyField getTestObject() {
      return new UpdateKeyField(
          UUID.randomUUID().toString(),
          "=",
          UUID.randomUUID().toString(),
          UUID.randomUUID().toString());
    }

    @Override
    public boolean validateTestObject(UpdateKeyField testObject, Object actual) {
      if (!(actual instanceof UpdateKeyField)) {
        return false;
      }
      UpdateKeyField another = (UpdateKeyField) actual;
      return new EqualsBuilder()
          .append(testObject.getKeyLookup(), another.getKeyLookup())
          .append(testObject.getKeyCondition(), another.getKeyCondition())
          .append(testObject.getKeyStream(), another.getKeyStream())
          .append(testObject.getKeyStream2(), another.getKeyStream2())
          .isEquals();
    }
  }
}
