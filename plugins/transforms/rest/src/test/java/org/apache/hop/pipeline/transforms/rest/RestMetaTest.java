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

package org.apache.hop.pipeline.transforms.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.encryption.TwoWayPasswordEncoderPluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.loadsave.LoadSaveTester;
import org.apache.hop.pipeline.transforms.loadsave.initializer.IInitializer;
import org.apache.hop.pipeline.transforms.loadsave.validator.EnumLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.IFieldLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.IFieldLoadSaveValidatorFactory;
import org.apache.hop.pipeline.transforms.loadsave.validator.IntLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.ListLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.LongLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.ObjectValidator;
import org.apache.hop.pipeline.transforms.rest.fields.HeaderField;
import org.apache.hop.pipeline.transforms.rest.fields.MatrixParameterField;
import org.apache.hop.pipeline.transforms.rest.fields.ParameterField;
import org.apache.hop.pipeline.transforms.rest.fields.ResultField;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class RestMetaTest implements IInitializer<ITransformMeta> {

  LoadSaveTester<RestMeta> loadSaveTester;
  Class<RestMeta> testMetaClass = RestMeta.class;

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeAll
  static void beforeClass() throws HopException {
    PluginRegistry.addPluginType(TwoWayPasswordEncoderPluginType.getInstance());
    PluginRegistry.init();
    String passwordEncoderPluginID =
        Const.NVL(EnvUtil.getSystemProperty(Const.HOP_PASSWORD_ENCODER_PLUGIN), "Hop");
    Encr.init(passwordEncoderPluginID);
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  void testLoadSaveRoundTrip() throws HopException {
    List<String> attributes =
        Arrays.asList(
            "applicationType",
            "url",
            "urlInField",
            "urlField",
            "proxyHost",
            "proxyPort",
            "httpLogin",
            "httpPassword",
            "nonPreemptiveBasicAuth",
            "bodyField",
            "method",
            "dynamicMethod",
            "methodFieldName",
            "trustStoreFile",
            "trustStorePassword",
            "connectionTimeout",
            "readTimeout",
            "ignoreSsl",
            "headerFields",
            "parameterFields",
            "matrixParameterFields",
            "resultField");

    Map<String, String> getterMap = new HashMap<>();
    getterMap.put("applicationType", "getApplicationType");
    getterMap.put("url", "getUrl");
    getterMap.put("urlInField", "isUrlInField");
    getterMap.put("urlField", "getUrlField");
    getterMap.put("proxyHost", "getProxyHost");
    getterMap.put("proxyPort", "getProxyPort");
    getterMap.put("httpLogin", "getHttpLogin");
    getterMap.put("httpPassword", "getHttpPassword");
    getterMap.put("nonPreemptiveBasicAuth", "isNonPreemptiveBasicAuth");
    getterMap.put("bodyField", "getBodyField");
    getterMap.put("method", "getMethod");
    getterMap.put("dynamicMethod", "isDynamicMethod");
    getterMap.put("methodFieldName", "getMethodFieldName");
    getterMap.put("trustStoreFile", "getTrustStoreFile");
    getterMap.put("trustStorePassword", "getTrustStorePassword");
    getterMap.put("connectionTimeout", "getConnectionTimeout");
    getterMap.put("readTimeout", "getReadTimeout");
    getterMap.put("ignoreSsl", "isIgnoreSsl");
    getterMap.put("headerFields", "getHeaderFields");
    getterMap.put("parameterFields", "getParameterFields");
    getterMap.put("matrixParameterFields", "getMatrixParameterFields");
    getterMap.put("resultField", "getResultField");

    Map<String, String> setterMap = new HashMap<>();
    setterMap.put("applicationType", "setApplicationType");
    setterMap.put("url", "setUrl");
    setterMap.put("urlInField", "setUrlInField");
    setterMap.put("urlField", "setUrlField");
    setterMap.put("proxyHost", "setProxyHost");
    setterMap.put("proxyPort", "setProxyPort");
    setterMap.put("httpLogin", "setHttpLogin");
    setterMap.put("httpPassword", "setHttpPassword");
    setterMap.put("nonPreemptiveBasicAuth", "setNonPreemptiveBasicAuth");
    setterMap.put("bodyField", "setBodyField");
    setterMap.put("method", "setMethod");
    setterMap.put("dynamicMethod", "setDynamicMethod");
    setterMap.put("methodFieldName", "setMethodFieldName");
    setterMap.put("trustStoreFile", "setTrustStoreFile");
    setterMap.put("trustStorePassword", "setTrustStorePassword");
    setterMap.put("connectionTimeout", "setConnectionTimeout");
    setterMap.put("readTimeout", "setReadTimeout");
    setterMap.put("ignoreSsl", "setIgnoreSsl");
    setterMap.put("headerFields", "setHeaderFields");
    setterMap.put("parameterFields", "setParameterFields");
    setterMap.put("matrixParameterFields", "setMatrixParameterFields");
    setterMap.put("resultField", "setResultField");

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
        validatorFactory.getName(ResultField.class),
        new ObjectValidator<>(
            validatorFactory,
            ResultField.class,
            Arrays.asList("fieldName", "code", "responseTime", "responseHeader"),
            new HashMap<>() {
              {
                put("fieldname", "getFieldName");
                put("code", "getCode");
                put("responseTime", "getResponseTime");
                put("responseHeader", "getResponseHeader");
              }
            },
            new HashMap<>() {
              {
                put("fieldname", "setFieldName");
                put("code", "setCode");
                put("responseTime", "setResponseTime");
                put("responseHeader", "setResponseHeader");
              }
            }));

    validatorFactory.registerValidator(
        validatorFactory.getName(HeaderField.class),
        new ObjectValidator<>(
            validatorFactory,
            HeaderField.class,
            Arrays.asList("name", "headerField"),
            new HashMap<>() {
              {
                put("name", "getName");
                put("headerField", "getHeaderField");
              }
            },
            new HashMap<>() {
              {
                put("bame", "setName");
                put("headerField", "setHeaderField");
              }
            }));

    validatorFactory.registerValidator(
        validatorFactory.getName(ParameterField.class),
        new ObjectValidator<>(
            validatorFactory,
            ParameterField.class,
            Arrays.asList("name", "headerField"),
            new HashMap<>() {
              {
                put("name", "getName");
                put("headerField", "getHeaderField");
              }
            },
            new HashMap<>() {
              {
                put("bame", "setName");
                put("headerField", "setHeaderField");
              }
            }));

    validatorFactory.registerValidator(
        validatorFactory.getName(MatrixParameterField.class),
        new ObjectValidator<>(
            validatorFactory,
            MatrixParameterField.class,
            Arrays.asList("name", "headerField"),
            new HashMap<>() {
              {
                put("name", "getName");
                put("headerField", "getHeaderField");
              }
            },
            new HashMap<>() {
              {
                put("bame", "setName");
                put("headerField", "setHeaderField");
              }
            }));

    // The header, parameter and matrix parameter fields are lists of these objects
    registerListValidator(validatorFactory, HeaderField.class);
    registerListValidator(validatorFactory, ParameterField.class);
    registerListValidator(validatorFactory, MatrixParameterField.class);
    // Properties the tester picks up from their annotations
    validatorFactory.registerValidator(
        Integer.class.getCanonicalName(), new IntLoadSaveValidator());
    validatorFactory.registerValidator(Long.class.getCanonicalName(), new LongLoadSaveValidator());
    validatorFactory.registerValidator(
        RestStreamingFormat.class.getCanonicalName(),
        new EnumLoadSaveValidator<>(RestStreamingFormat.class));

    loadSaveTester.testSerialization();
  }

  private static <T> void registerListValidator(
      IFieldLoadSaveValidatorFactory validatorFactory, Class<T> fieldClass) {
    validatorFactory.registerValidator(
        validatorFactory.getName(List.class, fieldClass),
        new ListLoadSaveValidator<>(
            new ObjectValidator<>(validatorFactory, fieldClass, List.of("name", "headerField"))));
  }

  @Test
  void testTransformChecks() {
    RestMeta meta = new RestMeta();
    List<ICheckResult> remarks = new ArrayList<>();
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transform = new TransformMeta();
    IRowMeta prev = new RowMeta();
    IRowMeta info = new RowMeta();
    String[] input = new String[0];
    String[] output = new String[0];
    IVariables variables = new Variables();
    IHopMetadataProvider metadataProvider = null;

    // In a default configuration, it's expected that some errors will occur.
    // For this, we'll grab a baseline count of the number of errors
    // as the error count should decrease as we change configuration settings to proper values.
    remarks.clear();
    meta.check(
        remarks, pipelineMeta, transform, prev, input, output, info, variables, metadataProvider);
    final int errorsDefault = getCheckResultErrorCount(remarks);
    assertTrue(errorsDefault > 0);

    // Setting the transform to read the URL from a field should fix one of the check() errors
    meta.setUrlInField(true);
    meta.setUrlField("urlField");
    prev.addValueMeta(new ValueMetaString("urlField"));
    remarks.clear();
    meta.check(
        remarks, pipelineMeta, transform, prev, input, output, info, variables, metadataProvider);
    int errorsCurrent = getCheckResultErrorCount(remarks);
    assertTrue(errorsDefault > errorsCurrent);
  }

  private static int getCheckResultErrorCount(List<ICheckResult> remarks) {
    return (int)
        remarks.stream().filter(p -> p.getType() == ICheckResult.TYPE_RESULT_ERROR).count();
  }

  @Test
  void testEntityEnclosingMethods() {
    assertTrue(RestMeta.isActiveBody(RestMeta.HTTP_METHOD_POST));
    assertTrue(RestMeta.isActiveBody(RestMeta.HTTP_METHOD_PUT));
    assertTrue(RestMeta.isActiveBody(RestMeta.HTTP_METHOD_PATCH));
    assertTrue(RestMeta.isActiveBody(RestMeta.HTTP_METHOD_DELETE));

    assertFalse(RestMeta.isActiveBody(RestMeta.HTTP_METHOD_GET));
    assertFalse(RestMeta.isActiveBody(RestMeta.HTTP_METHOD_HEAD));
    assertFalse(RestMeta.isActiveBody(RestMeta.HTTP_METHOD_OPTIONS));
  }

  @Test
  void testIsActiveBodyWithEmptyMethod() {
    assertFalse(RestMeta.isActiveBody(""));
    assertFalse(RestMeta.isActiveBody(null));
  }

  @Test
  void testIsActiveParametersForAllMethods() {
    assertTrue(RestMeta.isActiveParameters(RestMeta.HTTP_METHOD_GET));
    assertTrue(RestMeta.isActiveParameters(RestMeta.HTTP_METHOD_POST));
    assertTrue(RestMeta.isActiveParameters(RestMeta.HTTP_METHOD_PUT));
    assertTrue(RestMeta.isActiveParameters(RestMeta.HTTP_METHOD_PATCH));
    assertTrue(RestMeta.isActiveParameters(RestMeta.HTTP_METHOD_DELETE));

    assertFalse(RestMeta.isActiveParameters(RestMeta.HTTP_METHOD_HEAD));
    assertFalse(RestMeta.isActiveParameters(RestMeta.HTTP_METHOD_OPTIONS));
  }

  @Test
  void testIsActiveParametersWithEmptyMethod() {
    assertFalse(RestMeta.isActiveParameters(""));
    assertFalse(RestMeta.isActiveParameters(null));
  }

  @Test
  void testCustomMethodsAllowBodyAndParameters() {
    // Issue #4770: a custom verb must not have Body / Parameters greyed out, since we have no way
    // of knowing that it does not take them.
    assertTrue(RestMeta.isActiveBody("LIST"));
    assertTrue(RestMeta.isActiveBody("PURGE"));
    assertTrue(RestMeta.isActiveBody("PROPFIND"));

    assertTrue(RestMeta.isActiveParameters("LIST"));
    assertTrue(RestMeta.isActiveParameters("PURGE"));

    // Variables are not resolved at dialog time, so they must not be treated as body-less either.
    assertTrue(RestMeta.isActiveBody("${HTTP_METHOD}"));
    assertTrue(RestMeta.isActiveParameters("${HTTP_METHOD}"));
  }

  @Test
  void testNormalizeMethod() {
    assertNull(RestMeta.normalizeMethod(null));

    // Well-known verbs get canonicalized...
    assertEquals(RestMeta.HTTP_METHOD_GET, RestMeta.normalizeMethod("  get "));
    assertEquals(RestMeta.HTTP_METHOD_PATCH, RestMeta.normalizeMethod("Patch"));

    // ...but a custom verb keeps its case, because HTTP method tokens are case-sensitive.
    assertEquals("List", RestMeta.normalizeMethod(" List "));
    assertEquals("PURGE", RestMeta.normalizeMethod("PURGE"));
  }

  @Test
  void testIsValidMethodToken() {
    assertTrue(RestMeta.isValidMethodToken("LIST"));
    assertTrue(RestMeta.isValidMethodToken("M-SEARCH"));
    assertTrue(RestMeta.isValidMethodToken("X_custom.verb!"));

    assertFalse(RestMeta.isValidMethodToken(null));
    assertFalse(RestMeta.isValidMethodToken(""));
    // These would be spliced into the request line if we let them through.
    assertFalse(RestMeta.isValidMethodToken("GET /admin HTTP/1.1"));
    assertFalse(RestMeta.isValidMethodToken("GET\r\nX-Injected: 1"));
    assertFalse(RestMeta.isValidMethodToken("GET("));
  }

  @Test
  void testClone() {
    RestMeta meta = new RestMeta();
    meta.setUrl("http://example.com");
    meta.setMethod(RestMeta.HTTP_METHOD_POST);
    meta.setApplicationType(RestMeta.APPLICATION_TYPE_JSON);
    meta.setConnectionTimeout("5000");
    meta.setReadTimeout("10000");

    RestMeta cloned = (RestMeta) meta.clone();
    assertNotNull(cloned);
    assertEquals(meta.getUrl(), cloned.getUrl());
    assertEquals(meta.getMethod(), cloned.getMethod());
    assertEquals(meta.getApplicationType(), cloned.getApplicationType());
    assertEquals(meta.getConnectionTimeout(), cloned.getConnectionTimeout());
    assertEquals(meta.getReadTimeout(), cloned.getReadTimeout());
  }

  @Test
  void testSetDefault() {
    RestMeta meta = new RestMeta();
    meta.setDefault();

    assertNotNull(meta.getHeaderFields());
    assertNotNull(meta.getParameterFields());
    assertNotNull(meta.getMatrixParameterFields());
    assertNotNull(meta.getResultField());
    assertEquals(RestMeta.HTTP_METHOD_GET, meta.getMethod());
    assertFalse(meta.isDynamicMethod());
    assertNull(meta.getMethodFieldName());
    // Issue #4196: preemptive is what this transform has always done, so it is the default.
    assertTrue(meta.isPreemptive());
    assertFalse(meta.isNonPreemptiveBasicAuth());
    assertNull(meta.getTrustStoreFile());
    assertNull(meta.getTrustStorePassword());
    assertEquals(RestMeta.APPLICATION_TYPE_TEXT_PLAIN, meta.getApplicationType());
    assertEquals(String.valueOf(RestMeta.DEFAULT_READ_TIMEOUT), meta.getReadTimeout());
    assertEquals(String.valueOf(RestMeta.DEFAULT_CONNECTION_TIMEOUT), meta.getConnectionTimeout());
  }

  @Test
  void testSupportsErrorHandling() {
    RestMeta meta = new RestMeta();
    assertTrue(meta.supportsErrorHandling());
  }

  @Test
  void testGetFields() {
    RestMeta meta = new RestMeta();
    meta.getResultField().setFieldName("result");
    meta.getResultField().setCode("statusCode");
    meta.getResultField().setResponseTime("responseTime");
    meta.getResultField().setResponseHeader("headers");

    IRowMeta inputRowMeta = new RowMeta();
    IVariables variables = new Variables();

    meta.getFields(inputRowMeta, "testTransform", null, null, variables, null);

    assertEquals(4, inputRowMeta.size());
    assertNotNull(inputRowMeta.searchValueMeta("result"));
    assertNotNull(inputRowMeta.searchValueMeta("statusCode"));
    assertNotNull(inputRowMeta.searchValueMeta("responseTime"));
    assertNotNull(inputRowMeta.searchValueMeta("headers"));
  }

  @Test
  void testGetFieldsWithEmptyResultField() {
    RestMeta meta = new RestMeta();
    // Don't set any result field names

    IRowMeta inputRowMeta = new RowMeta();
    IVariables variables = new Variables();

    meta.getFields(inputRowMeta, "testTransform", null, null, variables, null);

    assertEquals(0, inputRowMeta.size());
  }

  @Test
  void testApplicationTypes() {
    String[] types = RestMeta.APPLICATION_TYPES;
    assertEquals(9, types.length);
    assertEquals(RestMeta.APPLICATION_TYPE_TEXT_PLAIN, types[0]);
    assertEquals(RestMeta.APPLICATION_TYPE_XML, types[1]);
    assertEquals(RestMeta.APPLICATION_TYPE_JSON, types[2]);
    assertEquals(RestMeta.APPLICATION_TYPE_OCTET_STREAM, types[3]);
    assertEquals(RestMeta.APPLICATION_TYPE_XHTML, types[4]);
    assertEquals(RestMeta.APPLICATION_TYPE_FORM_URLENCODED, types[5]);
    assertEquals(RestMeta.APPLICATION_TYPE_ATOM_XML, types[6]);
    assertEquals(RestMeta.APPLICATION_TYPE_SVG_XML, types[7]);
    assertEquals(RestMeta.APPLICATION_TYPE_TEXT_XML, types[8]);
  }

  @Test
  void testHttpMethods() {
    String[] methods = RestMeta.HTTP_METHODS;
    assertEquals(7, methods.length);
    assertEquals(RestMeta.HTTP_METHOD_GET, methods[0]);
    assertEquals(RestMeta.HTTP_METHOD_POST, methods[1]);
    assertEquals(RestMeta.HTTP_METHOD_PUT, methods[2]);
    assertEquals(RestMeta.HTTP_METHOD_DELETE, methods[3]);
    assertEquals(RestMeta.HTTP_METHOD_HEAD, methods[4]);
    assertEquals(RestMeta.HTTP_METHOD_OPTIONS, methods[5]);
    assertEquals(RestMeta.HTTP_METHOD_PATCH, methods[6]);
  }

  @Test
  void testDefaultTimeouts() {
    assertEquals(10000, RestMeta.DEFAULT_CONNECTION_TIMEOUT);
    assertEquals(10000, RestMeta.DEFAULT_READ_TIMEOUT);
  }

  @Test
  void testCheckWithStaticUrl() {
    RestMeta meta = new RestMeta();
    meta.setUrlInField(false);
    meta.setUrl("http://example.com");
    meta.setMethod(RestMeta.HTTP_METHOD_GET);

    List<ICheckResult> remarks = new ArrayList<>();
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transform = new TransformMeta();
    IRowMeta prev = new RowMeta();
    IRowMeta info = new RowMeta();
    String[] input = {"previous"};
    String[] output = new String[0];
    IVariables variables = new Variables();

    meta.check(remarks, pipelineMeta, transform, prev, input, output, info, variables, null);

    // Should have fewer errors now
    long errorCount =
        remarks.stream().filter(r -> r.getType() == ICheckResult.TYPE_RESULT_ERROR).count();
    // Expect 0 errors with valid configuration
    assertEquals(0, errorCount);
  }

  @Test
  void testCheckWithDynamicMethod() {
    RestMeta meta = new RestMeta();
    meta.setUrlInField(false);
    meta.setUrl("http://example.com");
    meta.setDynamicMethod(true);
    meta.setMethodFieldName("methodField");

    List<ICheckResult> remarks = new ArrayList<>();
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transform = new TransformMeta();
    IRowMeta prev = new RowMeta();
    prev.addValueMeta(new ValueMetaString("methodField"));
    IRowMeta info = new RowMeta();
    String[] input = {"previous"};
    String[] output = new String[0];
    IVariables variables = new Variables();

    meta.check(remarks, pipelineMeta, transform, prev, input, output, info, variables, null);

    long errorCount =
        remarks.stream().filter(r -> r.getType() == ICheckResult.TYPE_RESULT_ERROR).count();
    assertEquals(0, errorCount);
    String okMessage = BaseMessages.getString(RestMeta.class, "RestMeta.CheckResult.MethodFieldOk");
    assertTrue(
        remarks.stream()
            .anyMatch(
                r -> r.getType() == ICheckResult.TYPE_RESULT_OK && okMessage.equals(r.getText())));
  }

  @Override
  public void modify(ITransformMeta someMeta) {
    if (someMeta instanceof RestMeta) {
      ((RestMeta) someMeta).getHeaderFields().clear();
      ((RestMeta) someMeta).getParameterFields().clear();
      ((RestMeta) someMeta).getMatrixParameterFields().clear();

      ((RestMeta) someMeta)
          .getHeaderFields()
          .addAll(
              Arrays.asList(
                  new HeaderField("field1", "name1"),
                  new HeaderField("field2", "name2"),
                  new HeaderField("field3", "name3"),
                  new HeaderField("field4", "name4"),
                  new HeaderField("field1", "name5")));

      ((RestMeta) someMeta)
          .getMatrixParameterFields()
          .addAll(
              Arrays.asList(
                  new MatrixParameterField("field1", "name1"),
                  new MatrixParameterField("field2", "name2"),
                  new MatrixParameterField("field3", "name3"),
                  new MatrixParameterField("field4", "name4"),
                  new MatrixParameterField("field5", "name5")));

      ((RestMeta) someMeta)
          .getParameterFields()
          .addAll(
              Arrays.asList(
                  new ParameterField("field1", "name1"),
                  new ParameterField("field2", "name2"),
                  new ParameterField("field3", "name3"),
                  new ParameterField("field4", "name4"),
                  new ParameterField("field5", "name5")));
      ((RestMeta) someMeta).getResultField().setFieldName("fieldname");
      ((RestMeta) someMeta).getResultField().setResponseHeader("headerfield");
    }
  }
}
