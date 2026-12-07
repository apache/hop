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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.datacatalog.IDeprecationCapability.Deprecation;
import org.apache.hop.datacatalog.ISchemaCapability.CatalogField;
import org.apache.hop.datacatalog.PipelineDatasets.DeclaredDataset;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Compares the datasets the transforms of a pipeline declare with the default data catalog ({@value
 * DataCatalog#VARIABLE_DEFAULT_DATA_CATALOG}) when a pipeline is checked: a declared field the
 * catalog doesn't have or has with another kind of type is an error, a field of the catalog the
 * transform doesn't declare and a deprecated dataset are warnings. A transform that declares no
 * fields for a dataset, such as a Table input that runs its query, is only checked for deprecation.
 *
 * <p>The catalog is asked about each dataset once (the dataset, its deprecation and its fields),
 * and only when a transform declares one. A catalog that can't be reached, doesn't answer in time
 * or refuses the token is reported once, and the other datasets are not asked. Close it after the
 * check. Experimental.
 */
public final class CatalogTransformCheck implements AutoCloseable {
  private static final Class<?> PKG = CatalogTransformCheck.class;

  private final String catalogName;
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;

  private boolean connected;
  private IDataCatalog catalog;

  /** Set once the catalog can't be reached or refuses the token: the rest isn't asked. */
  private boolean stopped;

  private final Map<DatasetRef, CatalogAnswer<CatalogEntityId>> resolved = new HashMap<>();
  private final Map<CatalogEntityId, CatalogAnswer<Deprecation>> deprecations = new HashMap<>();
  private final Map<CatalogEntityId, CatalogAnswer<List<CatalogField>>> schemas = new HashMap<>();

  private CatalogTransformCheck(
      String catalogName, IVariables variables, IHopMetadataProvider metadataProvider) {
    this.catalogName = catalogName;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
  }

  /**
   * A check against the default data catalog, or null when none is set: the checks of transforms
   * are then what they were.
   */
  public static CatalogTransformCheck forDefaultCatalog(
      IVariables variables, IHopMetadataProvider metadataProvider) {
    if (variables == null || metadataProvider == null) {
      return null;
    }
    String name = DataCatalog.nameOrDefault(variables, null);
    return name == null ? null : new CatalogTransformCheck(name, variables, metadataProvider);
  }

  /** Adds the remarks for the datasets one transform declares. */
  public void check(
      List<ICheckResult> remarks, PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    if (stopped) {
      return;
    }
    List<DeclaredDataset> declared =
        PipelineDatasets.declaredBy(pipelineMeta, transformMeta, variables);
    if (declared.isEmpty() || !connect(remarks, transformMeta)) {
      return;
    }
    try {
      for (DeclaredDataset dataset : declared) {
        if (stopped) {
          return;
        }
        check(remarks, transformMeta, dataset);
      }
    } catch (RuntimeException e) {
      // A catalog plugin that throws instead of answering doesn't take the rest of the check down
      stop(remarks, transformMeta, describe(e));
    }
  }

  /**
   * Whether an answer means the catalog can't be used right now. The other datasets are then not
   * asked, so a catalog that is down doesn't make every check wait for its timeouts.
   */
  private boolean stopsTheCheck(
      List<ICheckResult> remarks, TransformMeta transformMeta, CatalogAnswer<?> answer) {
    if (answer instanceof CatalogAnswer.Unknown<?> unknown
        && (unknown.reason() == CatalogAnswer.Reason.UNREACHABLE
            || unknown.reason() == CatalogAnswer.Reason.TIMEOUT
            || unknown.reason() == CatalogAnswer.Reason.UNAUTHORIZED)) {
      stop(remarks, transformMeta, reason(answer));
      return true;
    }
    return false;
  }

  private void stop(List<ICheckResult> remarks, TransformMeta transformMeta, String why) {
    stopped = true;
    remark(remarks, transformMeta, ICheckResult.TYPE_RESULT_WARNING, "NotCompared", why);
  }

  private static String describe(Exception e) {
    return StringUtils.defaultIfBlank(e.getMessage(), e.getClass().getSimpleName()).trim();
  }

  private void check(
      List<ICheckResult> remarks, TransformMeta transformMeta, DeclaredDataset declared) {
    String dataset = declared.dataset().describe();
    CatalogAnswer<CatalogEntityId> id =
        resolved.computeIfAbsent(declared.dataset(), ref -> catalog.resolve(ref));
    if (stopsTheCheck(remarks, transformMeta, id)) {
      return;
    }
    if (id instanceof CatalogAnswer.NotFound<CatalogEntityId>) {
      remark(remarks, transformMeta, ICheckResult.TYPE_RESULT_COMMENT, "NotFound", dataset);
      return;
    }
    if (!(id instanceof CatalogAnswer.Known<CatalogEntityId> known)) {
      remark(
          remarks,
          transformMeta,
          ICheckResult.TYPE_RESULT_COMMENT,
          "NotAnswered",
          dataset,
          reason(id));
      return;
    }

    CatalogAnswer<Deprecation> deprecation =
        deprecations.computeIfAbsent(
            known.value(),
            entity ->
                catalog
                    .capability(IDeprecationCapability.class)
                    .map(c -> c.deprecation(entity))
                    .orElseGet(CatalogAnswer::notFound));
    if (stopsTheCheck(remarks, transformMeta, deprecation)) {
      return;
    }
    if (deprecation instanceof CatalogAnswer.Known<Deprecation> knownDeprecation
        && knownDeprecation.value().deprecated()) {
      String note = knownDeprecation.value().note();
      if (StringUtils.isBlank(note)) {
        remark(remarks, transformMeta, ICheckResult.TYPE_RESULT_WARNING, "Deprecated", dataset);
      } else {
        remark(
            remarks,
            transformMeta,
            ICheckResult.TYPE_RESULT_WARNING,
            "DeprecatedNote",
            dataset,
            note.trim());
      }
    }

    if (declared.fields() == null) {
      return;
    }
    CatalogAnswer<List<CatalogField>> schema =
        schemas.computeIfAbsent(
            known.value(),
            entity ->
                catalog
                    .capability(ISchemaCapability.class)
                    .map(c -> c.schema(entity))
                    .orElseGet(
                        () ->
                            CatalogAnswer.unknown(
                                CatalogAnswer.Reason.NOT_SUPPORTED, catalog.getPluginName())));
    if (stopsTheCheck(remarks, transformMeta, schema)) {
      return;
    }
    if (!(schema instanceof CatalogAnswer.Known<List<CatalogField>> fields)
        || fields.value() == null
        || fields.value().isEmpty()) {
      if (schema instanceof CatalogAnswer.Unknown<?>) {
        remark(
            remarks,
            transformMeta,
            ICheckResult.TYPE_RESULT_COMMENT,
            "FieldsNotAnswered",
            dataset,
            reason(schema));
      } else {
        remark(remarks, transformMeta, ICheckResult.TYPE_RESULT_COMMENT, "NoFields", dataset);
      }
      return;
    }
    CatalogFieldComparison.Difference difference =
        CatalogFieldComparison.compare(declared, fields.value());
    if (!difference.missing().isEmpty()) {
      remark(
          remarks,
          transformMeta,
          ICheckResult.TYPE_RESULT_ERROR,
          "Missing",
          dataset,
          String.join(", ", difference.missing()));
    }
    if (!difference.changedType().isEmpty()) {
      remark(
          remarks,
          transformMeta,
          ICheckResult.TYPE_RESULT_ERROR,
          "ChangedType",
          dataset,
          String.join(", ", difference.changedType()));
    }
    if (!difference.extra().isEmpty()) {
      remark(
          remarks,
          transformMeta,
          ICheckResult.TYPE_RESULT_WARNING,
          "Extra",
          dataset,
          String.join(", ", difference.extra()));
    }
    if (difference.isEmpty()) {
      remark(remarks, transformMeta, ICheckResult.TYPE_RESULT_OK, "Matches", dataset);
    }
  }

  /**
   * Connects to the catalog the first time a transform declares a dataset. A catalog that can't be
   * used is reported once, on that transform, and the other transforms are not compared.
   */
  private boolean connect(List<ICheckResult> remarks, TransformMeta transformMeta) {
    if (connected) {
      return catalog != null;
    }
    connected = true;
    try {
      DataCatalog dataCatalog = metadataProvider.getSerializer(DataCatalog.class).load(catalogName);
      if (dataCatalog == null) {
        remark(
            remarks,
            transformMeta,
            ICheckResult.TYPE_RESULT_WARNING,
            "NotCompared",
            BaseMessages.getString(PKG, "CatalogTransformCheck.MissingCatalog"));
        return false;
      }
      catalog = dataCatalog.connect(variables, metadataProvider);
      return true;
    } catch (Exception e) {
      remark(remarks, transformMeta, ICheckResult.TYPE_RESULT_WARNING, "NotCompared", describe(e));
      return false;
    }
  }

  private void remark(
      List<ICheckResult> remarks,
      TransformMeta transformMeta,
      int type,
      String key,
      String... parameters) {
    String[] withCatalog = new String[parameters.length + 1];
    withCatalog[0] = catalogName;
    System.arraycopy(parameters, 0, withCatalog, 1, parameters.length);
    remarks.add(
        new CheckResult(
            type,
            BaseMessages.getString(PKG, "CatalogTransformCheck." + key, withCatalog),
            transformMeta));
  }

  private static String reason(CatalogAnswer<?> answer) {
    if (answer instanceof CatalogAnswer.Unknown<?> unknown) {
      return unknown.reason()
          + (StringUtils.isBlank(unknown.detail()) ? "" : ": " + unknown.detail().trim());
    }
    return String.valueOf(answer);
  }

  @Override
  public void close() {
    if (catalog != null) {
      catalog.close();
      catalog = null;
    }
  }
}
