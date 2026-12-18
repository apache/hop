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

package org.apache.hop.metadata.validation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.ICheckResultSource;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker.StringProperty;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;

/**
 * Warns when a transform or action names a metadata object, such as a run configuration or a
 * partition schema, that is not in the project metadata.
 *
 * <p>A property refers to a metadata type when its {@code hopMetadataPropertyType} is the one the
 * type declares on its {@link HopMetadata} annotation. More than one type can declare the same
 * property type: graph connections, for example, can be stored as a graph database connection or as
 * a Neo4j connection. A name is then reported only when none of those types has it. Database
 * connections are left to {@link ReferencedDatabaseConnectionChecker}, which also knows when a
 * connection is optional.
 *
 * <p>This is an existence check only. An empty value is not reported: most of these properties fall
 * back to a default when they are left empty. A name that still contains a variable token after
 * resolving the current {@link IVariables} is skipped, because it cannot be decided at design time.
 */
public final class ReferencedMetadataChecker {

  public static final String ERROR_DOES_NOT_EXIST = "METADATA_DOES_NOT_EXIST";

  /** The metadata could not be read, so the reference could not be checked. */
  public static final String INFO_NOT_VERIFIED = "METADATA_NOT_VERIFIED";

  private static final Class<?> PKG = ReferencedMetadataChecker.class;

  /** A metadata type that properties can refer to. */
  private record ReferencedType(Class<IHopMetadata> metadataClass, String description) {}

  /**
   * The metadata types that properties can refer to, grouped by the property type they declare.
   * Build it once with {@link #referencedTypes(IHopMetadataProvider)} to check many transforms or
   * actions against the same metadata.
   */
  public static final class ReferencedTypes {
    private final Map<HopMetadataPropertyType, List<ReferencedType>> byPropertyType;

    private ReferencedTypes(Map<HopMetadataPropertyType, List<ReferencedType>> byPropertyType) {
      this.byPropertyType = byPropertyType;
    }
  }

  private ReferencedMetadataChecker() {}

  public static List<ICheckResult> checkPipeline(
      PipelineMeta pipelineMeta, IVariables variables, IHopMetadataProvider metadataProvider) {
    List<ICheckResult> remarks = new ArrayList<>();
    if (pipelineMeta == null) {
      return remarks;
    }
    ReferencedTypes types = referencedTypes(metadataProvider);
    for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
      remarks.addAll(checkTransform(transformMeta, variables, metadataProvider, types));
    }
    return remarks;
  }

  public static List<ICheckResult> checkWorkflow(
      WorkflowMeta workflowMeta, IVariables variables, IHopMetadataProvider metadataProvider) {
    List<ICheckResult> remarks = new ArrayList<>();
    if (workflowMeta == null) {
      return remarks;
    }
    ReferencedTypes types = referencedTypes(metadataProvider);
    for (ActionMeta actionMeta : workflowMeta.getActions()) {
      remarks.addAll(checkAction(actionMeta, variables, metadataProvider, types));
    }
    return remarks;
  }

  public static List<ICheckResult> checkTransform(
      TransformMeta transformMeta, IVariables variables, IHopMetadataProvider metadataProvider) {
    return checkTransform(
        transformMeta, variables, metadataProvider, referencedTypes(metadataProvider));
  }

  /**
   * Check one transform against metadata types that were looked up before.
   *
   * @param types from {@link #referencedTypes(IHopMetadataProvider)} for the same provider
   */
  public static List<ICheckResult> checkTransform(
      TransformMeta transformMeta,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      ReferencedTypes types) {
    if (transformMeta == null || transformMeta.getTransform() == null) {
      return List.of();
    }
    return checkObject(
        transformMeta.getTransform(),
        BaseMessages.getString(PKG, "ReferencedDatabaseConnectionChecker.Kind.Transform"),
        transformMeta.getName(),
        transformMeta,
        variables,
        metadataProvider,
        types);
  }

  public static List<ICheckResult> checkAction(
      ActionMeta actionMeta, IVariables variables, IHopMetadataProvider metadataProvider) {
    return checkAction(actionMeta, variables, metadataProvider, referencedTypes(metadataProvider));
  }

  /**
   * Check one action against metadata types that were looked up before.
   *
   * @param types from {@link #referencedTypes(IHopMetadataProvider)} for the same provider
   */
  public static List<ICheckResult> checkAction(
      ActionMeta actionMeta,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      ReferencedTypes types) {
    if (actionMeta == null || actionMeta.getAction() == null) {
      return List.of();
    }
    return checkObject(
        actionMeta.getAction(),
        BaseMessages.getString(PKG, "ReferencedDatabaseConnectionChecker.Kind.Action"),
        actionMeta.getName(),
        actionMeta.getAction(),
        variables,
        metadataProvider,
        types);
  }

  /**
   * Check one metadata object for properties that name a metadata object.
   *
   * @param metadataObject the transform or action metadata, or a nested POJO used in tests
   * @param ownerKind "Transform" or "Action" (already translated)
   * @param ownerName the transform or action name
   * @param source the check-result source, may be null
   */
  public static List<ICheckResult> checkObject(
      Object metadataObject,
      String ownerKind,
      String ownerName,
      ICheckResultSource source,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    return checkObject(
        metadataObject,
        ownerKind,
        ownerName,
        source,
        variables,
        metadataProvider,
        referencedTypes(metadataProvider));
  }

  private static List<ICheckResult> checkObject(
      Object metadataObject,
      String ownerKind,
      String ownerName,
      ICheckResultSource source,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      ReferencedTypes types) {
    List<ICheckResult> remarks = new ArrayList<>();
    if (metadataObject == null || metadataProvider == null || types == null) {
      return remarks;
    }
    for (Map.Entry<HopMetadataPropertyType, List<ReferencedType>> entry :
        types.byPropertyType.entrySet()) {
      for (StringProperty property :
          HopMetadataPropertyWalker.collectStrings(metadataObject, entry.getKey())) {
        ICheckResult remark =
            checkName(
                property.value(),
                entry.getValue(),
                ownerKind,
                ownerName,
                source,
                variables,
                metadataProvider);
        if (remark != null) {
          remarks.add(remark);
        }
      }
    }
    return remarks;
  }

  /**
   * The metadata types that properties can refer to, by the property type they declare. Database
   * connections are left out: {@link ReferencedDatabaseConnectionChecker} checks those.
   *
   * @param metadataProvider the metadata to look the types up in, may be null
   * @return the types, empty when there is no metadata
   */
  public static ReferencedTypes referencedTypes(IHopMetadataProvider metadataProvider) {
    Map<HopMetadataPropertyType, List<ReferencedType>> types =
        new EnumMap<>(HopMetadataPropertyType.class);
    if (metadataProvider == null) {
      return new ReferencedTypes(types);
    }
    List<Class<IHopMetadata>> metadataClasses;
    try {
      metadataClasses = metadataProvider.getMetadataClasses();
    } catch (RuntimeException e) {
      return new ReferencedTypes(types);
    }
    for (Class<IHopMetadata> metadataClass : metadataClasses) {
      HopMetadata annotation = metadataClass.getAnnotation(HopMetadata.class);
      if (annotation == null) {
        continue;
      }
      HopMetadataPropertyType type = annotation.hopMetadataPropertyType();
      if (type == null
          || type == HopMetadataPropertyType.NONE
          || type == HopMetadataPropertyType.RDBMS_CONNECTION) {
        continue;
      }
      types
          .computeIfAbsent(type, k -> new ArrayList<>())
          .add(
              new ReferencedType(
                  metadataClass, TranslateUtil.translate(annotation.name(), metadataClass)));
    }
    types.replaceAll((type, list) -> Collections.unmodifiableList(list));
    return new ReferencedTypes(types);
  }

  /**
   * Look a name up in every metadata type that the property can refer to. It is missing only when
   * none of them has it, and it could not be checked when one could not be read and none had it.
   */
  private static ICheckResult checkName(
      String rawName,
      List<ReferencedType> types,
      String ownerKind,
      String ownerName,
      ICheckResultSource source,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    if (Utils.isEmpty(rawName)) {
      return null;
    }
    String resolved = variables != null ? variables.resolve(rawName) : rawName;
    if (Utils.isEmpty(resolved) || StringUtil.containsVariableToken(resolved)) {
      return null;
    }

    List<String> descriptions = new ArrayList<>();
    Exception readError = null;
    for (ReferencedType type : types) {
      descriptions.add(type.description());
      try {
        IHopMetadataSerializer<IHopMetadata> serializer =
            metadataProvider.getSerializer(type.metadataClass());
        if (serializer == null || serializer.exists(resolved)) {
          return null;
        }
      } catch (Exception e) {
        // As for database connections: failing to read the metadata says nothing about whether the
        // object is in it. Another type can still have it, so keep looking.
        if (HopLogStore.isInitialized()) {
          LogChannel.GENERAL.logDebug(
              "Unable to look up "
                  + type.description()
                  + " '"
                  + resolved
                  + "' referenced by "
                  + ownerKind
                  + " '"
                  + ownerName
                  + "' : "
                  + e.getMessage());
        }
        if (readError == null) {
          readError = e;
        }
      }
    }
    String description =
        String.join(
            BaseMessages.getString(PKG, "ReferencedMetadataChecker.TypeSeparator"), descriptions);

    if (readError != null) {
      // Say that it could not be checked rather than that it is missing.
      return new CheckResult(
          ICheckResult.TYPE_RESULT_COMMENT,
          INFO_NOT_VERIFIED,
          BaseMessages.getString(
              PKG,
              "ReferencedMetadataChecker.NotVerified",
              description,
              resolved,
              ownerKind,
              ownerName,
              ReferencedDatabaseConnectionChecker.reason(readError)),
          source);
    }

    return new CheckResult(
        ICheckResult.TYPE_RESULT_WARNING,
        ERROR_DOES_NOT_EXIST,
        BaseMessages.getString(
            PKG,
            "ReferencedMetadataChecker.DoesNotExist",
            description,
            resolved,
            ownerKind,
            ownerName),
        source);
  }
}
