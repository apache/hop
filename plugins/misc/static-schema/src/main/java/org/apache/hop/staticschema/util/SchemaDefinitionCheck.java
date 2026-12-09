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

package org.apache.hop.staticschema.util;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.ICheckResultSource;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * Compares the fields a schema definition declares with the fields a transform finds at design
 * time: the columns of its table, or the columns its query returns. A transform's check uses it to
 * report a changed table before a pipeline runs.
 */
public final class SchemaDefinitionCheck {

  private static final Class<?> PKG = SchemaDefinitionCheck.class;

  private static final String INDENT = "  ";

  /**
   * What differs between the declared and the actual fields. Field names are compared without
   * regard to case, as in a row.
   *
   * @param missing declared fields that are not there
   * @param changedType declared fields that are there with another type, as "name: declared type
   *     declared, actual type found"
   * @param extra fields that are there but not declared
   */
  public record Difference(List<String> missing, List<String> changedType, List<String> extra) {

    /** True when every declared field is there with its type. Extra fields don't count. */
    public boolean isCompatible() {
      return missing.isEmpty() && changedType.isEmpty();
    }
  }

  private SchemaDefinitionCheck() {}

  /**
   * Compares declared fields with actual fields by name and type.
   *
   * @param declared the fields of the schema definition
   * @param actual the fields found in the database
   */
  public static Difference compare(IRowMeta declared, IRowMeta actual) {
    List<String> missing = new ArrayList<>();
    List<String> changedType = new ArrayList<>();
    List<String> extra = new ArrayList<>();
    for (IValueMeta field : declared.getValueMetaList()) {
      int index = actual.indexOfValue(field.getName());
      if (index < 0) {
        missing.add(field.getName());
        continue;
      }
      IValueMeta found = actual.getValueMeta(index);
      if (found.getType() != field.getType()) {
        changedType.add(
            BaseMessages.getString(
                PKG,
                "SchemaDefinitionCheck.ChangedType",
                field.getName(),
                field.getTypeDesc(),
                found.getTypeDesc()));
      }
    }
    for (IValueMeta found : actual.getValueMetaList()) {
      if (declared.indexOfValue(found.getName()) < 0) {
        extra.add(found.getName());
      }
    }
    return new Difference(missing, changedType, extra);
  }

  /**
   * Compares declared fields with actual fields and adds the outcome to the remarks of a check: an
   * error for missing fields and for a changed type, a warning for fields that are not declared, or
   * one OK remark when they match.
   *
   * @param definitionName the name of the schema definition, for the remarks
   * @param actualDescription what the actual fields are, for the remarks: a table or "the query"
   */
  public static void addRemarks(
      List<ICheckResult> remarks,
      ICheckResultSource source,
      String definitionName,
      String actualDescription,
      IRowMeta declared,
      IRowMeta actual) {
    Difference difference = compare(declared, actual);
    if (!difference.missing().isEmpty()) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(
                  PKG,
                  "SchemaDefinitionCheck.Missing",
                  definitionName,
                  actualDescription,
                  list(difference.missing())),
              source));
    }
    if (!difference.changedType().isEmpty()) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(
                  PKG,
                  "SchemaDefinitionCheck.ChangedTypes",
                  definitionName,
                  actualDescription,
                  list(difference.changedType())),
              source));
    }
    if (!difference.extra().isEmpty()) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_WARNING,
              BaseMessages.getString(
                  PKG,
                  "SchemaDefinitionCheck.Extra",
                  definitionName,
                  actualDescription,
                  list(difference.extra())),
              source));
    }
    if (difference.isCompatible() && difference.extra().isEmpty()) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "SchemaDefinitionCheck.Matches", definitionName, actualDescription),
              source));
    }
  }

  /**
   * Loads the fields a schema definition declares and compares them with actual fields, as {@link
   * #addRemarks(List, ICheckResultSource, String, String, IRowMeta, IRowMeta)} does. A schema
   * definition that can't be loaded or declares no fields is an error.
   *
   * @param definitionName the name of the schema definition, with variables resolved
   * @param actualDescription what the actual fields are, for the remarks: a table or "the query"
   */
  public static void addRemarks(
      List<ICheckResult> remarks,
      ICheckResultSource source,
      IHopMetadataProvider metadataProvider,
      String definitionName,
      String actualDescription,
      IRowMeta actual) {
    IRowMeta declared;
    try {
      declared = SchemaDefinitionUtil.declaredFields(metadataProvider, definitionName);
    } catch (HopException e) {
      remarks.add(new CheckResult(ICheckResult.TYPE_RESULT_ERROR, e.getMessage(), source));
      return;
    }
    addRemarks(remarks, source, definitionName, actualDescription, declared, actual);
  }

  private static String list(List<String> items) {
    StringBuilder text = new StringBuilder();
    for (String item : items) {
      text.append(System.lineSeparator()).append(INDENT).append(item);
    }
    return text.toString();
  }
}
