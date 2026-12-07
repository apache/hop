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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.datacatalog.ISchemaCapability.CatalogField;
import org.apache.hop.datacatalog.PipelineDatasets.DeclaredDataset;

/**
 * Compares the fields a transform declares for a dataset with the fields a data catalog has for it.
 * Names are compared without regard to case. Types are compared by kind (text, number, date,
 * boolean, binary), and only where both sides tell the type: reading a field as a String works
 * whatever the catalog says. Experimental.
 */
public final class CatalogFieldComparison {

  /**
   * What differs.
   *
   * @param missing the declared fields the catalog doesn't have
   * @param changedType the declared fields the catalog has with a type of another kind, each as
   *     {@code NAME (Hop type here, catalog type in the catalog)}
   * @param extra the fields the catalog has that are not declared; only for a dataset whose whole
   *     layout is declared
   */
  public record Difference(List<String> missing, List<String> changedType, List<String> extra) {

    /** Whether the transform can work with the dataset as the catalog describes it. */
    public boolean isCompatible() {
      return missing.isEmpty() && changedType.isEmpty();
    }

    public boolean isEmpty() {
      return isCompatible() && extra.isEmpty();
    }
  }

  private enum Kind {
    TEXT,
    NUMBER,
    DATE,
    BOOLEAN,
    BINARY
  }

  private CatalogFieldComparison() {}

  /**
   * Compares the fields a transform declares for a dataset with the catalog's fields for it.
   *
   * @param declared the dataset with its declared fields; without fields nothing differs
   * @param catalogFields the fields the catalog has for the dataset
   */
  public static Difference compare(DeclaredDataset declared, List<CatalogField> catalogFields) {
    List<String> missing = new ArrayList<>();
    List<String> changedType = new ArrayList<>();
    List<String> extra = new ArrayList<>();
    if (declared.fields() == null) {
      return new Difference(missing, changedType, extra);
    }
    Map<String, CatalogField> byName = new LinkedHashMap<>();
    for (CatalogField field : topLevel(catalogFields)) {
      byName.putIfAbsent(key(field.name()), field);
    }
    Map<String, IValueMeta> declaredByName = new LinkedHashMap<>();
    for (IValueMeta valueMeta : declared.fields().getValueMetaList()) {
      declaredByName.putIfAbsent(key(valueMeta.getName()), valueMeta);
      CatalogField catalogField = byName.get(key(valueMeta.getName()));
      if (catalogField == null) {
        missing.add(valueMeta.getName());
      } else if (declared.wholeLayout() && !sameKind(valueMeta, catalogField, declared.read())) {
        changedType.add(
            valueMeta.getName()
                + " ("
                + valueMeta.getTypeDesc()
                + ", "
                + StringUtils.defaultIfBlank(catalogField.nativeType(), catalogField.type())
                + ")");
      }
    }
    if (declared.wholeLayout()) {
      for (Map.Entry<String, CatalogField> entry : byName.entrySet()) {
        if (!declaredByName.containsKey(entry.getKey())) {
          extra.add(entry.getValue().name());
        }
      }
    }
    return new Difference(missing, changedType, extra);
  }

  /**
   * Whether a declared field and a catalog field hold the same kind of value. A type one side
   * doesn't tell is not compared.
   *
   * @param read whether the transform reads the field: a String reads any kind of value
   */
  private static boolean sameKind(IValueMeta declared, CatalogField catalogField, boolean read) {
    Kind declaredKind = kind(declared.getType());
    if (declaredKind == null || !CatalogFieldTypes.isKnownType(catalogField)) {
      return true;
    }
    if (read && declaredKind == Kind.TEXT) {
      return true;
    }
    Kind catalogKind = kind(CatalogFieldTypes.toValueMeta(catalogField).getType());
    return catalogKind == null || catalogKind == declaredKind;
  }

  private static Kind kind(int type) {
    return switch (type) {
      case IValueMeta.TYPE_STRING -> Kind.TEXT;
      case IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_NUMBER, IValueMeta.TYPE_BIGNUMBER ->
          Kind.NUMBER;
      case IValueMeta.TYPE_DATE, IValueMeta.TYPE_TIMESTAMP -> Kind.DATE;
      case IValueMeta.TYPE_BOOLEAN -> Kind.BOOLEAN;
      case IValueMeta.TYPE_BINARY -> Kind.BINARY;
      default -> null;
    };
  }

  /**
   * The catalog fields without the fields nested in another one ({@code address.city} under {@code
   * address}): a transform declares the top-level fields.
   */
  private static List<CatalogField> topLevel(List<CatalogField> catalogFields) {
    List<CatalogField> topLevel = new ArrayList<>();
    if (catalogFields == null) {
      return topLevel;
    }
    List<String> names = new ArrayList<>();
    for (CatalogField field : catalogFields) {
      if (field != null && StringUtils.isNotBlank(field.name())) {
        names.add(key(field.name()));
      }
    }
    for (CatalogField field : catalogFields) {
      if (field == null || StringUtils.isBlank(field.name())) {
        continue;
      }
      String name = key(field.name());
      int dot = name.indexOf('.');
      if (dot > 0 && names.contains(name.substring(0, dot))) {
        continue;
      }
      topLevel.add(field);
    }
    return topLevel;
  }

  private static String key(String name) {
    return StringUtils.trimToEmpty(name).toLowerCase(Locale.ROOT);
  }
}
