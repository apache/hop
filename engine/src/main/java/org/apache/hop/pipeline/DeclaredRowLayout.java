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
 *
 */

package org.apache.hop.pipeline;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;

/**
 * Puts the rows a transform writes into the layout it declares. The local engine passes every row
 * with the layout it was written with, and the next transform finds its fields by name. An engine
 * that runs a pipeline over workers only passes the values, and the next transform reads them by
 * position with the layout {@code getFields()} declares. A transform that writes another layout
 * than it declares would then make the next transform fail, or read the wrong values.
 *
 * <ul>
 *   <li>The declared fields first: the row goes on as it is. Fields written after them are dropped.
 *   <li>The declared fields in another order, or with other fields in between: the values are taken
 *       by name.
 *   <li>Other names, but at least as many fields in the same places (with readable types when types
 *       must match): the row goes on as it is, with a warning, as it did before.
 *   <li>Otherwise the transform fails with the declared and the written fields.
 * </ul>
 *
 * <p>A transform writes most rows with one layout object: the layout is compared once per layout
 * object, so a row costs a reference comparison. A transform that writes from several threads (a
 * child pipeline) can share one instance.
 */
public class DeclaredRowLayout {
  private final String transformName;
  private final String targetName;
  private final IRowMeta declared;
  private final boolean typesMustMatch;
  private final ILogChannel log;

  /**
   * The last written layout and where each declared field is in it, set as one. Not volatile: the
   * mapping is immutable, and a thread that sees an older one or none computes it again.
   */
  private Mapping last;

  /**
   * @param transformName the transform that writes the rows
   * @param targetName where the rows go, for the messages: the next transform or the main output
   * @param declared the layout the transform declares for these rows
   * @param typesMustMatch true when the engine passes a value on with the Java type it has, so a
   *     written type must be readable as the declared one; false when the engine converts every
   *     value to the declared type
   * @param log where the warning goes when the names differ and the values pass by position
   */
  public DeclaredRowLayout(
      String transformName,
      String targetName,
      IRowMeta declared,
      boolean typesMustMatch,
      ILogChannel log) {
    this.transformName = transformName;
    this.targetName = targetName;
    this.declared = declared;
    this.typesMustMatch = typesMustMatch;
    this.log = log;
  }

  /** The number of fields of a row in the declared layout. */
  public int size() {
    return declared.size();
  }

  /**
   * A written row in the declared layout.
   *
   * @param written the layout the transform wrote the row with
   * @param row the row
   * @return the row itself when it has the declared layout, otherwise a new row with the values of
   *     the declared fields
   * @throws HopTransformException when the written row lacks a declared field, or has a value of a
   *     type the next transform can't read
   */
  public Object[] toDeclared(IRowMeta written, Object[] row) throws HopTransformException {
    if (written == null || written == declared) {
      return row;
    }
    Mapping mapping = last;
    if (mapping == null || mapping.written != written) {
      int[] indexes =
          mapping != null && sameLayout(written, mapping.written)
              ? mapping.indexes
              : indexes(written);
      mapping = new Mapping(written, indexes);
      last = mapping;
    }
    if (mapping.indexes == null) {
      return row;
    }
    Object[] mapped = new Object[mapping.indexes.length];
    for (int i = 0; i < mapping.indexes.length; i++) {
      int index = mapping.indexes[i];
      mapped[i] = index < row.length ? row[index] : null;
    }
    return mapped;
  }

  private int[] indexes(IRowMeta written) throws HopTransformException {
    if (startsWithDeclaredFields(written)) {
      return null;
    }
    int[] byName = new int[declared.size()];
    List<String> missing = new ArrayList<>();
    for (int i = 0; i < declared.size(); i++) {
      IValueMeta field = declared.getValueMeta(i);
      byName[i] = written.indexOfValue(field.getName());
      if (byName[i] < 0 || !readable(field, written.getValueMeta(byName[i]))) {
        missing.add(field.getName());
      }
    }
    if (missing.isEmpty()) {
      return byName;
    }
    if (samePlaces(written)) {
      if (log != null) {
        log.logBasic(
            "Transform '"
                + transformName
                + "' writes rows with the fields "
                + List.of(written.getFieldNames())
                + " to "
                + targetName
                + ", where it declares "
                + List.of(declared.getFieldNames())
                + ". The values are passed on by position.");
      }
      return null;
    }
    throw new HopTransformException(
        "Transform '"
            + transformName
            + "' writes rows with the fields "
            + describe(written)
            + " to "
            + targetName
            + ", where it declares "
            + describe(declared)
            + ". The next transform reads the declared fields, and these are missing"
            + (typesMustMatch ? " or of another type" : "")
            + ": "
            + missing);
  }

  /** The declared fields, by name and with readable types, at the start of the written layout. */
  private boolean startsWithDeclaredFields(IRowMeta written) {
    if (written.size() < declared.size()) {
      return false;
    }
    for (int i = 0; i < declared.size(); i++) {
      IValueMeta field = declared.getValueMeta(i);
      IValueMeta writtenField = written.getValueMeta(i);
      if (!field.getName().equalsIgnoreCase(writtenField.getName())
          || !readable(field, writtenField)) {
        return false;
      }
    }
    return true;
  }

  /** At least the declared number of fields, with readable types in the same places. */
  private boolean samePlaces(IRowMeta written) {
    if (written.size() < declared.size()) {
      return false;
    }
    for (int i = 0; i < declared.size(); i++) {
      if (!readable(declared.getValueMeta(i), written.getValueMeta(i))) {
        return false;
      }
    }
    return true;
  }

  private boolean readable(IValueMeta declaredField, IValueMeta writtenField) {
    return !typesMustMatch || readableAs(declaredField, writtenField);
  }

  /** Whether a value written with one type can be read with the declared type as it is. */
  public static boolean readableAs(IValueMeta declaredField, IValueMeta writtenField) {
    if (declaredField.getType() == writtenField.getType()
        || declaredField.getType() == IValueMeta.TYPE_NONE
        || writtenField.getType() == IValueMeta.TYPE_NONE) {
      return true;
    }
    try {
      return declaredField
          .getNativeDataTypeClass()
          .isAssignableFrom(writtenField.getNativeDataTypeClass());
    } catch (HopValueException e) {
      // A type without a known Java class: it can only be passed on as it is
      return true;
    }
  }

  /** The same field names and types: a copy of a layout maps the same way. */
  private static boolean sameLayout(IRowMeta a, IRowMeta b) {
    if (a.size() != b.size()) {
      return false;
    }
    for (int i = 0; i < a.size(); i++) {
      IValueMeta x = a.getValueMeta(i);
      IValueMeta y = b.getValueMeta(i);
      if (x.getType() != y.getType() || !x.getName().equalsIgnoreCase(y.getName())) {
        return false;
      }
    }
    return true;
  }

  private static String describe(IRowMeta rowMeta) {
    List<String> fields = new ArrayList<>();
    for (IValueMeta valueMeta : rowMeta.getValueMetaList()) {
      fields.add(valueMeta.getName() + " (" + valueMeta.getTypeDesc() + ")");
    }
    return fields.toString();
  }

  @SuppressWarnings("java:S6218") // a cache entry, only compared by reference
  private record Mapping(IRowMeta written, int[] indexes) {}
}
