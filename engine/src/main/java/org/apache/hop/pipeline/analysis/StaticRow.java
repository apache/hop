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

package org.apache.hop.pipeline.analysis;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Condition;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.pipeline.transform.ITransformMeta;

/** A complete schema and the values known to be identical on every row on an edge. */
public final class StaticRow {
  private final IRowMeta schema;
  // A missing entry is unknown; a present null is a proven null.
  private final Map<Integer, Object> constants = new HashMap<>();

  public StaticRow(IRowMeta schema) {
    this.schema = schema.clone();
  }

  public IRowMeta schema() {
    return schema.clone();
  }

  public static StaticRow singleInput(List<StaticRow> inputs) {
    return inputs.size() == 1 ? inputs.getFirst() : null;
  }

  /** For plugins whose audited getFields appends columns without changing the existing ones. */
  public StaticRow appendFields(ITransformMeta plugin, String name) throws HopTransformException {
    IRowMeta output = schema();
    plugin.getFields(output, name, null, null, null, null);
    StaticRow row = new StaticRow(output);
    row.constants.putAll(constants);
    return row;
  }

  /** Start with metadata only, for a plugin that may change any input value. */
  public StaticRow withoutConstants() {
    return new StaticRow(schema);
  }

  /** Attach a fact to an existing column in a new row description. */
  public void setConstant(int index, Object value) {
    constants.put(index, value);
  }

  /** Concatenate schemas only when input order cannot affect resolution of a column name. */
  public static StaticRow concatenate(List<StaticRow> inputs) {
    if (inputs.isEmpty() || inputs.contains(null)) {
      return null;
    }
    IRowMeta output = new RowMeta();
    Map<Integer, Object> values = new HashMap<>();
    for (StaticRow input : inputs) {
      int offset = output.size();
      for (IValueMeta field : input.schema.getValueMetaList()) {
        if (output.indexOfValue(field.getName()) >= 0) {
          return null;
        }
        output.addValueMeta(field.clone());
      }
      input.constants.forEach((index, value) -> values.put(offset + index, value));
    }
    StaticRow row = new StaticRow(output);
    row.constants.putAll(values);
    return row;
  }

  static Boolean evaluate(Condition condition, StaticRow input) {
    if (condition == null || !canEvaluate(condition, input)) {
      return null;
    }
    Condition copy = condition.clone();
    copy.clearFieldPositions();
    IRowMeta fields = input == null ? new RowMeta() : input.schema();
    Object[] data = new Object[fields.size()];
    if (input != null) {
      input.constants.forEach((index, value) -> data[index] = value);
    }
    // FilterRows evaluates with ascending comparisons on its private schema copy.
    fields.getValueMetaList().forEach(field -> field.setSortedDescending(false));
    return copy.evaluate(fields, data);
  }

  private static boolean canEvaluate(Condition condition, StaticRow input) {
    if (!condition.isAtomic()) {
      return condition.getChildren().stream().allMatch(child -> canEvaluate(child, input));
    }
    if (condition.getFunction() == Condition.Function.TRUE) {
      return true;
    }
    if (input == null || condition.getFunction() == null) {
      return false;
    }
    int left = input.schema.indexOfValue(condition.getLeftValueName());
    if (!input.hasScalar(left)) {
      return false;
    }
    if (condition.getFunction() == Condition.Function.NULL
        || condition.getFunction() == Condition.Function.NOT_NULL) {
      return condition.getRightValue() == null && Utils.isEmpty(condition.getRightValueName());
    }
    switch (condition.getFunction()) {
      case EQUAL, NOT_EQUAL, SMALLER, SMALLER_EQUAL, LARGER, LARGER_EQUAL:
        int type = input.schema.getValueMeta(left).getType();
        if (!Utils.isEmpty(condition.getRightValueName())) {
          int right = input.schema.indexOfValue(condition.getRightValueName());
          return input.hasScalar(right) && input.schema.getValueMeta(right).getType() == type;
        }
        Condition.CValue exact = condition.getRightValue();
        return exact != null
            && exact.getHopType() == type
            && !StringUtil.containsVariableToken(exact.getText());
      default:
        return false;
    }
  }

  private boolean hasScalar(int index) {
    return index >= 0
        && constants.containsKey(index)
        && schema.getValueMeta(index).isStorageNormal()
        && isScalarType(schema.getValueMeta(index).getType());
  }

  public static boolean isScalarType(int type) {
    return switch (type) {
      case IValueMeta.TYPE_STRING,
          IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_NUMBER,
          IValueMeta.TYPE_BIGNUMBER,
          IValueMeta.TYPE_BOOLEAN ->
          true;
      default -> false;
    };
  }
}
