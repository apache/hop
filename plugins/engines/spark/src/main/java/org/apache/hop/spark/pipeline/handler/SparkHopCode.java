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

package org.apache.hop.spark.pipeline.handler;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.pipeline.transforms.calculator.CalculationInput;
import org.apache.hop.pipeline.transforms.calculator.CalculationOutput;
import org.apache.hop.pipeline.transforms.calculator.CalculationType;
import org.apache.hop.spark.core.HopSparkRowConverter;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;

/**
 * Calculations of the Calculator that run Hop's own code, conversion to the type of the new field
 * included, in one Spark function: Spark hands a row over to it once, however many there are. The
 * function gives a struct with the new fields.
 */
class SparkHopCode {

  /** A calculation: where its fields are, the new field included, in the values of the function. */
  @SuppressWarnings("java:S6218") // a value holder, never compared or hashed
  private record Call(CalculationType type, int[] operands, int target) implements Serializable {}

  private final List<Column> inputs = new ArrayList<>();
  private final IRowMeta inputMetas = new RowMeta();
  private final List<Call> calls = new ArrayList<>();
  private final IRowMeta targetMetas = new RowMeta();

  /** Where the fields are by name: the fields read from 0 on, the new ones from -1 down. */
  private final Map<String, Integer> places = new HashMap<>();

  boolean calculates(String name) {
    return places.getOrDefault(name.toLowerCase(), 0) < 0;
  }

  /** Adds a calculation, and gives the name of its value in the struct. */
  String add(CalculationType type, List<Column> values, List<IValueMeta> metas, IValueMeta target) {
    int[] operands = new int[values.size()];
    for (int i = 0; i < operands.length; i++) {
      String name = metas.get(i).getName().toLowerCase();
      Integer place = places.get(name);
      if (place == null) {
        place = inputs.size();
        places.put(name, place);
        inputs.add(values.get(i).as("v" + place));
        add(inputMetas, metas.get(i), "v" + place);
      }
      operands[i] = place;
    }
    int index = calls.size();
    places.put(target.getName().toLowerCase(), -1 - index);
    calls.add(new Call(type, operands, index));
    add(targetMetas, target, "r" + index);
    return "r" + index;
  }

  private static void add(IRowMeta metas, IValueMeta valueMeta, String name) {
    IValueMeta copy = valueMeta.clone();
    copy.setName(name);
    copy.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
    metas.addValueMeta(copy);
  }

  /** The struct with the values. */
  Column column() throws HopException {
    StructType type = new StructType();
    for (IValueMeta target : targetMetas.getValueMetaList()) {
      type = type.add(target.getName(), HopSparkRowConverter.toDataType(target));
    }
    return functions
        .udf(
            new Function(
                new ArrayList<>(calls),
                JsonRowMeta.toJson(inputMetas),
                JsonRowMeta.toJson(targetMetas)),
            type)
        .apply(functions.struct(inputs.toArray(new Column[0])));
  }

  private static class Function implements UDF1<Row, Row> {

    private final ArrayList<Call> calls;
    private final String inputJson;
    private final String targetJson;

    /** Made once per task from the JSON. */
    private transient IValueMeta[] inputs;

    private transient IValueMeta[] targets;

    Function(ArrayList<Call> calls, String inputJson, String targetJson) {
      this.calls = calls;
      this.inputJson = inputJson;
      this.targetJson = targetJson;
    }

    @Override
    public Row call(Row row) throws Exception {
      if (targets == null) {
        inputs = JsonRowMeta.fromJson(inputJson).getValueMetaList().toArray(new IValueMeta[0]);
        targets = JsonRowMeta.fromJson(targetJson).getValueMetaList().toArray(new IValueMeta[0]);
      }
      Object[] values = new Object[inputs.length];
      for (int i = 0; i < values.length; i++) {
        values[i] = HopSparkRowConverter.toHopValue(inputs[i], row.get(i));
      }
      Object[] results = new Object[targets.length];
      for (Call call : calls) {
        results[call.target] = calculate(call, values, results);
      }
      for (int i = 0; i < results.length; i++) {
        results[i] = HopSparkRowConverter.toSparkValue(targets[i], results[i]);
      }
      return RowFactory.create(results);
    }

    private Object calculate(Call call, Object[] values, Object[] results) throws Exception {
      IValueMeta[] metas = new IValueMeta[3];
      Object[] v = new Object[3];
      for (int i = 0; i < call.operands.length; i++) {
        int place = call.operands[i];
        metas[i] = place < 0 ? targets[-1 - place] : inputs[place];
        v[i] = place < 0 ? results[-1 - place] : values[place];
      }
      IValueMeta target = targets[call.target];
      CalculationOutput output =
          call.type.calculation.calculate(
              new CalculationInput(
                  metas[0], metas[1], metas[2], v[0], v[1], v[2], null, target, null, false));
      if (output.value == null || target.getType() == output.resultType) {
        return output.value;
      }
      // As the transform: the result has the mask and symbols of the new field
      IValueMeta result = ValueMetaFactory.createValueMeta("result", output.resultType);
      result.setConversionMask(target.getConversionMask());
      result.setGroupingSymbol(target.getGroupingSymbol());
      result.setDecimalSymbol(target.getDecimalSymbol());
      result.setCurrencySymbol(target.getCurrencySymbol());
      return target.convertData(result, output.value);
    }
  }
}
